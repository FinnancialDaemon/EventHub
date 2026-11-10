"""The hub is standalone: it imports nothing from the trading system, the feeders or any third party, and it keeps to its job."""
import ast
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit
SRC = Path(__file__).resolve().parents[1] / "src" / "eventhub"
FORBIDDEN = ("trading", "agentic_trading", "ledger", "datafeeder", "newsfeeder", "registrar", "infrasetup")


def imported_modules():
    for path in SRC.glob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Import):
                for a in node.names:
                    yield path.name, a.name
            elif isinstance(node, ast.ImportFrom):
                yield path.name, ("." * node.level) + (node.module or "")


def test_the_package_exists():
    assert (SRC / "__init__.py").exists()


def test_no_module_imports_the_trading_system_or_a_feeder():
    offenders = [f"{f}: {m}" for f, m in imported_modules() if m.split(".")[0] in FORBIDDEN]
    assert offenders == []


def test_only_the_standard_library_and_eventhub_are_imported():
    """Zero runtime dependencies in step 1: anything else needs the user's approval and a pin."""
    allowed = set(sys.stdlib_module_names) | {"eventhub"}
    offenders = [f"{f}: {m}" for f, m in imported_modules() if not m.startswith(".") and m.split(".")[0] not in allowed
                 and not (f == "mcp_server.py" and m.split(".")[0] == "mcp")]       # the one optional, pinned extra (docs section 8)
    assert offenders == []


def test_only_mcp_server_touches_the_mcp_package_and_only_inside_functions():
    tree = ast.parse((SRC / "mcp_server.py").read_text())
    top = [n for n in tree.body if isinstance(n, (ast.Import, ast.ImportFrom))]
    assert not [n for n in top if (getattr(n, "module", None) or n.names[0].name).split(".")[0] == "mcp"]
    assert {f for f, m in imported_modules() if m.split(".")[0] == "mcp"} == {"mcp_server.py"}


def test_the_core_runs_and_imports_without_the_mcp_package():
    """Every module imports and the CLI answers with `mcp` made unimportable (the optional extra is not needed)."""
    code = ("import sys\n"
            "class Block:\n"
            "    def find_spec(self, name, path=None, target=None):\n"
            "        if name == 'mcp' or name.startswith('mcp.'): raise ImportError('blocked')\n"
            "sys.meta_path.insert(0, Block())\n"
            "import importlib, pkgutil, eventhub\n"
            "for m in pkgutil.iter_modules(eventhub.__path__): importlib.import_module('eventhub.' + m.name)\n"
            "from eventhub import cli\n"
            "assert 'mcp' not in sys.modules\n"
            "print(cli.main(['kinds', 'list']))\n")
    import os
    import subprocess
    r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=60,
                       env={**os.environ, "PYTHONPATH": str(SRC.parent)})
    assert r.returncode == 0 and r.stdout.strip().endswith("0"), r.stderr


def test_the_mcp_subcommand_without_the_package_says_how_to_install_it(tmp_path):
    import os
    import subprocess
    code = ("import sys\n"
            "class Block:\n"
            "    def find_spec(self, name, path=None, target=None):\n"
            "        if name == 'mcp' or name.startswith('mcp.'): raise ImportError('blocked')\n"
            "sys.meta_path.insert(0, Block())\n"
            "from eventhub import cli\n"
            "sys.exit(cli.main(['--home', sys.argv[1], 'mcp']))\n")
    tok = tmp_path / "t"
    tok.write_text("eh_" + "0" * 16 + "_" + "1" * 64)
    tok.chmod(0o600)
    (tmp_path / "secrets").mkdir()
    (tmp_path / "secrets" / "mcp.token").write_text(tok.read_text())
    (tmp_path / "secrets" / "mcp.token").chmod(0o600)
    r = subprocess.run([sys.executable, "-c", code, str(tmp_path)], capture_output=True, text=True, timeout=60,
                       env={**os.environ, "PYTHONPATH": str(SRC.parent)})
    assert r.returncode == 1 and "pip install -e '.[mcp]'" in r.stderr and r.stdout == "" and "Traceback" not in r.stderr


def test_network_modules_stay_in_their_place():
    """Only api.py serves (http.server); only send.py (messages), daemon.py (the loopback health check) and mcp_server.py (read-only GETs to
    loopback) call out (urllib.request)."""
    allowed = {"http.server": {"api.py"}, "urllib.request": {"send.py", "daemon.py", "mcp_server.py"}, "ssl": {"api.py"}}
    for path in SRC.glob("*.py"):
        text = path.read_text()
        for word in ("http.server", "urllib.request", "socket", "requests", "httpx", "ssl", "socketserver"):
            if f"import {word}" in text or f"from {word} import" in text:
                assert path.name in allowed.get(word, set()), (path.name, word)


WRITERS = {"add_kind", "set_kind", "set_kind_active", "add_watch", "set_watch_active", "remove_watch", "create", "rotate", "revoke"}


def test_api_module_never_calls_a_registry_watch_or_token_writer():
    """No write path for agents: the API can publish events and move a cursor, nothing else (names checked on the AST)."""
    tree = ast.parse((SRC / "api.py").read_text())
    called = {n.func.attr for n in ast.walk(tree) if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)}
    assert not called & WRITERS, called & WRITERS
    assert {"publish_many", "set_cursor"} <= called


def test_the_only_write_routes_are_publish_and_ack():
    from eventhub import api
    writes = {(r.method, r.template, r.scope) for r in api.ROUTES if r.method != "GET"}
    assert writes == {("POST", "/v1/events", "publish"), ("POST", "/v1/cursor", "ack")}


def test_the_test_suite_cannot_reach_the_internet():
    import socket
    with pytest.raises(RuntimeError, match="network access blocked"):
        socket.create_connection(("93.184.216.34", 80), timeout=1)
