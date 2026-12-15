"""install.sh and setup.sh: offline, in temp dirs, with a fake HOME. No real pip, no network; one test starts and stops a daemon."""
import os
import shutil
import socket
import stat
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parent.parent
FAKE_PY = """#!/bin/sh
# stub python 3.12: logs every call; `-m venv DIR` makes DIR/bin/python as another stub
echo "$0 $*" >> "$STUB_LOG"
case "$1" in
  -c) echo "${STUB_VERSION:-3.12}" ;;
  -m) if [ "$2" = venv ]; then mkdir -p "$3/bin"; cp "$0" "$3/bin/python"; chmod +x "$3/bin/python"; fi ;;
esac
exit 0
"""


def sh(args, cwd, env=None, stdin=None):
    e = {"PATH": "/usr/bin:/bin", **(env or {})}
    return subprocess.run(["bash", *map(str, args)], cwd=cwd, env=e, input=stdin, text=True, capture_output=True, timeout=120)


@pytest.fixture
def root(tmp_path):
    r = tmp_path / "repo"
    r.mkdir()
    for f in ("install.sh", "setup.sh", "requirements.lock", "requirements-mcp.lock"):
        shutil.copy(REPO / f, r / f)
    return r


@pytest.fixture
def stub(tmp_path):
    p = tmp_path / "fakepy" / "python3.12"
    p.parent.mkdir()
    p.write_text(FAKE_PY)
    p.chmod(0o755)
    return p


@pytest.fixture
def env(tmp_path):
    home = tmp_path / "fakehome"
    home.mkdir()
    return {"HOME": str(home), "STUB_LOG": str(tmp_path / "stub.log")}


def log(env):
    p = Path(env["STUB_LOG"])
    return p.read_text().splitlines() if p.exists() else []


def test_scripts_are_valid_bash():
    for name in ("install.sh", "setup.sh"):
        assert subprocess.run(["bash", "-n", str(REPO / name)]).returncode == 0
        assert os.access(REPO / name, os.X_OK)
        assert "set -euo pipefail" in (REPO / name).read_text()
        assert not [x for x in (REPO / name).read_text().splitlines() if "sudo" in x and "never uses sudo" not in x
                    and "apt install" not in x and not x.lstrip().startswith("#")]


# ---- install.sh ------------------------------------------------------------------------------------------------
def test_install_help_and_unknown_option(root, env):
    r = sh(["install.sh", "-h"], root, env)
    assert r.returncode == 0 and "--with-tests" in r.stdout and "--dry-run" in r.stdout and "--python" in r.stdout
    r = sh(["install.sh", "--bogus"], root, env)
    assert r.returncode == 2 and "unknown option" in r.stderr
    r = sh(["install.sh", "--python"], root, env)
    assert r.returncode == 2


def test_install_missing_python_gives_hint(root, env, tmp_path):
    bindir = tmp_path / "bin"
    bindir.mkdir()
    tools = ("bash", "sh", "env", "dirname", "basename", "uname",
             "mkdir", "rm", "cat", "sed", "grep", "tr", "head")
    for tool in tools:
        found = shutil.which(tool)
        if found:
            (bindir / tool).symlink_to(found)
    # PATH has no python3.12, so install.sh must refuse with the hint
    r = sh(["install.sh"], root, {**env, "PATH": str(bindir)})
    assert r.returncode == 1
    assert "brew install python@3.12" in r.stderr and "apt install python3.12" in r.stderr
    assert not (root / ".venv").exists()


def test_install_wrong_python_version(root, env, stub):
    r = sh(["install.sh", "--python", stub], root, {**env, "STUB_VERSION": "3.11"})
    assert r.returncode == 1 and "3.12 is required" in r.stderr and not (root / ".venv").exists()


def test_install_missing_lock_file(root, env, stub):
    (root / "requirements.lock").unlink()
    r = sh(["install.sh", "--python", stub], root, env)
    assert r.returncode == 1 and "requirements.lock not found" in r.stderr


def test_install_dry_run_changes_nothing(root, env, stub):
    r = sh(["install.sh", "--dry-run", "--python", stub], root, env)
    assert r.returncode == 0 and "dry run" in r.stdout and "requirements.lock" in r.stdout
    assert not (root / ".venv").exists()
    assert not any(" -m pip" in line or " -m venv" in line for line in log(env))


def test_install_steps_mcp_default_and_flags(root, env, stub):
    r = sh(["install.sh", "--python", stub], root, env)
    assert r.returncode == 0, r.stderr
    out = r.stdout
    assert "requirements-mcp.lock" in out and ".[mcp]" in out and "./setup.sh" in out
    assert out.index("requirements.lock") < out.index("requirements-mcp.lock") < out.index("install --disable-pip-version-check -q -e .") < out.index("pip check")
    assert "sudo" not in out and (root / ".venv/bin/python").exists()
    assert "test extra (use --with-tests)" in out.split("Left alone")[1]
    assert not Path(env["HOME"], ".eventhub").exists()           # the data home is never created
    shutil.rmtree(root / ".venv")
    r = sh(["install.sh", "--python", stub, "--no-mcp", "--with-tests"], root, env)
    assert r.returncode == 0 and ".[test]" in r.stdout and ".[mcp" not in r.stdout and "test extra" not in r.stdout.split("Left alone")[1]
    assert "requirements-mcp.lock" not in r.stdout.split("Left alone")[0] and "MCP packages (--no-mcp)" in r.stdout
    shutil.rmtree(root / ".venv")
    r = sh(["install.sh", "--python", stub, "--with-tests"], root, env)
    assert ".[mcp,test]" in r.stdout


def test_install_missing_mcp_lock_is_an_error(root, env, stub):
    (root / "requirements-mcp.lock").unlink()
    r = sh(["install.sh", "--python", stub], root, env)
    assert r.returncode == 1 and "requirements-mcp.lock not found" in r.stderr
    assert sh(["install.sh", "--python", stub, "--no-mcp"], root, env).returncode == 0


def test_install_is_idempotent(root, env, stub):
    assert sh(["install.sh", "--python", stub], root, env).returncode == 0
    marker = root / ".venv/bin/python"
    marker.write_text(marker.read_text() + "# mine\n")          # a re-run must not recreate the venv
    before = log(env)
    r = sh(["install.sh", "--python", stub], root, env)
    assert r.returncode == 0 and ".venv exists: kept" in r.stdout
    assert "# mine" in marker.read_text()
    assert not [x for x in log(env)[len(before):] if " -m venv" in x]


# ---- setup.sh ---------------------------------------------------------------------------------------------------
@pytest.fixture
def ready(root):
    """A repo copy whose .venv/bin/{python,eventhub} run this test environment's eventhub."""
    b = root / ".venv" / "bin"
    b.mkdir(parents=True)
    (b / "python").write_text(f'#!/bin/sh\nexec "{sys.executable}" "$@"\n')
    (b / "eventhub").write_text(f'#!/bin/sh\nexec "{sys.executable}" -m eventhub "$@"\n')
    for f in b.iterdir():
        f.chmod(0o755)
    return root


@pytest.fixture
def senv(env):
    return {**env, "PYTHONPATH": str(REPO / "src")}


def cli(ready, senv, home, *args, **kw):
    return sh(["setup.sh", "--home", home, *args], ready, senv, **kw)


def eh(ready, senv, home, *args):
    r = subprocess.run([str(ready / ".venv/bin/eventhub"), "--home", str(home), *args], env={"PATH": "/usr/bin:/bin", **senv},
                       capture_output=True, text=True)
    return r.stdout


def test_setup_requires_install(root, senv, tmp_path):
    r = sh(["setup.sh", "--home", tmp_path / "h", "--non-interactive"], root, senv)
    assert r.returncode == 1 and "install.sh" in r.stderr


def test_setup_help_and_unknown(ready, senv):
    out = sh(["setup.sh", "-h"], ready, senv).stdout
    for flag in ("--home", "--instance", "--port", "--non-interactive", "--watch", "--token-file", "--token-name", "--start", "--register-mcp", "--register-mcp-run"):
        assert flag in out
    r = sh(["setup.sh", "--nope"], ready, senv)
    assert r.returncode == 2 and "unknown option" in r.stderr


def test_setup_without_flags_changes_nothing(ready, senv, tmp_path):
    home = tmp_path / "h"
    r = cli(ready, senv, home, "--non-interactive")
    assert r.returncode == 0 and "nothing was changed" in r.stdout
    assert not (home / "secrets").exists() and not (home / "instances").exists()      # not even events.db
    assert "Tickers" not in r.stderr                                                   # no questions asked


def test_setup_noninteractive_applies_settings(ready, senv, tmp_path):
    home = tmp_path / "h"
    r = cli(ready, senv, home, "--non-interactive", "--watch", "nvda", "--watch", "BRK.B", "--token-file")
    assert r.returncode == 0, r.stdout + r.stderr
    listing = eh(ready, senv, home, "watch", "list")
    assert "NVDA" in listing and "BRK.B" in listing
    tok = home / "secrets" / "eventhub.token"
    assert tok.exists() and stat.S_IMODE(tok.stat().st_mode) == 0o600
    secret = tok.read_text().strip()
    assert secret.startswith("eh_") and secret not in r.stdout + r.stderr          # a token is never printed
    toks = eh(ready, senv, home, "tokens", "list")
    assert "trading" in toks and "scopes=ack,read" in toks
    assert "kinds add" in r.stdout and "tokens create" in r.stdout


def test_setup_token_never_overwritten(ready, senv, tmp_path):
    home, tok = tmp_path / "h", tmp_path / "x" / "t.token"
    assert cli(ready, senv, home, "--non-interactive", "--token-file", tok).returncode == 0
    first = tok.read_text()
    r = cli(ready, senv, home, "--non-interactive", "--token-file", tok)
    assert r.returncode == 0 and "already exists" in r.stdout and tok.read_text() == first
    assert eh(ready, senv, home, "tokens", "list").count("trading") == 1            # no second token was created


def test_setup_token_name_and_default_path_follow_the_home_variables(ready, senv, tmp_path):
    base = tmp_path / "base"
    r = sh(["setup.sh", "--non-interactive", "--token-name", "waker", "--token-file"], ready, {**senv, "FINDAEMON_HOME": str(base)})
    assert r.returncode == 0, r.stdout + r.stderr
    assert (base / "eventhub" / "secrets" / "eventhub.token").exists()
    r = sh(["setup.sh", "--non-interactive", "--token-file"], ready, {**senv, "EVENTHUB_HOME": str(tmp_path / "eh"), "FINDAEMON_HOME": str(base)})
    assert (tmp_path / "eh" / "secrets" / "eventhub.token").exists()


def test_setup_is_rerunnable(ready, senv, tmp_path):
    home = tmp_path / "h"
    args = ("--non-interactive", "--watch", "NVDA", "--watch", "SOXX")
    assert cli(ready, senv, home, *args).returncode == 0
    r = cli(ready, senv, home, *args)
    assert r.returncode == 0 and eh(ready, senv, home, "watch", "list").count("NVDA") == 1


@pytest.mark.parametrize("args,msg", [
    (["--watch", "1 BAD"], "symbol"),
    (["--watch", "-x"], "symbol"),
    (["--watch", "A" * 65], "symbol"),
    (["--token-name", "Bad Name", "--token-file"], "token name"),
    (["--port", "abc"], "--port"),
    (["--port", "70000"], "--port"),
    (["--instance", "Bad Name"], "--instance"),
])
def test_setup_rejects_bad_input_without_partial_change(ready, senv, tmp_path, args, msg):
    home = tmp_path / "h"
    r = cli(ready, senv, home, "--non-interactive", "--watch", "NVDA", "--token-file", *args)
    assert r.returncode == 2 and msg in r.stderr and "nothing was changed" in r.stderr
    assert not (home / "secrets").exists() and not (home / "instances").exists()


def test_setup_register_mcp_prints_command(ready, senv, tmp_path):
    home = tmp_path / "h"
    r = cli(ready, senv, home, "--non-interactive", "--instance", "paper", "--register-mcp")
    assert r.returncode == 0, r.stderr
    line = next(x for x in r.stdout.splitlines() if x.startswith("command: claude mcp add eventhub --"))
    assert line == f"command: claude mcp add eventhub -- {ready}/.venv/bin/eventhub --home {home} --instance paper mcp"
    assert "--token-file" not in line                                  # the default <home>/secrets/mcp.token; never the consumer token
    assert f"{home}/secrets/mcp.token does not exist yet" in r.stdout and "tokens create mcp --ttl 30d --scopes read --file" in r.stdout
    assert not (home / "secrets").exists()                             # printing the command creates no token


def test_setup_register_mcp_notes_the_package_and_runs_claude_only_when_asked(ready, senv, tmp_path):
    home = tmp_path / "h"
    fake = tmp_path / "bin"
    fake.mkdir()
    claude_log = tmp_path / "claude.log"
    (fake / "claude").write_text(f'#!/bin/sh\necho "$@" >> {claude_log}\n')
    (fake / "claude").chmod(0o755)
    env = {**senv, "PATH": f"{fake}:/usr/bin:/bin"}
    r = cli(ready, env, home, "--non-interactive", "--register-mcp")
    assert r.returncode == 0 and not claude_log.exists()               # --register-mcp only prints
    r = cli(ready, env, home, "--non-interactive", "--register-mcp-run")
    assert r.returncode == 0, r.stderr
    assert claude_log.read_text().strip() == f"mcp add eventhub -- {ready}/.venv/bin/eventhub --home {home} mcp"
    r = cli(ready, senv, home, "--non-interactive", "--register-mcp-run")
    assert "claude is not on PATH" in r.stdout and r.returncode == 0


def test_setup_interactive_offers_mcp_registration(ready, senv, tmp_path):
    home = tmp_path / "h"
    r = sh(["setup.sh", "--home", home], ready, senv, stdin="\n\nn\ny\nn\n")
    assert r.returncode == 0 and "command: claude mcp add eventhub --" in r.stdout


def test_setup_interactive_via_stdin(ready, senv, tmp_path):
    home = tmp_path / "h"
    r = sh(["setup.sh", "--home", home], ready, senv, stdin="nvda soxx\ndefault\nn\n")
    assert r.returncode == 0, r.stdout + r.stderr
    assert "example, not a recommendation" in r.stdout
    assert "NVDA" in eh(ready, senv, home, "watch", "list") and "SOXX" in eh(ready, senv, home, "watch", "list")
    assert (home / "secrets" / "eventhub.token").exists()


def test_setup_interactive_empty_answers_skip_everything(ready, senv, tmp_path):
    home = tmp_path / "h"
    r = sh(["setup.sh", "--home", home], ready, senv, stdin="\n" * 5)
    assert r.returncode == 0 and "nothing was changed" in r.stdout and not (home / "secrets").exists()
    assert eh(ready, senv, home, "watch", "list").strip() in ("", "no watched subjects") or "active" not in eh(ready, senv, home, "watch", "list")
    assert sh(["setup.sh", "--home", home], ready, senv, stdin="").returncode == 0         # EOF counts as empty


def test_setup_interactive_invalid_answer_rejected(ready, senv, tmp_path):
    home = tmp_path / "h"
    r = sh(["setup.sh", "--home", home], ready, senv, stdin="NVDA bad/ok? x\n\n\n")
    assert r.returncode == 2 and "symbol" in r.stderr and "nothing was changed" in r.stderr
    assert "NVDA" not in eh(ready, senv, home, "watch", "list")


def test_setup_start_runs_the_daemon_and_checks_health(ready, senv, tmp_path):
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    home = tmp_path / "h"
    env = {**senv, "PATH": "/usr/bin:/bin"}
    try:
        r = cli(ready, env, home, "--non-interactive", "--port", str(port), "--start")
        assert r.returncode == 0, r.stdout + r.stderr
        assert f"health: ok (http://127.0.0.1:{port}/v1/health)" in r.stdout and "daemon: running" in r.stdout
        assert (home / "instances" / "default" / "run" / "eventhub.pid").exists()
    finally:
        subprocess.run([str(ready / ".venv/bin/eventhub"), "--home", str(home), "--port", str(port), "stop"], env=env, capture_output=True)
    assert not (home / "instances" / "default" / "run" / "eventhub.pid").exists()
