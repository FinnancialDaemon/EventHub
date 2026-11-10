"""`eventhub tokens ...` and the command line frame."""
import inspect
import subprocess
import sys

import pytest

from eventhub import cli as eh_cli
from eventhub.clock import FakeClock
from eventhub.config import get_instance

pytestmark = pytest.mark.unit


@pytest.fixture
def inst(temp_home):
    return get_instance("paper", temp_home)


@pytest.fixture
def clock():
    return FakeClock()


@pytest.fixture
def cli(inst, clock):
    def run(*argv):
        lines = []
        code = eh_cli.main(["--home", str(inst.home), "--instance", inst.name, *argv], out=lines.append, clock=clock)
        return code, "\n".join(lines)
    return run


def secret_of(token):
    return token.split("_", 2)[2]


def test_tokens_create_list_rotate_revoke_audit(cli, inst):
    code, text = cli("tokens", "create", "waker", "--scopes", "read,ack")
    token = text.splitlines()[0]
    assert code == 0 and token.startswith("eh_")
    code, listing = cli("tokens", "list")
    assert "waker" in listing and token not in listing and secret_of(token) not in listing
    assert "scopes=ack,read" in listing and "active" in listing
    assert cli("tokens", "create", "waker")[0] == 1                                    # active name exists
    code, text = cli("tokens", "rotate", "waker", "--grace", "1h")
    assert code == 0 and text.startswith("eh_") and text.splitlines()[0] != token
    assert cli("tokens", "revoke", "waker")[0] == 0
    assert "revoked" in cli("tokens", "list")[1]
    code, audit = cli("tokens", "audit")
    assert code == 0 and "create" in audit and "rotate" in audit and "revoke" in audit
    assert (inst.auth_db.stat().st_mode & 0o777) == 0o600


def test_scopes_default_to_read(cli):
    cli("tokens", "create", "r")
    assert "scopes=read " in cli("tokens", "list")[1]


def test_publish_token_needs_source_and_is_exclusive(cli):
    assert cli("tokens", "create", "p", "--scopes", "publish")[0] == 1
    code, out = cli("tokens", "create", "p", "--scopes", "publish,read", "--source", "cron")
    assert code == 1 and "publish" in out
    assert cli("tokens", "create", "r", "--scopes", "read", "--source", "cron")[0] == 1
    assert cli("tokens", "create", "x", "--scopes", "admin")[0] == 1
    code, out = cli("tokens", "create", "cron", "--scopes", "publish", "--source", "cron")
    assert code == 0 and out.startswith("eh_")
    assert "source=cron" in cli("tokens", "list")[1]


def test_ttl_default_30d_and_max_90d(cli, clock):
    cli("tokens", "create", "d")
    assert f"expires={(clock.now() + __import__('datetime').timedelta(days=30)):%Y-%m-%d}" in cli("tokens", "list")[1]
    assert cli("tokens", "create", "long", "--ttl", "91d")[0] == 1
    assert cli("tokens", "create", "ok", "--ttl", "90d")[0] == 0


def test_rotate_grace_limits(cli):
    cli("tokens", "create", "a")
    assert cli("tokens", "rotate", "a", "--grace", "2d")[0] == 1
    assert cli("tokens", "rotate", "a", "--grace", "soon")[0] == 1
    assert cli("tokens", "rotate", "nope")[0] == 1


def test_create_file_writes_mode_600_and_prints_no_token(cli, inst):
    path = inst.home / "secrets" / "eventhub.token"
    code, out = cli("tokens", "create", "waker", "--scopes", "read,ack", "--file", str(path))
    assert code == 0 and "eh_" not in out and str(path) in out
    token = path.read_text().strip()
    assert token.startswith("eh_") and len(token.split()) == 1
    assert (path.stat().st_mode & 0o777) == 0o600
    code, out = cli("tokens", "create", "waker2", "--file", str(path))                  # never overwrites
    assert code == 1 and "already exists" in out and path.read_text().strip() == token
    code, out = cli("tokens", "list")
    assert "waker " in out and "waker2" not in out                                      # and no token was created for it
    assert secret_of(token) not in cli("tokens", "audit")[1] + out


def test_failed_create_with_file_leaves_no_file(cli, inst):
    path = inst.home / "secrets" / "x.token"
    assert cli("tokens", "create", "Bad Name", "--file", str(path))[0] == 1
    assert not path.exists()


def test_create_file_refuses_a_symlink(cli, inst, tmp_path):
    target = tmp_path / "target"
    link = inst.home / "link.token"
    link.symlink_to(target)
    assert cli("tokens", "create", "x", "--file", str(link))[0] == 1
    assert not target.exists()


def test_secret_appears_only_in_create_and_rotate_output(cli):
    _, out = cli("tokens", "create", "a")
    token = out.splitlines()[0]
    outputs = [cli("tokens", "list")[1], cli("tokens", "audit")[1], cli("tokens", "audit", "--failed")[1],
               cli("tokens", "create", "a")[1], cli("tokens", "revoke", "a")[1], cli("tokens", "revoke", "a")[1]]
    assert all(secret_of(token) not in o for o in outputs)


def test_a_token_pasted_as_a_name_is_not_echoed(cli):
    _, out = cli("tokens", "create", "a")
    token = out.splitlines()[0]
    code, out = cli("tokens", "create", token)
    assert code == 1 and secret_of(token) not in out
    assert secret_of(token) not in cli("tokens", "audit")[1]


def test_audit_failed_and_limit(cli):
    cli("tokens", "create", "Bad Name")
    cli("tokens", "create", "ok")
    assert len(cli("tokens", "audit", "--failed")[1].splitlines()) == 1
    assert len(cli("tokens", "audit", "--limit", "1")[1].splitlines()) == 1


def test_tokens_are_per_instance(cli, inst, clock):
    cli("tokens", "create", "a")
    lines = []
    eh_cli.main(["--home", str(inst.home), "--instance", "other", "tokens", "list"], out=lines.append, clock=clock)
    assert lines == []


def test_bad_instance_name_is_an_error_not_a_traceback(inst):
    lines = []
    assert eh_cli.main(["--home", str(inst.home), "--instance", "../x", "tokens", "list"], out=lines.append) == 1
    assert lines[0].startswith("error:")


def test_usage_errors_exit_2(inst):
    for argv in (["tokens"], ["tokens", "bogus"], ["bogus"]):
        with pytest.raises(SystemExit) as e:
            eh_cli.main(argv, out=lambda t="": None)
        assert e.value.code == 2


def test_the_cli_has_no_command_that_publishes_or_edits_remotely():
    """Step 1: tokens only. No network call exists in the CLI."""
    src = inspect.getsource(eh_cli)
    assert "urllib" not in src and "socket" not in src


def test_python_dash_m_runs_the_cli(temp_home):
    def eventhub(*argv):
        return subprocess.run([sys.executable, "-m", "eventhub", "--home", str(temp_home), *argv], capture_output=True, text=True)

    r = eventhub("tokens", "create", "m", "--scopes", "read")
    assert r.returncode == 0 and r.stdout.startswith("eh_") and r.stderr == ""
    secret = secret_of(r.stdout.splitlines()[0])
    for later in (eventhub("tokens", "list"), eventhub("tokens", "audit")):
        assert later.returncode == 0 and "m " in later.stdout and secret not in later.stdout + later.stderr


def test_the_entry_point_is_declared():
    import tomllib
    from pathlib import Path
    meta = tomllib.loads((Path(__file__).resolve().parents[1] / "pyproject.toml").read_text())
    assert meta["project"]["scripts"] == {"eventhub": "eventhub.cli:main"}
    assert meta["project"]["dependencies"] == []
