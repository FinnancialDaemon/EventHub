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


def test_tokens_create_requires_ttl(cli, inst):
    code, out = cli("tokens", "create", "nottl", "--scopes", "read")
    assert code != 0 and "--ttl" in out and len(out.strip().splitlines()) == 1
    assert "nottl" not in cli("tokens", "list")[1]
    for blank in ("", "  "):                                                                # blank is the same usage error
        code, out = cli("tokens", "create", "nottl", "--ttl", blank)
        assert code == 2 and "--ttl" in out
    assert cli("tokens", "create", "nottl", "--ttl", "91d")[0] == 1                            # the 90 day maximum stays
    assert cli("tokens", "create", "nottl", "--ttl", "90d")[0] == 0

def test_tokens_create_list_rotate_revoke_audit(cli, inst):
    code, text = cli("tokens", "create", "waker", "--ttl", "30d", "--scopes", "read,ack")
    token = text.splitlines()[0]
    assert code == 0 and token.startswith("eh_")
    code, listing = cli("tokens", "list")
    assert "waker" in listing and token not in listing and secret_of(token) not in listing
    assert "scopes=ack,read" in listing and "active" in listing
    assert cli("tokens", "create", "waker", "--ttl", "30d")[0] == 1                                    # active name exists
    code, text = cli("tokens", "rotate", "waker", "--grace", "1h")
    assert code == 0 and text.startswith("eh_") and text.splitlines()[0] != token
    assert cli("tokens", "revoke", "waker")[0] == 0
    assert "revoked" in cli("tokens", "list")[1]
    code, audit = cli("tokens", "audit")
    assert code == 0 and "create" in audit and "rotate" in audit and "revoke" in audit
    assert (inst.auth_db.stat().st_mode & 0o777) == 0o600


def test_scopes_default_to_read(cli):
    cli("tokens", "create", "r", "--ttl", "30d")
    assert "scopes=read " in cli("tokens", "list")[1]


def test_publish_token_needs_source_and_is_exclusive(cli):
    assert cli("tokens", "create", "p", "--ttl", "30d", "--scopes", "publish")[0] == 1
    code, out = cli("tokens", "create", "p", "--ttl", "30d", "--scopes", "publish,read", "--source", "cron")
    assert code == 1 and "publish" in out
    assert cli("tokens", "create", "r", "--ttl", "30d", "--scopes", "read", "--source", "cron")[0] == 1
    assert cli("tokens", "create", "x", "--ttl", "30d", "--scopes", "admin")[0] == 1
    code, out = cli("tokens", "create", "cron", "--ttl", "30d", "--scopes", "publish", "--source", "cron")
    assert code == 0 and out.startswith("eh_")
    assert "source=cron" in cli("tokens", "list")[1]


def test_ttl_default_30d_and_max_90d(cli, clock):
    cli("tokens", "create", "d", "--ttl", "30d")
    assert f"expires={(clock.now() + __import__('datetime').timedelta(days=30)):%Y-%m-%d}" in cli("tokens", "list")[1]
    assert cli("tokens", "create", "long", "--ttl", "91d")[0] == 1
    assert cli("tokens", "create", "ok", "--ttl", "90d")[0] == 0


def test_rotate_grace_limits(cli):
    cli("tokens", "create", "a", "--ttl", "30d")
    assert cli("tokens", "rotate", "a", "--grace", "2d")[0] == 1
    assert cli("tokens", "rotate", "a", "--grace", "soon")[0] == 1
    assert cli("tokens", "rotate", "nope")[0] == 1


def test_create_file_writes_mode_600_and_prints_no_token(cli, inst):
    path = inst.home / "secrets" / "eventhub.token"
    code, out = cli("tokens", "create", "waker", "--ttl", "30d", "--scopes", "read,ack", "--file", str(path))
    assert code == 0 and "eh_" not in out and str(path) in out
    token = path.read_text().strip()
    assert token.startswith("eh_") and len(token.split()) == 1
    assert (path.stat().st_mode & 0o777) == 0o600
    code, out = cli("tokens", "create", "waker2", "--ttl", "30d", "--file", str(path))                  # never overwrites
    assert code == 1 and "already exists" in out and path.read_text().strip() == token
    code, out = cli("tokens", "list")
    assert "waker " in out and "waker2" not in out                                      # and no token was created for it
    assert secret_of(token) not in cli("tokens", "audit")[1] + out


def test_failed_create_with_file_leaves_no_file(cli, inst):
    path = inst.home / "secrets" / "x.token"
    assert cli("tokens", "create", "Bad Name", "--ttl", "30d", "--file", str(path))[0] == 1
    assert not path.exists()


def test_create_file_refuses_a_symlink(cli, inst, tmp_path):
    target = tmp_path / "target"
    link = inst.home / "link.token"
    link.symlink_to(target)
    assert cli("tokens", "create", "x", "--ttl", "30d", "--file", str(link))[0] == 1
    assert not target.exists()


def test_secret_appears_only_in_create_and_rotate_output(cli):
    _, out = cli("tokens", "create", "a", "--ttl", "30d")
    token = out.splitlines()[0]
    outputs = [cli("tokens", "list")[1], cli("tokens", "audit")[1], cli("tokens", "audit", "--failed")[1],
               cli("tokens", "create", "a", "--ttl", "30d")[1], cli("tokens", "revoke", "a")[1], cli("tokens", "revoke", "a")[1]]
    assert all(secret_of(token) not in o for o in outputs)


def test_a_token_pasted_as_a_name_is_not_echoed(cli):
    _, out = cli("tokens", "create", "a", "--ttl", "30d")
    token = out.splitlines()[0]
    code, out = cli("tokens", "create", token, "--ttl", "30d")
    assert code == 1 and secret_of(token) not in out
    assert secret_of(token) not in cli("tokens", "audit")[1]


def test_audit_failed_and_limit(cli):
    cli("tokens", "create", "Bad Name", "--ttl", "30d")
    cli("tokens", "create", "ok", "--ttl", "30d")
    assert len(cli("tokens", "audit", "--failed")[1].splitlines()) == 1
    assert len(cli("tokens", "audit", "--limit", "1")[1].splitlines()) == 1


def test_tokens_are_per_instance(cli, inst, clock):
    cli("tokens", "create", "a", "--ttl", "30d")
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

    r = eventhub("tokens", "create", "m", "--ttl", "30d", "--scopes", "read")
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


# ---- v2.1 token flags: rotate --file, audit --user --json ------------------------------------------------------
import json
import os


def test_rotate_file_writes_new_secret_only_to_file(cli, inst):
    _, out = cli("tokens", "create", "waker", "--ttl", "30d")
    old = out.splitlines()[0]
    path = inst.home / "secrets" / "rot.token"
    code, out = cli("tokens", "rotate", "waker", "--grace", "1h", "--file", str(path))
    assert code == 0 and out.strip() == str(path) and "eh_" not in out
    new = path.read_text().strip()
    assert new.startswith("eh_") and new != old and (path.stat().st_mode & 0o777) == 0o600
    assert secret_of(new) not in cli("tokens", "audit")[1]
    assert cli("tokens", "list")[0] == 0


def test_rotate_file_never_overwrites_and_rotates_nothing(cli, inst):
    cli("tokens", "create", "waker", "--ttl", "30d")
    path = inst.home / "exists.token"
    path.write_text("keep\n")
    code, out = cli("tokens", "rotate", "waker", "--file", str(path))
    assert code == 1 and path.read_text() == "keep\n"
    assert "rotate " not in cli("tokens", "audit")[1]


def test_rotate_file_refuses_symlink_and_empty_path(cli, inst, tmp_path):
    cli("tokens", "create", "waker", "--ttl", "30d")
    link = inst.home / "link.token"
    link.symlink_to(tmp_path / "t")
    assert cli("tokens", "rotate", "waker", "--file", str(link))[0] == 1
    assert not (tmp_path / "t").exists()
    assert cli("tokens", "rotate", "waker", "--file", "")[0] == 1
    assert "rotate " not in cli("tokens", "audit")[1]


def test_rotate_file_write_failure_commits_nothing(cli, inst):
    cli("tokens", "create", "waker", "--ttl", "30d")
    blocker = inst.home / "blocker"
    blocker.write_text("x")
    code, _ = cli("tokens", "rotate", "waker", "--file", str(blocker / "sub" / "t.token"))
    assert code == 1 and "rotate " not in cli("tokens", "audit")[1]


def test_rotate_file_grace_maximum_one_day(cli, inst):
    cli("tokens", "create", "waker", "--ttl", "30d")
    path = inst.home / "g.token"
    assert cli("tokens", "rotate", "waker", "--grace", "2d", "--file", str(path))[0] == 1
    assert not path.exists()
    assert cli("tokens", "rotate", "waker", "--grace", "1d", "--file", str(path))[0] == 0


def test_audit_user_json_lists_that_users_tokens_without_secrets(cli):
    _, out = cli("tokens", "create", "example.eventhub", "--ttl", "30d")
    token = out.splitlines()[0]
    cli("tokens", "create", "example2.eventhub", "--ttl", "30d")
    cli("tokens", "create", "other.eventhub", "--ttl", "30d")
    code, out = cli("tokens", "audit", "--user", "example", "--json")
    rows = json.loads(out)
    assert code == 0 and [r["name"] for r in rows] == ["example.eventhub"]
    r = rows[0]
    assert {"name", "status", "expires", "calls", "last_used"} <= set(r)
    assert r["status"] == "active" and r["calls"] == 0 and r["last_used"] is None
    assert secret_of(token) not in out and "hash" not in out


def test_audit_user_validates_name_and_json_needs_user(cli):
    assert cli("tokens", "audit", "--user", "Bad Name", "--json")[0] == 1
    assert cli("tokens", "audit", "--user", "", "--json")[0] == 1
    assert cli("tokens", "audit", "--user", "x" * 25, "--json")[0] == 1
    assert cli("tokens", "audit", "--user", "nobody", "--json") == (0, "[]")
    assert cli("tokens", "audit", "--json")[0] == 2
    assert cli("tokens", "audit", "--user", "nobody")[0] == 2
    assert cli("tokens", "audit", "--user", "nobody", "--json", "--failed")[0] == 2
    assert cli("tokens", "audit", "--user", "nobody", "--json", "--limit", "5")[0] == 2


def test_audit_default_behaviour_unchanged(cli):
    cli("tokens", "create", "a", "--ttl", "30d")
    code, out = cli("tokens", "audit")
    assert code == 0 and "create" in out


@pytest.mark.parametrize("name", ["default", "local"])
def test_new_flags_work_on_default_and_local_instances(temp_home, clock, name):
    inst = get_instance(name, temp_home)
    def run(*argv):
        lines = []
        code = eh_cli.main(["--home", str(inst.home), "--instance", name, *argv], out=lines.append, clock=clock)
        return code, "\n".join(lines)
    assert run("tokens", "create", "example.eventhub", "--ttl", "30d")[0] == 0
    path = inst.home / "secrets" / "eventhub-server-waker.token"
    assert run("tokens", "rotate", "example.eventhub", "--file", str(path))[0] == 0
    assert path.exists() and os.stat(path).st_mode & 0o777 == 0o600
    assert len(json.loads(run("tokens", "audit", "--user", "example", "--json")[1])) == 1


# ---- hardening: path checks, cleanup rule, fsync -----------------------------------------------------------------
from pathlib import Path
from eventhub.auth import AuthStore


def _rotations(cli):
    return cli("tokens", "audit")[1].count(" rotate ")


def test_rotate_file_refuses_dotdot_and_symlinked_ancestor(cli, inst):
    cli("tokens", "create", "waker", "--ttl", "30d")
    real = inst.home.resolve() / "real"
    real.mkdir()
    (inst.home.resolve() / "lnk").symlink_to(real)
    assert cli("tokens", "rotate", "waker", "--file", str(real / ".." / "x.token"))[0] == 1
    code, _ = cli("tokens", "rotate", "waker", "--file", str(inst.home.resolve() / "lnk" / "sub" / "x.token"))
    assert code == 1 and not (real / "sub").exists()
    code, _ = cli("tokens", "create", "other", "--ttl", "30d", "--file", str(inst.home.resolve() / "lnk" / "y.token"))
    assert code == 1 and not (real / "y.token").exists()
    assert _rotations(cli) == 0


def test_rotate_file_creates_each_new_parent_0700(cli, inst):
    cli("tokens", "create", "waker", "--ttl", "30d")
    old = os.umask(0)
    try:
        base = inst.home.resolve() / "a"
        code, _ = cli("tokens", "rotate", "waker", "--file", str(base / "b" / "c" / "t.token"))
    finally:
        os.umask(old)
    assert code == 0
    for d in (base, base / "b", base / "b" / "c"):
        assert (d.stat().st_mode & 0o777) == 0o700


def test_failed_write_unlinks_own_file_and_rotates_nothing(cli, inst, monkeypatch):
    cli("tokens", "create", "waker", "--ttl", "30d")
    path = inst.home.resolve() / "t.token"
    def boom(fd):
        raise OSError("disk")
    monkeypatch.setattr(os, "fsync", boom)
    assert cli("tokens", "rotate", "waker", "--file", str(path))[0] == 1
    assert not path.exists() and _rotations(cli) == 0


def test_fsync_is_called_before_commit(cli, inst, monkeypatch):
    cli("tokens", "create", "waker", "--ttl", "30d")
    calls = []
    real = os.fsync
    monkeypatch.setattr(os, "fsync", lambda fd: (calls.append(1), real(fd))[1])
    assert cli("tokens", "rotate", "waker", "--file", str(inst.home.resolve() / "t.token"))[0] == 0
    assert calls


def test_failure_after_delivery_but_rolled_back_unlinks(cli, inst, monkeypatch):
    cli("tokens", "create", "waker", "--ttl", "30d")
    path = inst.home.resolve() / "t.token"
    orig = AuthStore.rotate
    def rot(self, sel, grace=None, deliver=None):
        def d(tok):
            deliver(tok)
            raise RuntimeError("commit failed")
        return orig(self, sel, grace, deliver=d)
    monkeypatch.setattr(AuthStore, "rotate", rot)
    with pytest.raises(RuntimeError):
        cli("tokens", "rotate", "waker", "--file", str(path))
    assert not path.exists() and _rotations(cli) == 0


def test_ambiguous_failure_after_commit_keeps_file(cli, inst, monkeypatch):
    cli("tokens", "create", "waker", "--ttl", "30d")
    path = inst.home.resolve() / "t.token"
    orig = AuthStore.rotate
    def rot(self, *a, **k):
        orig(self, *a, **k)
        raise RuntimeError("after commit")
    monkeypatch.setattr(AuthStore, "rotate", rot)
    code, out = cli("tokens", "rotate", "waker", "--file", str(path))
    assert code == 1 and path.exists() and "unknown" in out and str(path) in out
    assert path.read_text().startswith("eh_")


def test_keyboard_interrupt_before_commit_unlinks_own_file(cli, inst, monkeypatch):
    cli("tokens", "create", "waker", "--ttl", "30d")
    path = inst.home.resolve() / "t.token"
    def boom(fd):
        raise KeyboardInterrupt
    monkeypatch.setattr(os, "fsync", boom)
    with pytest.raises(KeyboardInterrupt):
        cli("tokens", "rotate", "waker", "--file", str(path))
    assert not path.exists() and _rotations(cli) == 0
