"""The token store: shape, scopes, source binding, expiry, rotation grace, revocation, audit without secrets."""
import sqlite3
from datetime import timedelta

import pytest

from eventhub.auth import AuthStore, parse_ttl
from eventhub.clock import FakeClock
from eventhub.errors import AuthError, ConfigError

pytestmark = pytest.mark.unit


@pytest.fixture
def env(tmp_path):
    clock = FakeClock()
    return clock, AuthStore(tmp_path / "a.db", clock)


def dump_all(path):
    raw = sqlite3.connect(path)
    rows = list(raw.execute("SELECT * FROM tokens")) + list(raw.execute("SELECT * FROM audit"))
    raw.close()
    return " ".join(str(v) for row in rows for v in row)


def test_token_shape_and_verify(env):
    _, a = env
    _, token = a.create("waker", ["read", "ack"], ttl="30d")
    prefix, tid, secret = token.split("_")
    assert prefix == "eh" and len(tid) == 16 and len(secret) == 64
    info = a.verify(token, "read")
    assert info.name == "waker" and info.scopes == ("ack", "read") and info.source is None
    assert a.verify(token, "ack").call_count == 2


def test_audit_never_holds_the_secret(env):
    _, a = env
    _, token = a.create("waker", ttl="30d")
    a.verify(token, "read")
    with pytest.raises(AuthError):
        a.verify(token, "publish")
    with pytest.raises(AuthError) as e:
        a.verify(token[:-1] + ("0" if token[-1] != "0" else "1"))
    secret = token.split("_")[2]
    assert secret not in " ".join(r.detail for r in a.audit()) and secret not in str(e.value)


def test_unknown_scope_bad_name_and_ttl_refused(env):
    _, a = env
    for kwargs in ({"name": "x", "scopes": ["admin"], "ttl": "30d"}, {"name": "x", "scopes": ["read:untrusted"], "ttl": "30d"},
                   {"name": "x", "scopes": [], "ttl": "30d"}, {"name": "Bad Name", "ttl": "30d"}, {"name": "x", "ttl": None}, {"name": "x", "ttl": "91d"}, {"name": "x", "ttl": "0d"}, {"name": "x", "ttl": "abc"},
                   {"name": "x", "ttl": "99999999999999d"}):
        with pytest.raises(AuthError):
            a.create(**kwargs)
    assert a.list() == []
    assert [r.ok for r in a.audit()] == [False] * 9


def test_max_ttl_is_exactly_90_days_and_ttl_is_required(env):
    clock, a = env
    a.create("max", ttl="90d")
    with pytest.raises(TypeError):
        a.create("dflt")                             # the library has no default lifetime
    with pytest.raises(TypeError):
        a.create("dflt", ["read"])
    by = {t.name: t for t in a.list()}
    assert "dflt" not in by
    assert by["max"].expires_at - by["max"].created_at == timedelta(days=90)


def test_publish_needs_a_source_and_cannot_read_or_ack(env):
    _, a = env
    with pytest.raises(AuthError, match="source"):
        a.create("pub", ["publish"], ttl="30d")
    for other in ("read", "ack"):
        with pytest.raises(AuthError, match="publish"):
            a.create("pub", ["publish", other], source="cron", ttl="30d")
    _, token = a.create("pub", ["publish"], source="cron", ttl="30d")
    info = a.verify(token, "publish")
    assert info.source == "cron" and info.scopes == ("publish",)
    for scope in ("read", "ack"):
        with pytest.raises(AuthError, match="missing scope"):
            a.verify(token, scope)


def test_source_only_on_publish_tokens_and_must_be_a_name(env):
    _, a = env
    with pytest.raises(AuthError, match="source"):
        a.create("r", ["read"], source="cron", ttl="30d")
    for bad in ("Cron", "", "a b", "x" * 41, "../x"):
        with pytest.raises(AuthError, match="source"):
            a.create("p", ["publish"], source=bad, ttl="30d")


def test_a_reader_cannot_publish(env):
    _, a = env
    _, token = a.create("r", ["read", "ack"], ttl="30d")
    with pytest.raises(AuthError, match="missing scope: publish"):
        a.verify(token, "publish")


def test_wrong_secret_expiry_revoke_and_foreign_tokens(env):
    clock, a = env
    _, token = a.create("a", ["read"], ttl="1d")
    secret = token.split("_", 2)[2]
    with pytest.raises(AuthError, match="invalid"):
        a.verify(token[:-1] + ("0" if token[-1] != "0" else "1"))
    for foreign in ("df_" + token[3:], "nf_" + token[3:], "tk_agent_" + secret, "", None, 5, "eh_" + token[3:].upper()):
        with pytest.raises(AuthError, match="invalid"):
            a.verify(foreign)
    clock.advance(days=2)
    with pytest.raises(AuthError, match="expired"):
        a.verify(token)
    _, t2 = a.create("b", ttl="30d")
    a.revoke("b")
    with pytest.raises(AuthError, match="revoked"):
        a.verify(t2)
    with pytest.raises(AuthError, match="already revoked"):
        a.revoke("b")


def test_one_active_token_per_name_but_a_revoked_name_can_be_reused(env):
    _, a = env
    a.create("x", ttl="30d")
    with pytest.raises(AuthError, match="exists"):
        a.create("x", ttl="30d")
    a.revoke("x")
    a.create("x", ttl="30d")
    assert [t.status(FakeClock().now()) for t in a.list()] == ["revoked", "active"]


def test_rotate_keeps_id_scopes_source_and_restarts_expiry(env):
    clock, a = env
    tid, old = a.create("p", ["publish"], ttl="10d", source="newsfeeder")
    clock.advance(days=6)
    tid2, new = a.rotate("p")
    assert tid2 == tid and new != old and new.startswith(f"eh_{tid}_")
    info = a.verify(new, "publish")
    assert info.source == "newsfeeder" and info.expires_at - clock.now() == timedelta(days=10)
    with pytest.raises(AuthError, match="invalid"):
        a.verify(old)                               # no grace: the old secret dies at once


def test_rotate_with_grace(env):
    clock, a = env
    _, old = a.create("a", ttl="30d")
    _, new = a.rotate("a", timedelta(hours=1))
    assert a.verify(new).name == "a" and a.verify(old).name == "a"
    clock.advance(hours=2)
    with pytest.raises(AuthError):
        a.verify(old)
    assert a.verify(new).name == "a"
    with pytest.raises(AuthError, match="grace too long"):
        a.rotate("a", timedelta(days=1, seconds=1))
    with pytest.raises(AuthError, match="negative"):
        a.rotate("a", timedelta(seconds=-1))
    a.rotate("a", timedelta(days=1))               # the maximum itself is allowed


def test_rotate_a_revoked_or_unknown_token_is_refused(env):
    _, a = env
    a.create("a", ttl="30d")
    a.revoke("a")
    with pytest.raises(AuthError, match="revoked"):
        a.rotate("a")
    with pytest.raises(AuthError, match="no such token"):
        a.rotate("nope")


def test_audit_records_every_operation_and_failures_filter(env):
    clock, a = env
    _, token = a.create("a", ttl="30d")
    a.verify(token)
    a.rotate("a")
    with pytest.raises(AuthError):
        a.verify(token)                             # the rotated-out secret
    a.revoke("a")
    events = [(r.event, r.ok) for r in a.audit()]
    assert events == [("create", True), ("verify", True), ("rotate", True), ("verify", False), ("revoke", True)]
    assert [r.event for r in a.audit(failed_only=True)] == ["verify"]
    assert len(a.audit(token="a")) == 5 and len(a.audit(limit=2)) == 2
    assert a.audit(since=clock.now() + timedelta(days=1)) == []


def test_audit_call_and_denied_record_endpoint_and_status_only(env):
    _, a = env
    _, token = a.create("a", ttl="30d")
    info = a.verify(token, "read")
    a.audit_call(info, "GET /v1/events", 200)
    with pytest.raises(AuthError) as e:
        a.verify(token, "publish")
    a.audit_denied(e.value, "POST /v1/events", 403)
    details = [r.detail for r in a.audit() if r.event == "call"]
    assert details == ["GET /v1/events -> 200", "POST /v1/events -> 403"]


def test_a_secret_pasted_as_a_name_never_reaches_the_audit(env, tmp_path):
    _, a = env
    _, token = a.create("a", ttl="30d")
    with pytest.raises(AuthError):
        a.create(token, ttl="30d")                             # somebody pastes a token where the name goes
    a.close()
    assert token.split("_", 2)[2] not in dump_all(tmp_path / "a.db")


def test_the_token_file_is_private_and_stores_no_secret(env, tmp_path):
    _, a = env
    _, token = a.create("x", ttl="30d")
    _, rotated = a.rotate("x", timedelta(hours=1))
    a.close()
    assert ((tmp_path / "a.db").stat().st_mode & 0o777) == 0o600
    dump = dump_all(tmp_path / "a.db")
    for t in (token, rotated):
        assert t.split("_", 2)[2] not in dump and t not in dump


def test_only_a_sha256_of_the_secret_is_stored(env, tmp_path):
    import hashlib
    _, a = env
    _, token = a.create("x", ttl="30d")
    a.close()
    row = sqlite3.connect(tmp_path / "a.db").execute("SELECT secret_hash FROM tokens").fetchone()
    assert row[0] == hashlib.sha256(token.split("_", 2)[2].encode()).hexdigest()


def test_unknown_schema_version_is_refused(tmp_path):
    p = tmp_path / "a.db"
    con = sqlite3.connect(p)
    con.execute("PRAGMA user_version = 99")
    con.close()
    with pytest.raises(ConfigError, match="schema version"):
        AuthStore(p, FakeClock())


def test_reopening_keeps_tokens(tmp_path):
    clock = FakeClock()
    a = AuthStore(tmp_path / "sub" / "a.db", clock)
    _, token = a.create("x", ["read"], ttl="30d")
    a.close()
    assert AuthStore(tmp_path / "sub" / "a.db", clock).verify(token, "read").name == "x"


def test_ttl_none_says_ttl_is_required(env):
    _, a = env
    with pytest.raises(AuthError, match="ttl is required"):
        a.create("x", ttl=None)
