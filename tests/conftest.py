"""Shared fixtures: a temp EVENTHUB_HOME and a no-network guard (loopback stays allowed)."""
import socket

import pytest

LOOPBACK = {"127.0.0.1", "::1", "localhost"}


@pytest.fixture(autouse=True)
def temp_home(tmp_path, monkeypatch):
    """Tests never touch the real ~/.eventhub."""
    home = tmp_path / "eventhub_home"
    home.mkdir()
    monkeypatch.setenv("EVENTHUB_HOME", str(home))
    for var in ("EVENTHUB_PORT", "EVENTHUB_INSTANCE", "FINDAEMON_HOME"):
        monkeypatch.delenv(var, raising=False)
    return home


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    real_connect = socket.socket.connect

    def guarded(self, address, *args, **kwargs):
        if self.family in (socket.AF_INET, socket.AF_INET6):
            host = address[0] if isinstance(address, tuple) else address
            if host not in LOOPBACK:
                raise RuntimeError(f"network access blocked in tests: {host}")
        return real_connect(self, address, *args, **kwargs)

    monkeypatch.setattr(socket.socket, "connect", guarded)


# ---- a hub for the API tests --------------------------------------------------------------------------------------
import json  # noqa: E402
import threading  # noqa: E402
import http.client  # noqa: E402

from eventhub.auth import AuthStore  # noqa: E402
from eventhub.clock import FakeClock  # noqa: E402
from eventhub.config import get_instance  # noqa: E402
from eventhub.store import EventStore  # noqa: E402


class Hub:
    """An API over a temp instance: `request` calls the app as a function; `serve()` starts a real loopback server."""

    def __init__(self, temp_home, **ctx_args):
        from eventhub.api import HubApp, HubContext
        self.inst = get_instance("paper", temp_home)
        self.clock = FakeClock()
        self.store = EventStore(self.inst.events_db, self.clock, shared=True)
        self.auth = AuthStore(self.inst.auth_db, self.clock)
        self.ctx = HubContext(store=self.store, auth_db=self.inst.auth_db, clock=self.clock, **ctx_args)
        self.app = HubApp(self.ctx)
        self.server = None
        self.port = None

    def token(self, name, scopes, source=None):
        return self.auth.create(name, scopes, ttl="30d", source=source)[1]

    def request(self, method, path, token=None, body=None, headers=None, client="127.0.0.1"):
        h = dict(headers or {})
        if token:
            h["Authorization"] = f"Bearer {token}"
        raw = body if isinstance(body, bytes) else (json.dumps(body).encode() if body is not None else b"")
        r = self.app.handle(method, path, h, raw, client)
        return r.status, r.body

    def serve(self):
        from eventhub.api import make_server
        self.server = make_server(self.ctx, "127.0.0.1", 0, app=self.app)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True).start()
        return self.port

    def http(self, method, path, token=None, body=None, headers=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        h = dict(headers or {})
        if token:
            h["Authorization"] = f"Bearer {token}"
        conn.request(method, path, body=json.dumps(body) if body is not None else None, headers=h)
        r = conn.getresponse()
        data = json.loads(r.read() or b"null")
        conn.close()
        return r.status, data

    def close(self):
        if self.server:
            self.server.shutdown()
            self.server.server_close()
        self.store.close()
        self.auth.close()

    def audit_text(self):
        return "\n".join(f"{r.event}|{r.name}|{r.detail}|{r.ok}" for r in self.auth.audit())


@pytest.fixture
def hub(temp_home):
    h = Hub(temp_home)
    yield h
    h.close()


@pytest.fixture
def make_hub(temp_home):
    made = []

    def make(**ctx_args):
        h = Hub(temp_home, **ctx_args)
        made.append(h)
        return h
    yield make
    for h in made:
        h.close()


def fact(kind="source_stale", ref="r1", subject="", payload=None, when="2026-01-05T14:00:00Z"):
    if payload is None:
        payload = {"provider": "p", "last_ok": "2026-01-05"} if kind == "source_stale" else {}
    return {"kind": kind, "subject": subject, "ref": ref, "event_time": when, "payload": payload}
