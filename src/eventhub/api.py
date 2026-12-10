"""EventHub REST API v1 and the SSE stream (docs/eventhub.md sections 4, 5, 7).

`HubApp(ctx).handle(method, path, headers, body, client)` is the whole API as a function (testable without a socket);
`make_server(ctx)` puts it behind a stdlib `ThreadingHTTPServer` on loopback, the feeders' model. Rules no route can bypass:
  * the only write routes are `POST /v1/events` (scope publish) and `POST /v1/cursor` (scope ack). No route changes the kind
    registry, the watch list, a setting or a token (a test reads this module's AST for any such call);
  * a route's scope is checked before its handler runs; scopes are separate (a publisher cannot read, a reader cannot publish);
  * `source` is the token's, never the body's; the store limits it to the kinds that name it;
  * every authenticated call is audited as endpoint template + status (never a query, a body or a secret); failed attempts too;
  * failed token attempts are counted per client address (10 per minute, then 429 for the window); a 403 is not a failure;
    calls are limited per token (120/min, publish tokens 600/min);
  * no exception text, path or SQL reaches a client; every refusal is `{code, reason, rule}`.
The SSE stream is `id: <n>` + JSON per event, filtered by the hub, with catch-up from `Last-Event-ID` or `after`.
"""
from __future__ import annotations

import ipaddress
import json
import re
import ssl
import threading
import time
from collections import defaultdict, deque
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from eventhub import __version__
from eventhub.auth import NAME_RE, AuthStore
from eventhub.clock import Clock
from eventhub.errors import AuthError, ConfigError, EventHubError, PublishError
from eventhub.store import KIND_RE, LIST_LIMIT, SUBJECT_RE

API_PREFIX = "/v1"
SCOPE_READ, SCOPE_ACK, SCOPE_PUBLISH = "read", "ack", "publish"
MAX_BODY = 1024 * 1024
MAX_BATCH = 100
REQUEST_TIMEOUT = 10
RATE_PER_MINUTE = 120               # per token
PUBLISH_RATE_PER_MINUTE = 600       # per publish token
FAILURES_PER_MINUTE = 10            # failed token attempts per client address before it is blocked for the window
HEARTBEAT_SECONDS = 15.0
POLL_SECONDS = 1.0
MAX_STREAMS = 32
CATCH_UP_BATCH = 500
DEFAULT_LIMIT = 100
QUALITY = "n/a"                     # events are not provider market data (the string DataFeeder uses where no provider applies)
RULE = "eventhub request validation"
INT_RE = re.compile(r"^[0-9]{1,18}\Z")
EVENT_FIELDS = ("id", "source", "kind", "subject", "ref", "event_time", "ingest_time", "payload")


class ApiError(Exception):
    def __init__(self, status: int, code: str, reason: str, rule: str = RULE, extra: dict | None = None):
        super().__init__(reason)
        self.status, self.code, self.reason, self.rule, self.extra = status, code, reason, rule, extra or {}

    def body(self) -> dict:
        return {"code": self.code, "reason": self.reason, "rule": self.rule, **self.extra}


def _fail(status, code, reason, rule=RULE, **extra):
    raise ApiError(status, code, reason, rule, extra)


def _unprocessable(reason):
    _fail(422, "unprocessable", reason)


@dataclass
class StreamSpec:
    after: int
    filters: dict


@dataclass
class Response:
    status: int
    body: dict | None
    headers: dict = field(default_factory=dict)
    stream: StreamSpec | None = None


class _Window:
    """Counts events per key inside a sliding window, on the injected clock."""

    def __init__(self, clock: Clock, seconds: int = 60):
        self.clock, self.seconds = clock, seconds
        self._hits: dict = defaultdict(deque)
        self._lock = threading.Lock()

    def _trim(self, key):
        edge = self.clock.now() - timedelta(seconds=self.seconds)
        hits = self._hits[key]
        while hits and hits[0] <= edge:
            hits.popleft()
        return hits

    def count(self, key) -> int:
        with self._lock:
            return len(self._trim(key))

    def add(self, key) -> int:
        with self._lock:
            hits = self._trim(key)
            hits.append(self.clock.now())
            return len(hits)


@dataclass
class HubContext:
    """What the API needs, injected: an EventStore opened with shared=True, the auth database path, the clock."""
    store: object
    auth_db: object
    clock: Clock
    rate_per_minute: int = RATE_PER_MINUTE
    publish_rate_per_minute: int = PUBLISH_RATE_PER_MINUTE
    failures_per_minute: int = FAILURES_PER_MINUTE
    heartbeat_seconds: float = HEARTBEAT_SECONDS
    poll_seconds: float = POLL_SECONDS
    max_streams: int = MAX_STREAMS


@dataclass(frozen=True)
class Route:
    method: str
    template: str
    handler: str
    scope: str | None            # None = public
    pattern: re.Pattern = field(default=None, compare=False, repr=False)


def _route(method, template, handler, scope) -> Route:
    return Route(method, template, handler, scope, re.compile("^" + re.sub(r"\{(\w+)\}", r"(?P<\1>[^/]+)", template) + "$"))


P = API_PREFIX
ROUTES = (
    _route("GET", f"{P}/health", "health", None),
    _route("POST", f"{P}/events", "publish", SCOPE_PUBLISH),
    _route("GET", f"{P}/events", "events", SCOPE_READ),
    _route("GET", f"{P}/events/stream", "stream", SCOPE_READ),
    _route("GET", f"{P}/cursor", "cursor", SCOPE_READ),
    _route("POST", f"{P}/cursor", "ack", SCOPE_ACK),
    _route("GET", f"{P}/kinds", "kinds", SCOPE_READ),
    _route("GET", f"{P}/watch", "watch", SCOPE_READ),
)


@dataclass
class Call:
    query: dict
    body: bytes
    headers: dict
    info: object = None


def _unknown(query, allowed):
    if set(query) - set(allowed):
        _unprocessable(f"unknown query parameter (allowed: {', '.join(sorted(allowed)) or 'none'})")


def _int(value, name):
    if not INT_RE.match(value):
        _unprocessable(f"{name} must be a non-negative integer")
    return int(value)


def _when(value, name):
    try:
        t = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        t = None
    if t is None or t.tzinfo is None:
        _unprocessable(f"{name} must be an ISO 8601 time with a zone (for example 2026-01-05T14:00:00Z)")
    return t.astimezone(timezone.utc)


def _filters(query):
    out = {}
    if "subject" in query:
        if not SUBJECT_RE.match(query["subject"]):
            _unprocessable("bad subject filter")
        out["subject"] = query["subject"]
    if "kind" in query:
        if not KIND_RE.match(query["kind"]):
            _unprocessable("bad kind filter")
        out["kind"] = query["kind"]
    if "source" in query:
        if not NAME_RE.match(query["source"]):
            _unprocessable("bad source filter")
        out["source"] = query["source"]
    return out


def event_json(e) -> dict:
    d = asdict(e)
    return {k: d[k] for k in EVENT_FIELDS}


class HubApp:
    def __init__(self, ctx: HubContext):
        self.ctx = ctx
        self._rate = _Window(ctx.clock)
        self._failures = _Window(ctx.clock)
        self._lock = threading.RLock()                 # serialises use of the shared store connection
        self._cond = threading.Condition()
        self._gen = 0                                  # bumped on every stored event: wakes the streams
        self._streams = 0
        self.stopping = threading.Event()

    @staticmethod
    def route_table() -> list[dict]:
        return [{"method": r.method, "path": r.template, "scope": r.scope} for r in ROUTES]

    def stop(self):
        self.stopping.set()
        with self._cond:
            self._cond.notify_all()

    # ---- entry point ------------------------------------------------------------------------------
    def handle(self, method: str, raw_path: str, headers: dict, body: bytes = b"", client: str = "-") -> Response:
        headers = {k.lower(): v for k, v in headers.items()}
        url = urlparse(raw_path)
        try:
            route = self._match(method, url.path)
            query = self._query(url.query)
            if len(body) > MAX_BODY:
                _fail(413, "body_too_large", f"bodies are limited to {MAX_BODY} bytes", "eventhub size limits")
            response = self._run(route, Call(query, body, headers), client)
        except ApiError as e:
            response = Response(e.status, e.body())
            if e.status == 405:
                response.headers["Allow"] = response.body.pop("allow")
        except Exception:  # noqa: BLE001 - deliberately generic: no exception text, path or SQL reaches a client
            response = Response(500, {"code": "internal_error", "reason": "internal error", "rule": "-"})
        if response.body is not None:
            response.body = {"as_of": self.ctx.clock.now().isoformat(), "quality": QUALITY, **response.body}
        response.headers.setdefault("Cache-Control", "no-store")
        return response

    @staticmethod
    def _query(text):
        parsed = parse_qs(text, keep_blank_values=True)
        if any(len(v) > 1 for v in parsed.values()):
            _unprocessable("a query parameter was given twice")
        return {k: v[0] for k, v in parsed.items()}

    def _match(self, method, path):
        allowed = []
        for route in ROUTES:
            if route.pattern.match(path):
                if route.method == method:
                    return route
                allowed.append(route.method)
        if allowed:
            _fail(405, "method_not_allowed", f"{method} is not allowed here", "eventhub routes", allow=", ".join(allowed))
        _fail(404, "not_found", "no such route", "eventhub routes")

    # ---- authentication, limits, audit --------------------------------------------------------------
    def _run(self, route, call, client) -> Response:
        if route.scope is None:
            return self._call(route, call)
        auth = AuthStore(self.ctx.auth_db, self.ctx.clock)
        try:
            if self._failures.count(client) >= self.ctx.failures_per_minute:
                _fail(429, "too_many_failures", "too many failed attempts from this address; wait a minute", "eventhub tokens")
            token = self._bearer(call.headers)
            if token is None:
                self._failed(auth, client)
                _fail(401, "unauthenticated", "a bearer token is required", "eventhub tokens")
            info = self._verify(auth, token, route, client)
            call.info = info
            endpoint, status = f"{route.method} {route.template}", 500
            try:
                limit = self.ctx.publish_rate_per_minute if SCOPE_PUBLISH in info.scopes else self.ctx.rate_per_minute
                if self._rate.add(info.id) > limit:
                    _fail(429, "rate_limited", "too many requests for this token; wait a minute", "eventhub rate limits")
                response = self._call(route, call)
                status = response.status
                return response
            except ApiError as e:
                status = e.status
                raise
            finally:
                auth.audit_call(info, endpoint, status)
        finally:
            auth.close()

    def _failed(self, auth, client):
        if self._failures.add(client) == self.ctx.failures_per_minute:
            auth.audit_lockout()

    @staticmethod
    def _bearer(headers):
        scheme, _, value = headers.get("authorization", "").partition(" ")
        return value.strip() if scheme.lower() == "bearer" and value.strip() else None

    def _verify(self, auth, token, route, client):
        endpoint = f"{route.method} {route.template}"
        try:
            return auth.verify(token, required_scope=route.scope)
        except AuthError as e:
            message = str(e)
            if message.startswith("missing scope"):
                auth.audit_denied(e, endpoint, 403)
                _fail(403, "forbidden", message, "eventhub tokens")
            if message in ("token revoked", "token expired"):
                _fail(401, "unauthenticated", message, "eventhub tokens")
            self._failed(auth, client)
            _fail(401, "unauthenticated", message, "eventhub tokens")

    def _call(self, route, call) -> Response:
        result = getattr(self, f"_h_{route.handler}")(call)
        return result if isinstance(result, Response) else Response(200, result)

    # ---- handlers ---------------------------------------------------------------------------------
    @staticmethod
    def _json_object(call):
        try:
            data = json.loads(call.body.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            _fail(400, "bad_request", "the body must be a JSON object")
        if not isinstance(data, dict):
            _fail(400, "bad_request", "the body must be a JSON object")
        return data

    def _h_health(self, call):
        _unknown(call.query, ())
        with self._lock:
            return {"status": "ready", "version": __version__, "max_id": self.ctx.store.max_id(),
                    "sources": self.ctx.store.last_publish_by_source()}

    def _h_publish(self, call):
        _unknown(call.query, ())
        data = self._json_object(call)
        if "events" in data:
            if set(data) != {"events"}:
                _unprocessable("send either one fact or {\"events\": [...]}, not both")
            facts = data["events"]
            if not isinstance(facts, list) or not 1 <= len(facts) <= MAX_BATCH:
                _unprocessable(f"events must be a list of 1 to {MAX_BATCH} facts")
            numbered = True
        else:
            facts, numbered = [data], False
        source = call.info.source
        if not source:
            _fail(403, "forbidden", "this token has no source", "eventhub tokens")
        try:
            with self._lock:
                results = self.ctx.store.publish_many(source, facts, numbered=numbered)
        except PublishError as e:
            _fail(e.status, "forbidden" if e.status == 403 else "unprocessable", str(e))
        counts = {s: sum(1 for r in results if r.status == s) for s in ("stored", "duplicate", "unwatched")}
        if counts["stored"]:
            with self._cond:
                self._gen += 1
                self._cond.notify_all()
        return {"stored": counts["stored"], "duplicates": counts["duplicate"], "unwatched": counts["unwatched"]}

    def _h_events(self, call):
        q = call.query
        _unknown(q, {"after", "limit", "subject", "kind", "source", "since", "until"})
        after = _int(q["after"], "after") if "after" in q else 0
        limit = _int(q["limit"], "limit") if "limit" in q else DEFAULT_LIMIT
        if not 1 <= limit <= LIST_LIMIT:
            _unprocessable(f"limit must be between 1 and {LIST_LIMIT}")
        since = _when(q["since"], "since") if "since" in q else None
        until = _when(q["until"], "until") if "until" in q else None
        filters = _filters(q)
        with self._lock:
            self._check_after(after)
            rows = self.ctx.store.list_events(after, limit, since=since, until=until, **filters)
        return {"events": [event_json(e) for e in rows], "next_after": rows[-1].id if rows else after,
                "has_more": len(rows) == limit}

    def _check_after(self, after):
        """A position beyond the newest event is refused, never silently accepted: it would skip events published later."""
        if after > self.ctx.store.max_id():
            _unprocessable("after is beyond the newest event; use a position you were given")

    def _h_stream(self, call):
        q = call.query
        _unknown(q, {"after", "subject", "kind", "source"})
        filters = _filters(q)
        raw = call.headers.get("last-event-id")
        if raw is not None:
            after = _int(raw.strip(), "Last-Event-ID")
        elif "after" in q:
            after = _int(q["after"], "after")
        else:
            after = None                                   # no position: live events only
        with self._lock:
            if after is None:
                after = self.ctx.store.max_id()
            self._check_after(after)
        with self._cond:
            if self._streams >= self.ctx.max_streams:
                _fail(429, "too_many_streams", "too many open streams", "eventhub rate limits")
            self._streams += 1
        return Response(200, None, stream=StreamSpec(after, filters))

    def release_stream(self):
        with self._cond:
            self._streams -= 1

    def run_stream(self, spec: StreamSpec, write):
        """Write catch-up, then live events, until the client goes away (`write` raises OSError) or the hub stops. The caller
        releases the slot taken by `_h_stream` (`release_stream`)."""
        pos, last_write = spec.after, time.monotonic()
        write("retry: 3000\n: connected\n\n")
        while not self.stopping.is_set():
            gen = self._gen
            with self._lock:
                top = self.ctx.store.max_id()
                rows = self.ctx.store.list_events(pos, CATCH_UP_BATCH, **spec.filters)
            for e in rows:
                write(f"id: {e.id}\ndata: {json.dumps(event_json(e), separators=(',', ':'))}\n\n")
                pos, last_write = e.id, time.monotonic()
            if len(rows) == CATCH_UP_BATCH:
                continue
            pos = max(pos, top)                             # everything up to `top` that matched has been sent
            if time.monotonic() - last_write >= self.ctx.heartbeat_seconds:
                write(": heartbeat\n\n")
                last_write = time.monotonic()
            with self._cond:
                self._cond.wait_for(lambda: self._gen != gen or self.stopping.is_set(),
                                    timeout=min(self.ctx.poll_seconds, self.ctx.heartbeat_seconds))

    def _h_cursor(self, call):
        _unknown(call.query, ())
        with self._lock:
            info = self.ctx.store.cursor_info(call.info.name)
            return {"consumer": call.info.name, "last_id": info.last_id if info else 0,
                    "updated_at": info.updated_at if info else None, "max_id": self.ctx.store.max_id()}

    def _h_ack(self, call):
        _unknown(call.query, ())
        data = self._json_object(call)
        if set(data) != {"last_id"}:
            _unprocessable("send {\"last_id\": n}")
        try:
            with self._lock:
                self.ctx.store.set_cursor(call.info.name, data["last_id"])
        except EventHubError as e:
            _unprocessable(str(e))
        return {"consumer": call.info.name, "last_id": data["last_id"]}

    def _h_kinds(self, call):
        _unknown(call.query, ())
        with self._lock:
            kinds = self.ctx.store.list_kinds()
        return {"kinds": [{"name": k.name, "keys": list(k.keys), "sources": list(k.sources), "watch_filtered": k.watch_filtered,
                           "active": k.active, "note": k.note} for k in kinds]}

    def _h_watch(self, call):
        _unknown(call.query, ())
        with self._lock:
            rows = self.ctx.store.list_watch()
        return {"watch": [{"subject": w.subject, "kinds": list(w.kinds) if w.kinds is not None else None, "note": w.note,
                           "active": w.active, "added_at": w.added_at} for w in rows]}


class Handler(BaseHTTPRequestHandler):
    server_version = "eventhub"
    timeout = REQUEST_TIMEOUT

    def log_message(self, fmt, *args):  # headers (and tokens) must never reach a log
        pass

    def _send(self, status, body, headers=None):
        if isinstance(body, dict):
            body = {"as_of": self.server.app.ctx.clock.now().isoformat(), "quality": QUALITY, **body}
        data = json.dumps(body, default=str).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)

    def send_error(self, code, message=None, explain=None):  # stdlib's HTML 4xx/5xx page becomes the JSON envelope
        self.close_connection = True
        self.request_version = "HTTP/1.1"               # stdlib leaves HTTP/0.9 (no status line) on a request it could not parse
        try:
            self._send(code, {"code": "bad_request" if code < 500 else "unsupported",
                              "reason": message or self.responses.get(code, ("error",))[0], "rule": "eventhub http"},
                       {"Connection": "close"})
        except OSError:
            pass

    def handle_one_request(self):
        try:
            super().handle_one_request()
        except (ConnectionError, TimeoutError):
            self.close_connection = True
        except Exception:  # noqa: BLE001
            try:
                self._send(500, {"code": "internal_error", "reason": "internal error", "rule": "-"})
            except OSError:
                pass
            self.close_connection = True

    def _dispatch(self):
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            length = -1
        if length < 0:
            return self._send(400, {"code": "bad_request", "reason": "bad Content-Length", "rule": "eventhub size limits"})
        if length > MAX_BODY:
            return self._send(413, {"code": "body_too_large", "reason": f"bodies are limited to {MAX_BODY} bytes",
                                    "rule": "eventhub size limits"})
        body = self.rfile.read(length) if length else b""
        app = self.server.app
        response = app.handle(self.command, self.path, dict(self.headers), body, self.client_address[0])
        if response.stream is None:
            return self._send(response.status, response.body, response.headers)
        self.close_connection = True
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Connection", "close")
            self.send_header("X-Accel-Buffering", "no")
            self.end_headers()

            def write(text):
                self.wfile.write(text.encode())
                self.wfile.flush()
            app.run_stream(response.stream, write)
        except OSError:
            pass                                            # the client went away
        finally:
            app.release_stream()

    do_GET = do_POST = do_PUT = do_DELETE = do_PATCH = _dispatch


def _is_loopback(host: str) -> bool:
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


class _Server(ThreadingHTTPServer):
    request_queue_size = 64
    daemon_threads = True

    def shutdown(self):
        self.app.stop()                                     # open streams end
        super().shutdown()


def make_server(ctx: HubContext, host: str = "127.0.0.1", port: int = 0, tls: ssl.SSLContext | None = None,
                app: HubApp | None = None) -> ThreadingHTTPServer:
    """Create (not start) the API server. Beyond loopback it refuses to start without TLS. `app` lets a caller (and tests) share
    one HubApp, with its lock and limits, between direct calls and the socket."""
    if not _is_loopback(host) and tls is None:
        raise ConfigError(f"refusing to bind {host}: the eventhub API is plain HTTP on loopback only; give a TLS context "
                          "or put it behind a private tunnel")
    server = _Server((host, port), Handler)
    server.app = app or HubApp(ctx)
    if tls is not None:
        server.socket = tls.wrap_socket(server.socket, server_side=True)
    return server
