"""The eventhub daemon: `python -m eventhub [--instance NAME] [--home DIR] [--port N] [run]` (docs/eventhub.md section 13).

Opens `events.db` and the token database, serves the REST API and the SSE stream on 127.0.0.1 and waits. SIGTERM/SIGINT stop the
server (open streams end) and close the databases; the pidfile is removed on every exit path. The hub has no scheduler: it only
reacts to requests, so there is nothing else to run. Log lines carry a UTC time and never a header, a token or a request body.
Exit codes of `run`: 0 clean stop, 1 refused or failed to start (already running, database or port unavailable).
"""
import os
import signal
import threading
import urllib.error
import urllib.request
from datetime import timezone

from eventhub.api import HubContext, make_server
from eventhub.clock import SystemClock
from eventhub.errors import EventHubError
from eventhub.store import EventStore

LOOPBACK = "127.0.0.1"


def make_out(clock=None):
    """The default log sink: one line per message, prefixed with the UTC time, flushed (the log file is read while it runs)."""
    clock = clock or SystemClock()

    def out(text):
        print(f"{clock.now().astimezone(timezone.utc):%Y-%m-%dT%H:%M:%SZ} {text}", flush=True)
    return out


def run(instance, out=None, *, port=None, host=LOOPBACK, stop=None, on_ready=None, clock=None, handle_signals=True) -> int:
    """Run the daemon in the foreground until `stop` is set or SIGTERM/SIGINT. Returns the exit code.

    `port`, `host`, `stop`, `on_ready(port)` and `clock` are for tests; a daemon start passes none of them."""
    from eventhub.auth import AuthStore
    clock = clock or SystemClock()
    out = out or make_out(clock)
    stop = stop or threading.Event()
    try:
        store = EventStore(instance.events_db, clock, shared=True)
    except (EventHubError, OSError) as e:
        out(f"error: eventhub could not open its database: {e}")
        return 1
    try:
        AuthStore(instance.auth_db, clock).close()           # creates the token file (mode 600) when absent
        ctx = HubContext(store=store, auth_db=instance.auth_db, clock=clock)
        server = make_server(ctx, host, instance.port if port is None else port)
    except (EventHubError, OSError) as e:
        store.close()
        out(f"error: eventhub could not start: {e}")
        return 1
    if handle_signals:
        signal.signal(signal.SIGTERM, lambda *_: stop.set())
        signal.signal(signal.SIGINT, lambda *_: stop.set())
    serving = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.2}, name="eventhub-api", daemon=True)
    bound = server.server_address[1]
    serving.start()
    out(f"eventhub up on {host}:{bound} (instance {instance.name})")
    if on_ready:
        on_ready(bound)
    stop.wait()
    server.shutdown()
    server.server_close()
    serving.join(timeout=5)
    store.close()
    out("eventhub stopped")
    return 0


def health(port) -> bool:
    """GET /v1/health on 127.0.0.1 (no proxy): the daemon answers 200."""
    try:
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(f"http://127.0.0.1:{port}/v1/health", timeout=2) as r:
            return r.status == 200
    except (urllib.error.URLError, OSError, ValueError):
        return False


def _linux_zombie(pid: int) -> bool:
    try:
        with open(f"/proc/{pid}/stat", "rb") as f:
            raw = f.read()
    except OSError:
        return False
    i = raw.rfind(b")")
    return i >= 0 and raw[i + 2:i + 3] == b"Z"


def pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return not _linux_zombie(pid)
    return not _linux_zombie(pid)


def read_pid(instance):
    """The pid in the pidfile when that process is alive, else None (a stale file is removed)."""
    try:
        pid = int(instance.pidfile.read_text().strip())
    except (OSError, ValueError):
        return None
    if pid_alive(pid):
        return pid
    instance.pidfile.unlink(missing_ok=True)
    return None


def run_with_pidfile(instance, out=None, **kwargs) -> int:
    """`run`, guarded by a pidfile: refuses when another daemon of this instance runs; removed on exit."""
    out = out or make_out(kwargs.get("clock"))
    existing = read_pid(instance)
    if existing is not None and existing != os.getpid():
        out(f"error: eventhub already runs for instance {instance.name} (pid {existing})")
        return 1
    instance.run_dir.mkdir(parents=True, exist_ok=True)
    instance.pidfile.write_text(str(os.getpid()))
    try:
        return run(instance, out, **kwargs)
    finally:
        instance.pidfile.unlink(missing_ok=True)
