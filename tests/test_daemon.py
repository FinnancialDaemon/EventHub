"""The daemon: serves the API on loopback, pidfile lifecycle, signals, refusals, log hygiene, start/stop."""
import http.client
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from eventhub import daemon
from eventhub.auth import AuthStore
from eventhub.clock import SystemClock
from eventhub.config import get_instance

SRC = str(Path(__file__).resolve().parents[1] / "src")


def _stopped():
    """An already-set stop event: a daemon that wrongly starts then exits at once (a failing assertion, not a hang)."""
    e = threading.Event()
    e.set()
    return e


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def get(port, path, token=None, method="GET", body=None):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    h = {"Authorization": f"Bearer {token}"} if token else {}
    c.request(method, path, body=json.dumps(body) if body is not None else None, headers=h)
    r = c.getresponse()
    data = json.loads(r.read() or b"null")
    c.close()
    return r.status, data


class Running:
    """The daemon in a thread of this process (no signals), with its log lines captured."""

    def __init__(self, inst, **kw):
        self.lines, self.stop, self.ready, self.code = [], threading.Event(), threading.Event(), []
        self.port = None

        def on_ready(p):
            self.port = p
            self.ready.set()
        self.thread = threading.Thread(target=lambda: self.code.append(daemon.run_with_pidfile(
            inst, self.lines.append, stop=self.stop, on_ready=on_ready, handle_signals=False, **kw)))
        self.thread.start()

    def wait(self):
        assert self.ready.wait(5) or not self.thread.is_alive()
        return self

    def shutdown(self):
        self.stop.set()
        self.thread.join(10)
        assert not self.thread.is_alive()
        return self.code[0]


@pytest.fixture
def inst(temp_home):
    return get_instance("paper", temp_home)


def test_serves_the_api_then_stops_cleanly(inst):
    d = Running(inst, port=0).wait()
    try:
        status, body = get(d.port, "/v1/health")
        assert status == 200 and body["status"] == "ready"
        assert inst.pidfile.read_text() == str(os.getpid())
        assert inst.events_db.exists() and inst.auth_db.exists()
        assert oct(inst.auth_db.stat().st_mode & 0o777) == "0o600"
    finally:
        code = d.shutdown()
    assert code == 0 and not inst.pidfile.exists()
    assert any("eventhub up on 127.0.0.1:" in x for x in d.lines) and d.lines[-1] == "eventhub stopped"
    with pytest.raises(OSError):
        get(d.port, "/v1/health")


def test_publish_and_list_over_http(inst):
    a = AuthStore(inst.auth_db, SystemClock())
    d = Running(inst, port=0).wait()
    try:
        from eventhub.store import EventStore
        s = EventStore(inst.events_db, SystemClock())
        s.add_kind("note", ["k"], ["tester"], False, "")
        s.close()
        pub = a.create("pub", ["publish"], ttl="30d", source="tester")[1]
        rd = a.create("rd", ["read"], ttl="30d")[1]
        st, body = get(d.port, "/v1/events", pub, "POST",
                       {"events": [{"kind": "note", "subject": "", "ref": "r1", "event_time": "2026-01-05T14:00:00Z", "payload": {"k": "v"}}]})
        assert st == 200 and body["stored"] == 1, body
        st, body = get(d.port, "/v1/events", rd)
        assert st == 200 and [e["kind"] for e in body["events"]] == ["note"]
    finally:
        d.shutdown()
        a.close()


def test_default_port_comes_from_the_instance(temp_home):
    assert get_instance("default", temp_home).port == 8704 and get_instance("live", temp_home).port == 8804


def test_refuses_a_non_loopback_bind_without_tls(inst):
    lines = []
    code = daemon.run_with_pidfile(inst, lines.append, host="0.0.0.0", port=0, stop=_stopped(), handle_signals=False)
    assert code == 1 and any("refusing to bind 0.0.0.0" in x for x in lines)
    assert not inst.pidfile.exists()


def test_port_in_use_exits_1_and_removes_the_pidfile(inst):
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        s.listen()
        lines = []
        code = daemon.run_with_pidfile(inst, lines.append, port=s.getsockname()[1], stop=_stopped(), handle_signals=False)
    assert code == 1 and any("could not start" in x for x in lines) and not inst.pidfile.exists()


def test_unopenable_database_exits_1(inst):
    inst.events_db.mkdir(parents=True)            # a directory where the database file should be
    lines = []
    code = daemon.run_with_pidfile(inst, lines.append, port=0, stop=_stopped(), handle_signals=False)
    assert code == 1 and any("could not open its database" in x for x in lines) and not inst.pidfile.exists()


def test_second_daemon_for_the_same_instance_is_refused(inst):
    inst.run_dir.mkdir(parents=True)
    other = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    try:
        inst.pidfile.write_text(str(other.pid))
        lines = []
        code = daemon.run_with_pidfile(inst, lines.append, port=0, stop=_stopped(), handle_signals=False)
        assert code == 1 and any(f"already runs for instance paper (pid {other.pid})" in x for x in lines)
        assert inst.pidfile.read_text() == str(other.pid)          # the running daemon's pidfile is left alone
    finally:
        other.kill()
        other.wait()


def test_stale_pidfile_is_replaced_and_removed_on_exit(inst):
    inst.run_dir.mkdir(parents=True)
    dead = subprocess.Popen([sys.executable, "-c", "pass"])
    dead.wait()
    inst.pidfile.write_text(str(dead.pid))
    d = Running(inst, port=0).wait()
    assert inst.pidfile.read_text() == str(os.getpid())
    assert d.shutdown() == 0 and not inst.pidfile.exists()


def test_read_pid(inst):
    assert daemon.read_pid(inst) is None
    inst.run_dir.mkdir(parents=True)
    inst.pidfile.write_text("not a number")
    assert daemon.read_pid(inst) is None
    inst.pidfile.write_text(str(os.getpid()))
    assert daemon.read_pid(inst) == os.getpid()


@pytest.mark.skipif(
    not sys.platform.startswith("linux"),
    reason="Linux /proc/<pid>/stat zombie state",
)
def test_pid_alive_treats_linux_zombie_as_stopped():
    proc = subprocess.Popen([sys.executable, "-c", "pass"])
    try:
        os.waitid(os.P_PID, proc.pid, os.WEXITED | os.WNOWAIT)
        assert not daemon.pid_alive(proc.pid)
    finally:
        proc.wait()


def test_log_lines_have_no_secret_and_a_timestamp(inst, capsys):
    a = AuthStore(inst.auth_db, SystemClock())
    token = a.create("rd", ["read"], ttl="30d")[1]
    a.close()
    # the real sink (no `out` given): send a bad and a good request, and look at what was printed
    box = {}
    stop, ready = threading.Event(), threading.Event()
    t = threading.Thread(target=lambda: box.setdefault("code", daemon.run(inst, port=0, stop=stop, on_ready=lambda p: (box.setdefault("p", p), ready.set()), handle_signals=False)))
    t.start()
    assert ready.wait(5)
    get(box["p"], "/v1/events", token)
    get(box["p"], "/v1/events", "eh_bad_token")
    stop.set()
    t.join(10)
    out = capsys.readouterr().out
    assert token not in out and "eh_" not in out and "Bearer" not in out
    first = out.splitlines()[0]
    assert first[4] == "-" and first[10] == "T" and first[19] == "Z" and "eventhub up on 127.0.0.1" in first


# ---- a real process: signals, start/stop, status ---------------------------------------------------------------------
def spawn(inst, *args):
    env = {**os.environ, "PYTHONPATH": SRC}
    return subprocess.Popen([sys.executable, "-m", "eventhub", "--home", str(inst.home), "--instance", inst.name, *args],
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=env)


def wait_health(port, proc=None):
    for _ in range(100):
        if proc is not None and proc.poll() is not None:
            return False
        try:
            if get(port, "/v1/health")[0] == 200:
                return True
        except OSError:
            time.sleep(0.1)
    return False


@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGINT])
def test_signal_stops_the_process_cleanly(inst, sig):
    port = free_port()
    p = spawn(inst, "--port", str(port), "run")
    try:
        assert wait_health(port, p)
        assert inst.pidfile.read_text() == str(p.pid)
        p.send_signal(sig)
        out, _ = p.communicate(timeout=15)
    finally:
        if p.poll() is None:
            p.kill()
    assert p.returncode == 0 and "eventhub stopped" in out
    assert not inst.pidfile.exists()


def test_bare_command_runs_the_daemon(inst):
    port = free_port()
    p = spawn(inst, "--port", str(port))
    try:
        assert wait_health(port, p)
        p.send_signal(signal.SIGTERM)
        p.communicate(timeout=15)
    finally:
        if p.poll() is None:
            p.kill()
    assert p.returncode == 0


def cli_run(inst, port, *args):
    """The CLI as its own process, as a user runs it: the background daemon is then not our child (no zombie)."""
    r = subprocess.run([sys.executable, "-m", "eventhub", "--home", str(inst.home), "--instance", inst.name, "--port", str(port), *args],
                       capture_output=True, text=True, env={**os.environ, "PYTHONPATH": SRC}, timeout=60)
    return r.returncode, r.stdout.strip()


def test_start_status_stop(inst):
    port = free_port()
    try:
        code, out = cli_run(inst, port, "start")
        assert code == 0 and f"eventhub up on 127.0.0.1:{port}" in out
        pid = daemon.read_pid(inst)
        assert pid and cli_run(inst, port, "start") == (1, f"eventhub already runs (pid {pid})")
        assert cli_run(inst, port, "status") == (0, f"daemon: running (pid {pid}, port {port}, health ok)")
        assert cli_run(inst, port, "stop") == (0, "eventhub stopped")
        assert not inst.pidfile.exists() and not daemon.pid_alive(pid)
        assert cli_run(inst, port, "stop") == (0, "eventhub is not running")
        assert cli_run(inst, port, "status") == (0, "daemon: not running (eventhub start)")
        log = inst.logfile.read_text()
        assert "eventhub up on 127.0.0.1" in log and "eventhub stopped" in log
    finally:
        pid = daemon.read_pid(inst)
        if pid:
            os.kill(pid, 9)


def test_start_reports_a_daemon_that_dies_at_start(inst):
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        s.listen()
        code, out = cli_run(inst, s.getsockname()[1], "start")
    assert code == 1 and "exited at start (code 1)" in out and str(inst.logfile) in out
    assert "could not start" in inst.logfile.read_text()
    assert not inst.pidfile.exists()
