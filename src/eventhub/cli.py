"""`eventhub ...`: the command line of the hub (docs/eventhub.md). Steps 1-5 of the build order: tokens, kinds, watch, send, daemon, mcp.

  eventhub [--home DIR] [--instance NAME] [--port N] [COMMAND]
    run                                              the daemon in the foreground (the default when no command is given)
    start | stop | status                            the daemon in the background (pidfile, log file) / its state
    tokens create NAME --ttl 30d [--scopes read,ack] [--source SOURCE] [--file PATH]|list|revoke NAME|
           rotate NAME [--grace 1h] [--file PATH]|audit [--failed] [--limit N] | audit --user NAME --json

    kinds list | add NAME --keys a,b --sources x,y [--watch-filtered] [--note TEXT] | disable NAME | enable NAME |
           set NAME [--keys a,b] [--sources x,y] [--watch-filtered|--no-watch-filtered] [--note TEXT]
    mcp [--token-file PATH]                          MCP tool server on stdio, read-only (needs the [mcp] extra)
    send TOPIC [--text TEXT] [--subject S] [--ref KEY] [--at ISO] [--source cron|manual] [--token-file PATH] [--retries N]
    watch add SUBJECT... [--kinds a,b] [--note TEXT] | remove SUBJECT... | disable SUBJECT... | enable SUBJECT... | list

The kind registry and the watch list are the user's (politics): they are changed only here and live in events.db.
A publish token's --source must be named by a registered kind.
Tokens are created only here, at the local CLI (file mode 600 on the auth database is the gate); no network route or tool does it.
A secret is printed (or written to --file) only by `create` and `rotate`; every other output and every error is free of it.
All output goes through `out`. Exit codes: 0 done, 1 refused or failed, 2 usage.
"""
import argparse
import json
import os
import re
import subprocess
import sys
import time
from datetime import timedelta
from pathlib import Path

from eventhub import config, daemon
from eventhub.auth import AuthStore, parse_ttl
from eventhub.clock import SystemClock
from eventhub.errors import ConfigError, EventHubError
from eventhub.send import DEFAULT_RETRIES, SOURCES, send_message
from eventhub.store import EventStore


START_WAIT_S = 10
STOP_WAIT_S = 15


def _start(instance, out):
    pid = daemon.read_pid(instance)
    if pid:
        out(f"eventhub already runs (pid {pid})")
        return 1
    instance.logs_dir.mkdir(parents=True, exist_ok=True)
    argv = [sys.executable, "-m", "eventhub", "--home", str(instance.home), "--instance", instance.name,
            "--port", str(instance.port), "run"]
    with open(instance.logfile, "ab") as log:
        proc = subprocess.Popen(argv, stdout=log, stderr=log, stdin=subprocess.DEVNULL, start_new_session=True)
    deadline = time.time() + START_WAIT_S
    while time.time() < deadline:
        if proc.poll() is not None:
            out(f"error: eventhub exited at start (code {proc.returncode}); see {instance.logfile}")
            return 1
        if daemon.health(instance.port):
            out(f"eventhub up on 127.0.0.1:{instance.port} (pid {proc.pid})")
            return 0
        time.sleep(0.2)
    out(f"error: eventhub did not answer on port {instance.port} within {START_WAIT_S}s; see {instance.logfile}")
    return 1


def _stop(instance, out):
    pid = daemon.read_pid(instance)
    if pid is None:
        out("eventhub is not running")
        return 0
    os.kill(pid, 15)
    deadline = time.time() + STOP_WAIT_S
    while time.time() < deadline:
        if not daemon.pid_alive(pid):
            instance.pidfile.unlink(missing_ok=True)
            out("eventhub stopped")
            return 0
        time.sleep(0.2)
    out(f"error: pid {pid} did not stop within {STOP_WAIT_S}s")
    return 1


def _status(instance, out):
    pid = daemon.read_pid(instance)
    if pid is None:
        out("daemon: not running (eventhub start)")
        return 0
    out(f"daemon: running (pid {pid}, port {instance.port}, health {'ok' if daemon.health(instance.port) else 'NOT ANSWERING'})")
    return 0


def run(args, instance, *, out=print, clock=None, sleep=time.sleep):
    clock = clock or SystemClock()
    if args.cmd in (None, "run"):
        return daemon.run_with_pidfile(instance, None)
    if args.cmd == "start":
        return _start(instance, out)
    if args.cmd == "stop":
        return _stop(instance, out)
    if args.cmd == "status":
        return _status(instance, out)
    if args.cmd == "send":
        return send_message(instance, args, clock, out, sleep)
    if args.cmd == "mcp":
        return _mcp(args, instance)
    try:
        if args.cmd == "tokens":
            return _tokens(args, instance, clock, out)
        store = EventStore(instance.events_db, clock)
        try:
            return _kinds(args, store, out) if args.cmd == "kinds" else _watch(args, store, out)
        finally:
            store.close()
    except (EventHubError, ValueError) as e:
        out(f"error: {e}")
        return 1


# ---- mcp ------------------------------------------------------------------------------------------------------
def _mcp(args, instance):
    """The agent tool server on stdio (read-only, loopback only). stdout belongs to the protocol, so messages go to stderr."""
    token_file = Path(args.token_file).expanduser() if args.token_file else instance.secrets_dir / "mcp.token"
    hint = f"create one with: eventhub tokens create mcp --ttl 30d --scopes read --file {token_file}"
    try:
        from eventhub import mcp_server
        return mcp_server.run_stdio(f"http://127.0.0.1:{instance.port}", token_file)
    except ImportError:
        print("error: the mcp package is not installed; run: pip install -e '.[mcp]'", file=sys.stderr)
        return 1
    except SystemExit as e:
        print(f"error: {e}; {hint}", file=sys.stderr)
        return 1


# ---- kinds and watch ------------------------------------------------------------------------------------------
def _csv(text):
    return [v.strip() for v in text.split(",") if v.strip()] if text else []


def _kinds(args, store, out):
    cmd = args.kinds_cmd
    if cmd == "add":
        store.add_kind(args.name, _csv(args.keys), _csv(args.sources), args.watch_filtered, args.note or "")
        out(f"kind {args.name} added")
    elif cmd == "set":
        store.set_kind(args.name, _csv(args.keys) if args.keys is not None else None,
                       _csv(args.sources) if args.sources is not None else None, args.watch_filtered, args.note)
        out(f"kind {args.name} changed (existing tokens are not touched)")
    elif cmd in ("disable", "enable"):
        store.set_kind_active(args.name, cmd == "enable")
        out(f"kind {args.name} {cmd}d")
    else:
        for k in store.list_kinds():
            out(f"{k.name:14} {'active' if k.active else 'disabled':8} {'watch_filtered' if k.watch_filtered else 'always_stored':14} "
                f"keys={','.join(k.keys)} sources={','.join(k.sources)}" + (f"  # {k.note}" if k.note else ""))
    return 0


def _watch(args, store, out):
    cmd = args.watch_cmd
    if cmd == "add":
        store.add_watch(args.subjects, _csv(args.kinds) if args.kinds is not None else None, args.note)
        out("watching " + " ".join(s.upper() for s in args.subjects))
    elif cmd == "list":
        for w in store.list_watch():
            out(f"{w.subject:12} {'active' if w.active else 'disabled':8} kinds={','.join(w.kinds) if w.kinds is not None else 'all'}"
                + (f"  # {w.note}" if w.note else ""))
    else:
        {"remove": store.remove_watch, "disable": lambda s: store.set_watch_active(s, False),
         "enable": lambda s: store.set_watch_active(s, True)}[cmd](args.subjects)      # all or nothing
        out(f"{cmd}: " + " ".join(s.upper() for s in args.subjects))
    return 0


# ---- tokens ---------------------------------------------------------------------------------------------------
def _write_token_file(path: Path, token: str, created: list | None = None):
    """Create `path` exclusively with mode 600 (never overwrites, never follows a symlink) and write the token to it, fsynced.
    `created` gets an entry once THIS call made the file (so a cleanup never touches a file it did not make)."""
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
    if created is not None:
        created.append(path)
    with os.fdopen(fd, "w") as f:
        f.write(token + "\n")
        f.flush()
        os.fsync(f.fileno())


def _check_token_path(path: Path) -> Path:
    """Refuse a path with `..` or with a symlink in any existing ancestor (judged without following links)."""
    if ".." in path.parts:
        raise ValueError(f"{path} contains '..'; give the real path")
    path = Path(os.path.abspath(path))
    for anc in [path.parent, *path.parent.parents]:
        if os.path.islink(anc):
            raise ValueError(f"{anc} is a symlink; give the real directory")
    return path


def _make_parents(parent: Path):
    """Create the missing ancestors one by one, each 0700 whatever the umask (existing ones are left as they are)."""
    for d in reversed([a for a in [parent, *parent.parents] if not a.exists()]):
        d.mkdir(mode=0o700)
        os.chmod(d, 0o700)


USER_RE = re.compile(r"^[a-z][a-z0-9_-]{0,23}\Z")


def _tokens(args, instance, clock, out):
    cmd = args.tokens_cmd
    path = None
    if cmd == "create" and not (args.ttl or "").strip():
        out("usage error: tokens create needs --ttl (for example --ttl 30d, maximum 90d)")
        return 2
    if cmd == "audit" and args.user is not None:
        if not USER_RE.match(args.user):
            raise ValueError("bad user name: use [a-z][a-z0-9_-]{0,23}")
    if cmd == "rotate" and args.file is not None:
        if not args.file.strip():
            raise ValueError("--file needs a path")
        path = _check_token_path(Path(args.file).expanduser())
        if os.path.lexists(path):
            raise ValueError(f"{path} already exists; remove it first")
    if cmd == "create" and args.file:
        path = _check_token_path(Path(args.file).expanduser())
        if os.path.lexists(path):
            raise ValueError(f"{path} already exists; remove it first or rotate the token")
    auth = AuthStore(instance.auth_db, clock)
    try:
        if cmd == "create":
            known = None
            if "publish" in args.scopes.split(","):         # the registry decides which publisher names exist
                events = EventStore(instance.events_db, clock)
                try:
                    known = events.registered_sources()
                finally:
                    events.close()
            token_id, token = auth.create(args.name, args.scopes, ttl=args.ttl, source=args.source, known_sources=known)
            if path:
                try:
                    _make_parents(path.parent)
                    _write_token_file(path, token)
                except OSError:
                    auth.revoke(token_id)               # a token nobody holds must not stay active
                    raise ValueError(f"cannot write the token file {path}; the token was revoked") from None
                out(f"token {args.name} written to {path} (mode 600); it is not shown")
            else:
                out(token)
                out("this is the only time the token is shown; give it to its holder as a Bearer token")
        elif cmd == "list":
            now = clock.now()
            for t in auth.list():
                source = f" source={t.source}" if t.source else ""
                out(f"{t.name:20} {t.id} {t.status(now):8} scopes={','.join(t.scopes)}{source} "
                    f"expires={t.expires_at:%Y-%m-%d} calls={t.call_count}")
        elif cmd == "revoke":
            out(f"revoked {auth.revoke(args.name)}")
        elif cmd == "rotate":
            grace = parse_ttl(args.grace) if args.grace else timedelta(0)
            if path is None:
                _, token = auth.rotate(args.name, grace)
                out(token)
            else:
                created, delivered = [], []
                old_hash = auth._get(args.name)["secret_hash"]

                def deliver(token):
                    _make_parents(path.parent)
                    _write_token_file(path, token, created)
                    delivered.append(True)
                try:
                    auth.rotate(args.name, grace, deliver=deliver)
                except BaseException as e:
                    if created:     # only a file THIS call made is ever removed
                        if delivered and auth._get(args.name)["secret_hash"] != old_hash:
                            out(f"error: the outcome of the rotation is unknown (the failure came at or after the commit); "
                                f"the token file was kept at {path}")
                            if isinstance(e, Exception):
                                return 1
                            raise
                        path.unlink(missing_ok=True)
                    if isinstance(e, OSError):
                        raise ValueError(f"cannot write the token file {path}; nothing was rotated") from None
                    raise
                out(str(path))
        elif args.user is not None:
            now = clock.now()
            rows = [{"name": t.name, "id": t.id, "status": t.status(now), "scopes": list(t.scopes), "source": t.source,
                     "expires": t.expires_at.isoformat(), "calls": t.call_count,
                     "last_used": t.last_used_at.isoformat() if t.last_used_at else None}
                    for t in auth.list() if t.name == args.user or t.name.startswith(args.user + ".")]
            out(json.dumps(rows))
        else:
            for r in auth.audit(failed_only=args.failed, limit=args.limit or 50):
                out(f"{r.at:%Y-%m-%d %H:%M:%S} {r.event:8} {'ok ' if r.ok else 'DENY'} {r.name or '-':16} {r.detail}")
        return 0
    finally:
        auth.close()


# ---- parser ---------------------------------------------------------------------------------------------------
def build_parser():
    p = argparse.ArgumentParser(prog="eventhub", description="Local event hub: publish facts once, push them to whoever needs to know.")
    p.add_argument("--home", help="data directory (default: EVENTHUB_HOME, else $FINDAEMON_HOME/eventhub, else ~/.eventhub)")
    p.add_argument("--instance", help="data set name (default: EVENTHUB_INSTANCE or 'default')")
    p.add_argument("--port", type=int, help="API port (default: EVENTHUB_PORT, else 8704; 8804 for instance 'live')")
    fs = p.add_subparsers(dest="cmd")
    fs.add_parser("run", help="run the daemon in the foreground (the default)")
    fs.add_parser("start", help="start the daemon in the background")
    fs.add_parser("stop", help="stop the background daemon")
    fs.add_parser("status", help="daemon state")
    k = fs.add_parser("kinds", help="the kind registry (the user's; changed only here)")
    ks = k.add_subparsers(dest="kinds_cmd", required=True)
    ks.add_parser("list")
    ka = ks.add_parser("add", help="register a kind of event")
    ka.add_argument("name")
    ka.add_argument("--keys", required=True, help="comma list of allowed payload keys (ids, times, URLs only)")
    ka.add_argument("--sources", required=True, help="comma list of publisher names allowed to publish this kind")
    ka.add_argument("--watch-filtered", action="store_true", help="store only events whose subject is on the watch list")
    ka.add_argument("--note")
    kset = ks.add_parser("set", help="change a registered kind (a seed too); only the options given")
    kset.add_argument("name")
    kset.add_argument("--keys", help="comma list of allowed payload keys (replaces the list)")
    kset.add_argument("--sources", help="comma list of publisher names (replaces the list; existing tokens are not revoked)")
    kset.add_argument("--watch-filtered", dest="watch_filtered", action="store_true", default=None)
    kset.add_argument("--no-watch-filtered", dest="watch_filtered", action="store_false")
    kset.add_argument("--note")
    ks.add_parser("disable").add_argument("name")
    ks.add_parser("enable").add_argument("name")
    w = fs.add_parser("watch", help="the watch list (the user's; changed only here)")
    ws = w.add_subparsers(dest="watch_cmd", required=True)
    wa = ws.add_parser("add", help="watch subjects (tickers or labels); adding one again updates it")
    wa.add_argument("subjects", nargs="+", metavar="SUBJECT")
    wa.add_argument("--kinds", help="comma list of kinds (default: every watch-filtered kind)")
    wa.add_argument("--note")
    for verb in ("remove", "disable", "enable"):
        ws.add_parser(verb).add_argument("subjects", nargs="+", metavar="SUBJECT")
    ws.add_parser("list")
    sd = fs.add_parser("send", help="send one message event (for a crontab or a script); exit 0 stored/duplicate, 1 refused, 3 hub unreachable")
    sd.add_argument("topic", help="a slug like premarket_review")
    sd.add_argument("--text", help="user-written text, at most 512 characters (labelled origin: user)")
    sd.add_argument("--subject", help="a ticker or label the message is about")
    sd.add_argument("--ref", help="idempotency key (default: TOPIC@<UTC minute>)")
    sd.add_argument("--at", help="ISO 8601 time with a zone the message stands for (default: now)")
    sd.add_argument("--source", choices=SOURCES, default="cron", help="picks the default token file eventhub-<source>.token; the source itself is bound to the token")
    sd.add_argument("--token-file", help="token file (mode 600; default <home>/secrets/eventhub-<source>.token)")
    sd.add_argument("--retries", type=int, default=DEFAULT_RETRIES, help="retries when the hub is unreachable, 5 s apart (default 2)")
    m = fs.add_parser("mcp", help="MCP tool server on stdio for agents (read-only, needs the [mcp] extra)")
    m.add_argument("--token-file", default=None, help="file holding one read token (default: <home>/secrets/mcp.token)")
    t = fs.add_parser("tokens", help="API tokens (created only here, at the local CLI)")
    ts = t.add_subparsers(dest="tokens_cmd", required=True)
    tc = ts.add_parser("create", help="create a token (shown once)")
    tc.add_argument("name")
    tc.add_argument("--scopes", default="read", help="comma list of publish, read, ack (default read); publish stands alone and needs --source")
    tc.add_argument("--source", help="the publisher's name, bound to a publish token (for example newsfeeder, datafeeder, cron)")
    tc.add_argument("--ttl", help="required, for example 30d (maximum 90d)")
    tc.add_argument("--file", help="write the token to this new file (mode 600) instead of printing it")
    ts.add_parser("list")
    ts.add_parser("revoke").add_argument("name")
    tr = ts.add_parser("rotate", help="new secret for an existing token (same id, scopes and source)")
    tr.add_argument("name")
    tr.add_argument("--grace", help="keep the old secret valid for this long, for example 1h (maximum 1d)")
    tr.add_argument("--file", help="write the new secret to this new file (mode 600, never overwritten) and print only its path")
    ta = ts.add_parser("audit", help="the token audit log")
    ta.add_argument("--failed", action="store_true")
    ta.add_argument("--user", help="list this user's tokens (names NAME or NAME.<service>) instead of the log; use with --json")
    ta.add_argument("--json", action="store_true", help="with --user: a JSON list (never a secret or hash)")
    ta.add_argument("--limit", type=int, default=None, help="rows to show (default 50)")
    return p


def main(argv=None, out=lambda text="": print(text, flush=True), *, clock=None, sleep=time.sleep) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.cmd == "tokens" and args.tokens_cmd == "audit":
        if args.json != (args.user is not None):
            out("usage error: tokens audit: --user NAME and --json go together")
            return 2
        if args.user is not None and (args.failed or args.limit is not None):
            out("usage error: tokens audit --user NAME --json takes no --failed or --limit")
            return 2
    try:
        instance = config.get_instance(args.instance, args.home, args.port)
    except ConfigError as e:
        out(f"error: {e}")
        return 1
    return run(args, instance, out=out, clock=clock, sleep=sleep)
