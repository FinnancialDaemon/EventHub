"""`events.db`: the append-only `events` table, the kind registry, the watch list and the consumers' cursors.

Mechanism only. The registry and the watch list are the user's (politics): they are rows in this database, changed only through
the CLI; the seed kinds below are labelled "example, not a recommendation" and are written once, into a fresh database.
`publish` is the single write path for events: it checks the fact against the registry (source binding, payload keys, value
caps), applies the watch list to watch-filtered kinds, and dedupes on (source, kind, ref, subject). Nothing here judges a fact.
"""
import json
import os
import re
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from eventhub.auth import NAME_RE, SOURCE_RE
from eventhub.errors import ConfigError, EventHubError, PublishError

SCHEMA_VERSION = 1
MAX_STR = 512                       # every payload string, note and ref
MAX_KEYS = 16                       # payload keys per event and keys per kind
MAX_SUBJECT = 64
KIND_RE = re.compile(r"^[a-z][a-z0-9_]{0,39}\Z")
KEY_RE = re.compile(r"^[a-z][a-z0-9_]{0,39}\Z")
SUBJECT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._=^/:-]{0,63}\Z")
TOPIC_RE = re.compile(r"^[a-z][a-z0-9_.-]{0,39}\Z")
CONTROL_RE = re.compile(r"[\x00-\x08\x0b-\x1f\x7f]")      # control characters; tab and newline allowed only in a user's text
STRICT_CONTROL_RE = re.compile(r"[\x00-\x1f\x7f]")
MESSAGE_KIND = "message"            # the hub's own kind: the only place free text (written by the user) may appear
TEXT_KEY = "text"
EXAMPLE = "example, not a recommendation"
LIST_LIMIT = 1000

# name, keys, sources, watch_filtered. Seeds only: the user may disable them; nothing in the code depends on them being enabled
# (except that free text is reserved for the kind named MESSAGE_KIND).
SEED_KINDS = (
    ("news_item", "item_id,source,url,time_estimated", "newsfeeder", 1),
    ("filing", "accession,form,url", "newsfeeder", 1),
    ("bar", "ts,timeframe", "datafeeder", 1),
    ("split", "effective,ratio_from,ratio_to", "datafeeder", 1),
    ("source_stale", "provider,last_ok", "newsfeeder,datafeeder", 0),
    ("message", "topic,text,origin", "cron,manual", 0),
)

SCHEMA = f"""
CREATE TABLE kinds (name TEXT PRIMARY KEY, keys TEXT NOT NULL, sources TEXT NOT NULL, watch_filtered INTEGER NOT NULL,
                    active INTEGER NOT NULL, added_at TEXT NOT NULL, note TEXT NOT NULL DEFAULT '');
CREATE TABLE watch (subject TEXT PRIMARY KEY, kinds TEXT, note TEXT, active INTEGER NOT NULL, added_at TEXT NOT NULL);
CREATE TABLE events (id INTEGER PRIMARY KEY AUTOINCREMENT, source TEXT NOT NULL, kind TEXT NOT NULL, subject TEXT NOT NULL,
                     ref TEXT NOT NULL, event_time TEXT NOT NULL, ingest_time TEXT NOT NULL, payload TEXT NOT NULL,
                     UNIQUE (source, kind, ref, subject));
CREATE INDEX events_ingest ON events(ingest_time);
CREATE TRIGGER events_no_update BEFORE UPDATE ON events BEGIN SELECT RAISE(ABORT, 'events is append-only'); END;
CREATE TABLE cursors (consumer TEXT PRIMARY KEY, last_id INTEGER NOT NULL, updated_at TEXT NOT NULL);
CREATE TABLE watch_history (id INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT NOT NULL, action TEXT NOT NULL, subject TEXT NOT NULL,
                            before TEXT NOT NULL, after TEXT NOT NULL);
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
PRAGMA user_version = {SCHEMA_VERSION};
"""


@dataclass(frozen=True)
class Kind:
    name: str
    keys: tuple
    sources: tuple
    watch_filtered: bool
    active: bool
    added_at: str
    note: str


@dataclass(frozen=True)
class Watch:
    subject: str
    kinds: tuple | None             # None = every watch-filtered kind
    note: str | None
    active: bool
    added_at: str


@dataclass(frozen=True)
class Event:
    id: int
    source: str
    kind: str
    subject: str
    ref: str
    event_time: str
    ingest_time: str
    payload: dict


@dataclass(frozen=True)
class HistoryRow:
    id: int
    at: str
    action: str
    subject: str
    before: str
    after: str


@dataclass(frozen=True)
class CursorInfo:
    consumer: str
    last_id: int
    updated_at: str


@dataclass(frozen=True)
class PublishResult:
    status: str                     # "stored", "duplicate" or "unwatched"
    id: int | None = None           # the new event's id when stored


def _ts(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat(timespec="microseconds")


def _split(text):
    return tuple(v for v in (text or "").split(",") if v)


def _check_text(value, what, limit=MAX_STR):
    """A user-supplied note: a string, capped, no control characters."""
    if not isinstance(value, str) or len(value) > limit or STRICT_CONTROL_RE.search(value):
        raise EventHubError(f"{what} must be text of at most {limit} characters, without control characters")
    return value


class EventStore:
    def __init__(self, path, clock, shared=False):
        """`shared=True`: the connection may be used from several threads (the API serialises calls with its own lock)."""
        self.clock = clock
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        # Private from the first byte (SQLite gives the -wal and -shm files the database's mode); WAL and a busy timeout let the
        # CLI and the daemon share the file.
        os.close(os.open(self.path, os.O_WRONLY | os.O_CREAT, 0o600))
        os.chmod(self.path, 0o600)
        self._db = sqlite3.connect(self.path, timeout=15.0, isolation_level=None,
                                   check_same_thread=not shared)     # transactions are explicit (_tx)
        self._db.row_factory = sqlite3.Row
        try:
            self._db.execute("PRAGMA busy_timeout = 15000")
            self._db.execute("PRAGMA journal_mode = WAL")
            self._db.execute("PRAGMA synchronous = NORMAL")
            with self._tx():
                version = self._db.execute("PRAGMA user_version").fetchone()[0]
                if version == 0:
                    self._create()
                elif version != SCHEMA_VERSION:
                    raise ConfigError(f"unknown events database schema version {version}; refusing to use it")
        except BaseException:
            self._db.close()
            raise

    def close(self):
        self._db.close()

    @contextmanager
    def _tx(self):
        """One write transaction that takes the write lock up front, so check-then-write cannot race another process."""
        self._db.execute("BEGIN IMMEDIATE")
        try:
            yield
        except BaseException:
            self._db.execute("ROLLBACK")
            raise
        self._db.execute("COMMIT")

    def _now(self) -> datetime:
        return self.clock.now().astimezone(timezone.utc)

    def _create(self):
        for statement in SCHEMA.split(";\n"):                  # executescript would commit the open transaction
            if statement.strip():
                self._db.execute(statement)
        now = _ts(self._now())
        self._db.execute("INSERT INTO meta VALUES ('schema_version', ?)", (str(SCHEMA_VERSION),))
        self._db.execute("INSERT INTO meta VALUES ('seeded_at', ?)", (now,))
        for name, keys, sources, watch_filtered in SEED_KINDS:
            self._db.execute("INSERT INTO kinds VALUES (?,?,?,?,1,?,?)", (name, keys, sources, watch_filtered, now, EXAMPLE))
            self._history("kind_seed", name, "", self._kind_text(name))

    def _history(self, action, subject, before, after):
        self._db.execute("INSERT INTO watch_history (at, action, subject, before, after) VALUES (?,?,?,?,?)",
                         (_ts(self._now()), action, subject, before, after))

    def history(self, limit=None):
        sql = "SELECT * FROM watch_history ORDER BY id" + (" LIMIT ?" if limit else "")
        return [HistoryRow(r["id"], r["at"], r["action"], r["subject"], r["before"], r["after"])
                for r in self._db.execute(sql, (limit,) if limit else ())]

    # ---- kind registry -----------------------------------------------------------------------
    @staticmethod
    def _kind(row) -> Kind:
        return Kind(row["name"], _split(row["keys"]), _split(row["sources"]), bool(row["watch_filtered"]), bool(row["active"]),
                    row["added_at"], row["note"])

    def _kind_text(self, name):
        row = self._db.execute("SELECT * FROM kinds WHERE name=?", (name,)).fetchone()
        return json.dumps({k: row[k] for k in ("keys", "sources", "watch_filtered", "active")}, sort_keys=True) if row else ""

    def list_kinds(self):
        return [self._kind(r) for r in self._db.execute("SELECT * FROM kinds ORDER BY rowid")]

    def get_kind(self, name):
        row = self._db.execute("SELECT * FROM kinds WHERE name=?", (name,)).fetchone()
        return self._kind(row) if row else None

    def registered_sources(self) -> set:
        """Every publisher name that some registered kind (active or not) names in its `sources`."""
        return {s for k in self.list_kinds() for s in k.sources}

    @staticmethod
    def _check_kind_fields(name, keys, sources):
        if keys is not None:
            keys = list(keys)
            if len(keys) > MAX_KEYS or len(set(keys)) != len(keys) or not all(isinstance(k, str) and KEY_RE.match(k) for k in keys):
                raise EventHubError(f"keys must be distinct lowercase names (letters, digits, '_'), at most {MAX_KEYS}")
            if TEXT_KEY in keys and name != MESSAGE_KIND:
                raise EventHubError(f"the key {TEXT_KEY!r} (free text) is reserved for the {MESSAGE_KIND!r} kind: payloads carry ids, times and URLs only")
        if sources is not None:
            sources = list(sources)
            if not sources or len(set(sources)) != len(sources) or not all(isinstance(s, str) and SOURCE_RE.match(s) for s in sources):
                raise EventHubError("a kind needs at least one distinct publisher name in --sources (lowercase letters, digits, '-', '_', '.')")
        return keys, sources

    def add_kind(self, name, keys, sources, watch_filtered=False, note=""):
        if not isinstance(name, str) or not KIND_RE.match(name):
            raise EventHubError("bad kind name: use a lowercase letter, then lowercase letters, digits or '_' (max 40)")
        keys, sources = self._check_kind_fields(name, keys, sources)
        note = _check_text(note or "", "note")
        with self._tx():
            if self._db.execute("SELECT 1 FROM kinds WHERE name=?", (name,)).fetchone():
                raise EventHubError(f"kind {name!r} already exists (kinds are never overwritten or deleted; disable it instead)")
            self._db.execute("INSERT INTO kinds VALUES (?,?,?,?,1,?,?)",
                             (name, ",".join(keys), ",".join(sources), 1 if watch_filtered else 0, _ts(self._now()), note))
            self._history("kind_add", name, "", self._kind_text(name))

    def set_kind(self, name, keys=None, sources=None, watch_filtered=None, note=None):
        """Change a registered kind (a seed too); only the fields given. Same validation as `add_kind`; audited as `kind_set`.
        Tokens are not touched: a token's source was checked at creation only."""
        if keys is None and sources is None and watch_filtered is None and note is None:
            raise EventHubError("nothing to change: give --keys, --sources, --watch-filtered/--no-watch-filtered or --note")
        keys, sources = self._check_kind_fields(name, keys, sources)
        if note is not None:
            _check_text(note, "note")
        with self._tx():
            before = self._kind_text(name)
            if not before:
                raise EventHubError(f"no such kind {name!r}")
            if keys is not None:
                self._db.execute("UPDATE kinds SET keys=? WHERE name=?", (",".join(keys), name))
            if sources is not None:
                self._db.execute("UPDATE kinds SET sources=? WHERE name=?", (",".join(sources), name))
            if watch_filtered is not None:
                self._db.execute("UPDATE kinds SET watch_filtered=? WHERE name=?", (1 if watch_filtered else 0, name))
            if note is not None:
                self._db.execute("UPDATE kinds SET note=? WHERE name=?", (note, name))
            self._history("kind_set", name, before, self._kind_text(name))

    def set_kind_active(self, name, active: bool):
        with self._tx():
            before = self._kind_text(name)
            if not before:
                raise EventHubError(f"no such kind {name!r}")
            self._db.execute("UPDATE kinds SET active=? WHERE name=?", (1 if active else 0, name))
            self._history("kind_enable" if active else "kind_disable", name, before, self._kind_text(name))

    # ---- publish -----------------------------------------------------------------------------
    def publish(self, source, fact) -> PublishResult:
        """Validate and store one fact from `source` (the publisher's name, taken from its token, never from the fact)."""
        kind, subject, ref, event_time, payload = self._validate_fact(source, fact)
        with self._tx():
            if kind.watch_filtered and not self._watched(subject, kind.name):
                return PublishResult("unwatched")
            cur = self._db.execute(
                "INSERT OR IGNORE INTO events (source, kind, subject, ref, event_time, ingest_time, payload) VALUES (?,?,?,?,?,?,?)",
                (source, kind.name, subject, ref, _ts(event_time), _ts(self._now()), json.dumps(payload, sort_keys=True)))
            if cur.rowcount == 0:
                return PublishResult("duplicate")
            return PublishResult("stored", cur.lastrowid)

    def publish_many(self, source, facts, numbered=True) -> list:
        """Validate every fact first (one invalid fact refuses the whole batch, nothing stored; the error names its position),
        then store them in one transaction. Returns one PublishResult per fact."""
        checked = []
        for i, fact in enumerate(facts, 1):
            try:
                checked.append(self._validate_fact(source, fact))
            except PublishError as e:
                raise PublishError(e.status, f"event {i}: {e}" if numbered else str(e)) from None
        results = []
        with self._tx():
            for kind, subject, ref, event_time, payload in checked:
                if kind.watch_filtered and not self._watched(subject, kind.name):
                    results.append(PublishResult("unwatched"))
                    continue
                cur = self._db.execute(
                    "INSERT OR IGNORE INTO events (source, kind, subject, ref, event_time, ingest_time, payload) VALUES (?,?,?,?,?,?,?)",
                    (source, kind.name, subject, ref, _ts(event_time), _ts(self._now()), json.dumps(payload, sort_keys=True)))
                results.append(PublishResult("duplicate") if cur.rowcount == 0 else PublishResult("stored", cur.lastrowid))
        return results

    def last_publish_by_source(self) -> dict:
        """{source: ingest_time of its newest stored event}."""
        return {r[0]: r[1] for r in self._db.execute("SELECT source, MAX(ingest_time) FROM events GROUP BY source ORDER BY source")}

    def _validate_fact(self, source, fact):
        if not isinstance(fact, dict):
            raise PublishError(422, "a fact must be an object")
        extra = set(fact) - {"kind", "subject", "ref", "event_time", "payload"}
        if extra:
            raise PublishError(422, "unknown fact field (allowed: kind, subject, ref, event_time, payload)")
        kind = self.get_kind(fact.get("kind")) if isinstance(fact.get("kind"), str) else None
        if kind is None or not kind.active:
            raise PublishError(422, "unknown or disabled kind: the hub never invents a kind")
        if source not in kind.sources:
            raise PublishError(403, "this source may not publish this kind")
        subject = fact.get("subject", "")
        if subject is None:
            subject = ""
        if not isinstance(subject, str) or (subject and not SUBJECT_RE.match(subject)):
            raise PublishError(422, f"bad subject: a short label or ticker (letters, digits, . _ = ^ / : -), at most {MAX_SUBJECT} characters")
        ref = fact.get("ref")
        if not isinstance(ref, str) or not ref or len(ref) > MAX_STR or STRICT_CONTROL_RE.search(ref):
            raise PublishError(422, f"ref must be a non-empty string of at most {MAX_STR} characters")
        raw_time = fact.get("event_time")
        try:
            event_time = datetime.fromisoformat(raw_time.replace("Z", "+00:00")) if isinstance(raw_time, str) else None
        except ValueError:
            event_time = None
        if event_time is None or event_time.tzinfo is None:
            raise PublishError(422, "event_time must be an ISO 8601 time with a zone (for example 2026-01-05T14:00:00Z)")
        return kind, subject, ref, event_time, self._validate_payload(kind, fact.get("payload"))

    @staticmethod
    def _validate_payload(kind, payload):
        if not isinstance(payload, dict):
            raise PublishError(422, "payload must be an object")
        if len(payload) > MAX_KEYS:
            raise PublishError(422, f"at most {MAX_KEYS} payload keys")
        if set(payload) - set(kind.keys):
            raise PublishError(422, "payload key not registered for this kind")
        is_message = kind.name == MESSAGE_KIND
        for key, value in payload.items():
            if key == TEXT_KEY and not is_message:
                raise PublishError(422, "free text is allowed only in a message")
            if isinstance(value, bool) or (isinstance(value, int) and not isinstance(value, bool)):
                continue
            if not isinstance(value, str) or len(value) > MAX_STR:
                raise PublishError(422, f"payload values are strings of at most {MAX_STR} characters, integers or booleans")
            if (CONTROL_RE if (is_message and key == TEXT_KEY) else STRICT_CONTROL_RE).search(value):
                raise PublishError(422, "control characters are not allowed in a payload value")
        if is_message:
            topic = payload.get("topic")
            if not isinstance(topic, str) or not TOPIC_RE.match(topic):
                raise PublishError(422, "a message needs a topic: a slug like premarket_review")
            if "origin" in payload and payload["origin"] != "user":
                raise PublishError(422, "message origin must be 'user'")
            if TEXT_KEY in payload and payload.get("origin") != "user":
                raise PublishError(422, "a message's text must be labelled origin 'user'")
        return payload

    def _watched(self, subject, kind_name) -> bool:
        row = self._db.execute("SELECT kinds FROM watch WHERE subject=? AND active=1", (subject,)).fetchone() if subject else None
        return row is not None and (row["kinds"] is None or kind_name in _split(row["kinds"]))

    # ---- reading events ----------------------------------------------------------------------
    def max_id(self) -> int:
        return self._db.execute("SELECT COALESCE(MAX(id), 0) FROM events").fetchone()[0]

    def list_events(self, after=0, limit=100, subject=None, kind=None, source=None, since=None, until=None):
        """Events with id > `after`, oldest first. `since` and `until` filter on ingest_time (a datetime), never on event_time."""
        sql, args = "SELECT * FROM events WHERE id > ?", [after]
        for column, value in (("subject", subject), ("kind", kind), ("source", source)):
            if value is not None:
                sql += f" AND {column} = ?"
                args.append(value)
        if since is not None:
            sql += " AND ingest_time >= ?"
            args.append(_ts(since))
        if until is not None:
            sql += " AND ingest_time <= ?"
            args.append(_ts(until))
        sql += " ORDER BY id LIMIT ?"
        args.append(max(1, min(int(limit), LIST_LIMIT)))
        return [Event(r["id"], r["source"], r["kind"], r["subject"], r["ref"], r["event_time"], r["ingest_time"],
                      json.loads(r["payload"])) for r in self._db.execute(sql, args)]

    # ---- watch list --------------------------------------------------------------------------
    @staticmethod
    def _watch(row) -> Watch:
        return Watch(row["subject"], None if row["kinds"] is None else _split(row["kinds"]), row["note"], bool(row["active"]),
                     row["added_at"])

    def _watch_text(self, subject):
        row = self._db.execute("SELECT * FROM watch WHERE subject=?", (subject,)).fetchone()
        return json.dumps({k: row[k] for k in ("kinds", "note", "active")}, sort_keys=True) if row else ""

    def list_watch(self):
        return [self._watch(r) for r in self._db.execute("SELECT * FROM watch ORDER BY subject")]

    def get_watch(self, subject):
        row = self._db.execute("SELECT * FROM watch WHERE subject=?", (subject.upper(),)).fetchone()
        return self._watch(row) if row else None

    def add_watch(self, subjects, kinds=None, note=None):
        """Watch these subjects (upper-cased). Adding one that exists updates it and turns it on. All or nothing."""
        subjects = [s.upper() if isinstance(s, str) else s for s in subjects]
        if not subjects:
            raise EventHubError("name at least one subject")
        for s in subjects:
            if not isinstance(s, str) or not SUBJECT_RE.match(s):
                raise EventHubError(f"bad subject: letters, digits, . _ = ^ / : - (max {MAX_SUBJECT} characters)")
        if note is not None:
            _check_text(note, "note")
        with self._tx():
            if kinds is not None:
                kinds = list(kinds)
                unknown = [k for k in kinds if self.get_kind(k) is None]
                if not kinds or unknown:
                    raise EventHubError("--kinds must name registered kinds (see `eventhub kinds list`)")
            for s in dict.fromkeys(subjects):
                before = self._watch_text(s)
                self._db.execute("INSERT INTO watch VALUES (?,?,?,1,?) ON CONFLICT(subject) DO UPDATE SET "
                                 "kinds=excluded.kinds, note=excluded.note, active=1",
                                 (s, ",".join(kinds) if kinds is not None else None, note, _ts(self._now())))
                self._history("watch_add", s, before, self._watch_text(s))

    @staticmethod
    def _subjects(subjects):
        if isinstance(subjects, str):
            subjects = [subjects]
        return list(dict.fromkeys(s.upper() if isinstance(s, str) else s for s in subjects))

    def _change_watch(self, subjects, action, apply):
        """Apply one change to every named subject in one transaction: an unknown subject refuses everything."""
        subjects = self._subjects(subjects)
        with self._tx():
            befores = {s: self._watch_text(s) for s in subjects}
            missing = [s for s, b in befores.items() if not b]
            if missing:
                raise EventHubError(f"{', '.join(map(str, missing))} not on the watch list; nothing was changed")
            for s in subjects:
                apply(s)
                self._history(action, s, befores[s], self._watch_text(s))

    def set_watch_active(self, subjects, active: bool):
        self._change_watch(subjects, "watch_enable" if active else "watch_disable",
                           lambda s: self._db.execute("UPDATE watch SET active=? WHERE subject=?", (1 if active else 0, s)))

    def remove_watch(self, subjects):
        self._change_watch(subjects, "watch_remove", lambda s: self._db.execute("DELETE FROM watch WHERE subject=?", (s,)))

    # ---- cursors -----------------------------------------------------------------------------
    def cursor_info(self, consumer):
        row = self._db.execute("SELECT * FROM cursors WHERE consumer=?", (consumer,)).fetchone()
        return CursorInfo(row["consumer"], row["last_id"], row["updated_at"]) if row else None

    def get_cursor(self, consumer) -> int:
        info = self.cursor_info(consumer)
        return info.last_id if info else 0

    def set_cursor(self, consumer, last_id):
        """Move a consumer's cursor forward to `last_id`: never backwards, never past the newest stored event."""
        if not isinstance(consumer, str) or not NAME_RE.match(consumer):
            raise EventHubError("bad consumer name")
        if isinstance(last_id, bool) or not isinstance(last_id, int) or last_id < 0:
            raise EventHubError("last_id must be a non-negative integer")
        with self._tx():
            if last_id > self.max_id():
                raise EventHubError("cursor cannot move past the end: no such event yet")
            if last_id < self.get_cursor(consumer):
                raise EventHubError("cursor cannot move backwards")
            self._db.execute("INSERT INTO cursors VALUES (?,?,?) ON CONFLICT(consumer) DO UPDATE SET "
                             "last_id=excluded.last_id, updated_at=excluded.updated_at", (consumer, last_id, _ts(self._now())))
