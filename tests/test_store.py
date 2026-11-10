"""The store: schema, kind registry and seeds, publish rules (keys, caps, source binding, watch filter, dedupe), watch list, cursors."""
import os
import sqlite3
from datetime import timedelta

import pytest

from eventhub.clock import FakeClock
from eventhub.errors import ConfigError, EventHubError, PublishError
from eventhub.store import EventStore, SEED_KINDS

pytestmark = pytest.mark.unit
T = "2026-01-05T14:00:00Z"


@pytest.fixture
def clock():
    return FakeClock()


@pytest.fixture
def store(tmp_path, clock):
    s = EventStore(tmp_path / "i" / "events.db", clock)
    yield s
    s.close()


def fact(**over):
    f = {"kind": "news_item", "subject": "NVDA", "ref": "n1", "event_time": T,
         "payload": {"item_id": "n1", "source": "reuters_rss", "url": "https://x.test/a", "time_estimated": False}}
    f.update(over)
    return f


def pub(store, source="newsfeeder", **over):
    return store.publish(source, fact(**over))


def status_of(store, source="newsfeeder", **over):
    with pytest.raises(PublishError) as e:
        pub(store, source, **over)
    return e.value.status


# ---- file and schema -------------------------------------------------------------------------------------------
def test_database_is_private_wal_with_busy_timeout(tmp_path, clock):
    p = tmp_path / "x" / "events.db"
    s = EventStore(p, clock)
    s.add_watch(["NVDA"])
    assert (p.stat().st_mode & 0o777) == 0o600
    assert s._db.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
    assert s._db.execute("PRAGMA busy_timeout").fetchone()[0] >= 15000
    for suffix in ("-wal", "-shm"):
        side = p.with_name(p.name + suffix)
        if side.exists():
            assert (side.stat().st_mode & 0o777) == 0o600
    s.close()


def test_unknown_schema_version_is_refused(tmp_path, clock):
    p = tmp_path / "e.db"
    db = sqlite3.connect(p)
    db.execute("PRAGMA user_version = 99")
    db.close()
    with pytest.raises(ConfigError):
        EventStore(p, clock)


def test_reopen_keeps_data_and_does_not_reseed(tmp_path, clock):
    p = tmp_path / "e.db"
    s = EventStore(p, clock)
    s.set_kind_active("bar", False)
    s.close()
    s = EventStore(p, clock)
    assert not s.get_kind("bar").active
    s.close()


def test_events_table_is_append_only_for_updates(store):
    store.add_watch(["NVDA"])
    assert pub(store).status == "stored"
    with pytest.raises(sqlite3.DatabaseError):
        store._db.execute("UPDATE events SET kind='x'")


# ---- kind registry ---------------------------------------------------------------------------------------------
def test_six_seed_kinds_labelled_as_examples(store):
    kinds = {k.name: k for k in store.list_kinds()}
    assert set(kinds) == {"news_item", "filing", "bar", "split", "source_stale", "message"} == {k[0] for k in SEED_KINDS}
    assert all("example, not a recommendation" in k.note for k in kinds.values())
    assert kinds["news_item"].keys == ("item_id", "source", "url", "time_estimated") and kinds["news_item"].sources == ("newsfeeder",)
    assert kinds["source_stale"].sources == ("newsfeeder", "datafeeder") and not kinds["source_stale"].watch_filtered
    assert kinds["message"].sources == ("cron", "manual") and kinds["message"].keys == ("topic", "text", "origin")
    assert kinds["bar"].watch_filtered and kinds["split"].watch_filtered and not kinds["message"].watch_filtered
    assert all(k.active for k in kinds.values())


def test_add_kind_and_registered_sources(store):
    store.add_kind("thesis_filed", ["thesis_id", "horizon"], ["registrar"], note="mine")
    k = store.get_kind("thesis_filed")
    assert k.keys == ("thesis_id", "horizon") and k.sources == ("registrar",) and not k.watch_filtered and k.note == "mine"
    assert "registrar" in store.registered_sources() and "cron" in store.registered_sources()


@pytest.mark.parametrize("name,keys,sources", [
    ("Bad Name", ["a"], ["x"]), ("news_item", ["a"], ["x"]),            # shape; already exists (never overwritten)
    ("k1", ["Bad Key"], ["x"]), ("k1", ["a", "a"], ["x"]), ("k1", [f"k{i}" for i in range(17)], ["x"]),
    ("k1", ["text"], ["x"]),                                            # free text is reserved for the message kind
    ("k1", ["a"], []), ("k1", ["a"], ["Bad Source"]),
])
def test_add_kind_refuses_bad_input(store, name, keys, sources):
    with pytest.raises(EventHubError):
        store.add_kind(name, keys, sources)


def test_kinds_are_disabled_never_deleted(store):
    pub(store)
    store.set_kind_active("news_item", False)
    assert not store.get_kind("news_item").active
    assert status_of(store, ref="n2") == 422                           # a disabled kind takes no new events
    store.set_kind_active("news_item", True)
    store.add_watch(["NVDA"])
    assert pub(store, ref="n2").status == "stored"
    assert not hasattr(store, "delete_kind")
    with pytest.raises(EventHubError):
        store.set_kind_active("nope", False)


def test_kind_changes_are_audited(store):
    store.add_kind("k1", ["a"], ["x"])
    store.set_kind_active("k1", False)
    store.set_kind_active("k1", True)
    actions = [h.action for h in store.history() if h.subject == "k1"]
    assert actions == ["kind_add", "kind_disable", "kind_enable"]


# ---- publish ---------------------------------------------------------------------------------------------------
def test_publish_stores_with_ingest_time_from_the_clock(store, clock):
    store.add_watch(["NVDA"])
    r = pub(store)
    assert r.status == "stored" and r.id == 1
    (e,) = store.list_events()
    assert (e.source, e.kind, e.subject, e.ref) == ("newsfeeder", "news_item", "NVDA", "n1")
    assert e.event_time.startswith("2026-01-05T14:00:00") and e.ingest_time.startswith("2026-01-05T14:30:00")
    assert e.payload["url"] == "https://x.test/a" and e.payload["time_estimated"] is False


def test_event_time_is_normalised_to_utc_and_must_have_a_zone(store):
    store.add_watch(["NVDA"])
    pub(store, event_time="2026-01-05T09:00:00-05:00")
    assert store.list_events()[0].event_time.startswith("2026-01-05T14:00:00")
    for bad in ("2026-01-05T09:00:00", "yesterday", "", None, 5):
        assert status_of(store, ref="z", event_time=bad) == 422


def test_dedupe_same_source_kind_ref_subject(store):
    store.add_watch(["NVDA", "AMD"])
    assert pub(store).status == "stored"
    again = pub(store, payload={"item_id": "changed"})
    assert again.status == "duplicate" and again.id is None
    assert len(store.list_events()) == 1 and store.list_events()[0].payload["item_id"] == "n1"
    assert pub(store, subject="AMD").status == "stored"                  # other subject
    assert pub(store, ref="n2").status == "stored"                       # other ref
    store.add_kind("news2", ["item_id"], ["newsfeeder"])
    assert pub(store, kind="news2", subject="NVDA", payload={}).status == "stored"       # other kind
    store.add_kind("k3", ["a"], ["other", "newsfeeder"])
    assert store.publish("other", fact(kind="k3", payload={})).status == "stored"
    assert store.publish("newsfeeder", fact(kind="k3", payload={})).status == "stored"   # other source
    assert len(store.list_events()) == 6


def test_dedupe_works_for_the_empty_subject(store):
    f = {"kind": "source_stale", "ref": "p1", "event_time": T, "payload": {"provider": "x"}}
    assert store.publish("datafeeder", f).status == "stored"
    assert store.publish("datafeeder", f).status == "duplicate"
    assert store.list_events()[0].subject == ""


def test_source_must_be_named_by_the_kind(store):
    store.add_watch(["NVDA"])
    assert status_of(store, source="datafeeder") == 403
    assert status_of(store, source="cron") == 403
    assert status_of(store, source="stranger") == 403
    f = {"kind": "message", "ref": "m", "event_time": T, "payload": {"topic": "t"}}
    with pytest.raises(PublishError) as e:                                # a feeder can never publish a message
        store.publish("newsfeeder", f)
    assert e.value.status == 403
    assert store.publish("cron", f).status == "stored"


def test_unknown_kind_is_422_and_never_invented(store):
    assert status_of(store, kind="invented") == 422
    assert [k.name for k in store.list_kinds()].count("invented") == 0


def test_payload_keys_come_from_the_registry(store):
    store.add_watch(["NVDA"])
    assert status_of(store, payload={"item_id": "a", "title": "Breaking"}) == 422
    assert status_of(store, payload={"headline": "x"}) == 422
    assert pub(store, payload={}).status == "stored"                      # keys are optional


@pytest.mark.parametrize("value", ["x" * 513, 1.5, None, ["a"], {"a": 1}, "line\nbreak", "nul\x00"])
def test_payload_values_are_short_scalars(store, value):
    store.add_watch(["NVDA"])
    assert status_of(store, payload={"item_id": value}) == 422


def test_payload_value_limits_allow_512_ints_and_bools(store):
    store.add_watch(["NVDA"])
    assert pub(store, payload={"item_id": "x" * 512, "time_estimated": True}).status == "stored"
    store.add_kind("ints", ["n"], ["newsfeeder"])
    assert pub(store, kind="ints", payload={"n": 7}).status == "stored"
    assert store.list_events()[-1].payload == {"n": 7}


def test_payload_must_be_an_object_with_at_most_16_keys(store):
    assert status_of(store, payload=["a"]) == 422
    assert status_of(store, payload=None) == 422
    keys = [f"k{i}" for i in range(16)]
    store.add_kind("wide", keys, ["newsfeeder"])
    assert pub(store, kind="wide", payload={k: "v" for k in keys}).status == "stored"
    store.add_kind("wide2", keys[:2], ["newsfeeder"])
    assert status_of(store, kind="wide2", payload={f"k{i}": "v" for i in range(17)}) == 422


def test_fact_fields_are_validated(store):
    store.add_watch(["NVDA"])
    for over in ({"ref": ""}, {"ref": "r" * 513}, {"ref": 5}, {"subject": "bad subject"}, {"subject": "s" * 65},
                 {"subject": 5}):
        assert status_of(store, **over) == 422, over
    f = fact()
    f["extra"] = "x"                                                     # unknown top-level fields are refused
    with pytest.raises(PublishError) as e:
        store.publish("newsfeeder", f)
    assert e.value.status == 422
    with pytest.raises(PublishError):
        store.publish("newsfeeder", "not a dict")


def test_free_text_exists_only_in_a_user_message(store):
    ok = {"kind": "message", "ref": "m1", "event_time": T, "payload": {"topic": "premarket_review", "text": "check stops", "origin": "user"}}
    assert store.publish("cron", ok).status == "stored"
    assert store.list_events()[0].payload["origin"] == "user"
    for payload in ({"topic": "t", "text": "x"},                          # text without origin
                    {"topic": "t", "text": "x", "origin": "feeder"},
                    {"topic": "t", "text": "x" * 513, "origin": "user"},
                    {"text": "no topic", "origin": "user"},
                    {"topic": "Bad Topic"}, {"topic": "9x"}, {"topic": "a" * 41}):
        with pytest.raises(PublishError) as e:
            store.publish("cron", {**ok, "ref": "m2", "payload": payload})
        assert e.value.status == 422, payload
    multi = {**ok, "ref": "m3", "payload": {"topic": "t", "text": "two\nlines", "origin": "user"}}
    assert store.publish("manual", multi).status == "stored"              # the user's own text may have newlines


def test_text_key_cannot_be_registered_for_another_kind_even_in_the_db(store):
    """Defence in depth: a registry row edited behind the CLI's back still cannot carry free text outside `message`."""
    store._db.execute("UPDATE kinds SET keys='text' WHERE name='filing'")
    store.add_watch(["NVDA"])
    assert status_of(store, kind="filing", payload={"text": "outside text"}) == 422


# ---- watch filter ----------------------------------------------------------------------------------------------
def test_watch_filtered_kinds_are_stored_only_for_watched_subjects(store):
    assert pub(store).status == "unwatched" and pub(store).id is None
    assert store.list_events() == []
    store.add_watch(["NVDA"])
    assert pub(store).status == "stored"
    assert pub(store, subject="AMD", ref="a").status == "unwatched"
    assert pub(store, subject="", ref="b").status == "unwatched"
    store.set_watch_active("NVDA", False)
    assert pub(store, ref="n9").status == "unwatched"


def test_watch_kinds_restrict_which_kinds(store):
    store.add_watch(["NVDA"], kinds=["bar"])
    assert pub(store).status == "unwatched"                               # news_item not allowed for NVDA
    bar = {"kind": "bar", "subject": "NVDA", "ref": "2026-01-05", "event_time": T, "payload": {"ts": "2026-01-05", "timeframe": "1d"}}
    assert store.publish("datafeeder", bar).status == "stored"


def test_other_kinds_are_always_stored(store):
    f = {"kind": "source_stale", "subject": "ZZZZ", "ref": "p", "event_time": T, "payload": {"provider": "x", "last_ok": T}}
    assert store.publish("newsfeeder", f).status == "stored"              # no watch entry needed


def test_validation_runs_before_the_watch_filter(store):
    assert status_of(store, source="datafeeder") == 403                    # not "unwatched"
    assert status_of(store, payload={"bogus": "x"}) == 422


# ---- watch list ------------------------------------------------------------------------------------------------
def test_watch_add_list_disable_enable_remove_with_history(store):
    store.add_watch(["nvda", "SOXX"], note="semis")
    w = {x.subject: x for x in store.list_watch()}
    assert set(w) == {"NVDA", "SOXX"} and w["NVDA"].kinds is None and w["NVDA"].note == "semis" and w["NVDA"].active
    store.set_watch_active("NVDA", False)
    assert not store.get_watch("NVDA").active
    store.set_watch_active("NVDA", True)
    store.remove_watch("SOXX")
    assert [x.subject for x in store.list_watch()] == ["NVDA"]
    hist = [(h.action, h.subject) for h in store.history() if h.action.startswith("watch_")]
    assert hist == [("watch_add", "NVDA"), ("watch_add", "SOXX"), ("watch_disable", "NVDA"), ("watch_enable", "NVDA"),
                    ("watch_remove", "SOXX")]
    removed = [h for h in store.history() if h.action == "watch_remove"][0]
    assert "semis" in removed.before and removed.after == ""


def test_watch_validation(store):
    for bad in ("bad subject", "", "x" * 65):
        with pytest.raises(EventHubError):
            store.add_watch([bad])
    with pytest.raises(EventHubError):
        store.add_watch(["NVDA"], kinds=["nope"])
    with pytest.raises(EventHubError):
        store.add_watch(["NVDA"], note="n" * 513)
    with pytest.raises(EventHubError):
        store.add_watch([])
    for fn in (store.remove_watch, lambda s: store.set_watch_active(s, True)):
        with pytest.raises(EventHubError):
            fn("NOPE")
    assert store.list_watch() == []                                        # a refused add changes nothing, not even half


def test_watch_add_existing_updates_and_reactivates(store):
    store.add_watch(["NVDA"], kinds=["bar"])
    store.set_watch_active("NVDA", False)
    store.add_watch(["NVDA"], kinds=["news_item", "bar"], note="again")
    w = store.get_watch("NVDA")
    assert w.active and w.kinds == ("news_item", "bar") and w.note == "again"


# ---- cursors ---------------------------------------------------------------------------------------------------
def fill(store, n):
    store.add_watch(["NVDA"])
    for i in range(n):
        pub(store, ref=f"r{i}")


def test_cursor_starts_at_zero_and_moves_forward_only(store):
    fill(store, 5)
    assert store.get_cursor("waker") == 0
    store.set_cursor("waker", 3)
    assert store.get_cursor("waker") == 3
    store.set_cursor("waker", 3)                                           # same position is fine (retry)
    store.set_cursor("waker", 5)
    with pytest.raises(EventHubError, match="backwards"):
        store.set_cursor("waker", 4)
    assert store.get_cursor("waker") == 5


def test_cursor_never_goes_past_the_end(store):
    fill(store, 3)
    with pytest.raises(EventHubError, match="past the end"):
        store.set_cursor("waker", 4)
    assert store.get_cursor("waker") == 0
    with pytest.raises(EventHubError, match="past the end"):
        EventStore.set_cursor(store, "other", 99)


def test_cursor_on_an_empty_store_and_bad_values(store):
    store.set_cursor("waker", 0)
    for bad in (-1, "3", 1.5, True, None):
        with pytest.raises(EventHubError):
            store.set_cursor("waker", bad)
    with pytest.raises(EventHubError):
        store.set_cursor("Bad Name", 0)


def test_cursors_are_per_consumer_and_stamped(store, clock):
    fill(store, 4)
    store.set_cursor("a", 2)
    clock.advance(minutes=5)
    store.set_cursor("b", 4)
    assert (store.get_cursor("a"), store.get_cursor("b")) == (2, 4)
    assert store.cursor_info("b").updated_at.startswith("2026-01-05T14:35:00")


def test_list_events_after_a_cursor_and_filters(store, clock):
    fill(store, 5)
    assert [e.id for e in store.list_events(after=2)] == [3, 4, 5]
    assert [e.id for e in store.list_events(after=2, limit=2)] == [3, 4]
    assert store.list_events(after=5) == []
    assert store.max_id() == 5
    clock.advance(hours=1)
    store.add_kind("k", [], ["newsfeeder"])
    store.publish("newsfeeder", {"kind": "k", "ref": "x", "event_time": T, "payload": {}})
    assert [e.kind for e in store.list_events(kind="k")] == ["k"]
    assert len(store.list_events(since=clock.now() - timedelta(minutes=1))) == 1        # since filters ingest_time
    assert len(store.list_events(until=clock.now() - timedelta(minutes=1))) == 5
    assert len(store.list_events(subject="NVDA", source="newsfeeder")) == 5


def test_two_connections_share_one_database(tmp_path, clock):
    p = tmp_path / "e.db"
    a, b = EventStore(p, clock), EventStore(p, clock)
    a.add_watch(["NVDA"])
    assert b.get_watch("NVDA") is not None
    a.publish("newsfeeder", fact())
    assert b.publish("newsfeeder", fact()).status == "duplicate"
    a.close(); b.close()


# ---- step 2 follow-ups: kinds set, all-or-nothing watch changes -------------------------------------------------
def test_set_kind_changes_keys_sources_flag_note_and_audits(store):
    store.set_kind("news_item", keys=["item_id", "url"], sources=["newsfeeder", "other"], watch_filtered=False, note="mine")
    k = store.get_kind("news_item")
    assert k.keys == ("item_id", "url") and k.sources == ("newsfeeder", "other") and not k.watch_filtered and k.note == "mine"
    last = store.history()[-1]
    assert last.action == "kind_set" and last.subject == "news_item"
    assert '"keys": "item_id,source,url,time_estimated"' in last.before and '"keys": "item_id,url"' in last.after


def test_set_kind_changes_only_what_is_given(store):
    before = store.get_kind("bar")
    store.set_kind("bar", note="x")
    after = store.get_kind("bar")
    assert (after.keys, after.sources, after.watch_filtered, after.active) == (before.keys, before.sources, before.watch_filtered, True)


@pytest.mark.parametrize("kwargs", [
    {"keys": ["Bad"]}, {"keys": ["a", "a"]}, {"keys": ["k%d" % i for i in range(17)]}, {"sources": []}, {"sources": ["BAD"]},
    {"sources": ["x", "x"]}, {"keys": ["text"]}, {"note": "x" * 513}, {}])
def test_set_kind_refuses_bad_input_and_changes_nothing(store, kwargs):
    n = len(store.history())
    with pytest.raises(EventHubError):
        store.set_kind("bar", **kwargs)
    assert len(store.history()) == n and store.get_kind("bar").keys == ("ts", "timeframe")


def test_set_kind_unknown_kind_refused_and_text_key_stays_message_only(store):
    with pytest.raises(EventHubError, match="no such kind"):
        store.set_kind("nope", note="x")
    store.set_kind("message", keys=["topic", "text", "origin"])               # allowed for message
    with pytest.raises(EventHubError):
        store.set_kind("bar", keys=["text"])


def test_set_kind_takes_effect_on_publish(store):
    store.set_kind("bar", sources=["someone"])
    with pytest.raises(PublishError) as e:
        store.publish("datafeeder", {"kind": "bar", "subject": "", "ref": "1", "event_time": "2026-01-05T00:00:00Z",
                                     "payload": {"ts": "x"}})
    assert e.value.status == 403


def test_watch_changes_with_several_subjects_are_all_or_nothing(store):
    store.add_watch(["NVDA", "SOXX"])
    n = len(store.history())
    for fn in (store.remove_watch, lambda s: store.set_watch_active(s, False), lambda s: store.set_watch_active(s, True)):
        with pytest.raises(EventHubError, match="NOPE"):
            fn(["NVDA", "NOPE", "SOXX"])
    assert [w.subject for w in store.list_watch()] == ["NVDA", "SOXX"] and all(w.active for w in store.list_watch())
    assert len(store.history()) == n
    store.set_watch_active(["NVDA", "SOXX"], False)
    assert not any(w.active for w in store.list_watch())
    store.remove_watch(["nvda", "SOXX", "nvda"])                              # repeated name is harmless
    assert store.list_watch() == []


# ---- subject-less kinds (e.g. Registrar's filing_ingested, thesis_filed): subject is optional on every kind ----------
def _registrar_kind(store, watch_filtered=False):
    store.add_kind("filing_ingested", ["filing_id", "form"], ["registrar"], watch_filtered)


def _nosubj(**over):
    f = {"kind": "filing_ingested", "ref": "acc-1", "event_time": T, "payload": {"filing_id": "acc-1", "form": "10-K"}}
    f.update(over)
    return f


def test_subjectless_kind_publishes_with_subject_absent_null_or_empty_and_is_the_same_event(store):
    _registrar_kind(store)
    assert store.publish("registrar", _nosubj()).status == "stored"                      # key absent
    assert store.publish("registrar", _nosubj(subject=None)).status == "duplicate"       # null == absent
    assert store.publish("registrar", _nosubj(subject="")).status == "duplicate"         # "" == absent
    assert store.publish("registrar", _nosubj(ref="acc-2")).status == "stored"           # other ref is a new event
    [a, b] = store.list_events()
    assert (a.subject, a.ref, a.source, a.kind) == ("", "acc-1", "registrar", "filing_ingested") and b.ref == "acc-2"


def test_subjectless_ref_idempotency_in_a_batch_and_alongside_a_subject(store):
    _registrar_kind(store)
    res = store.publish_many("registrar", [_nosubj(), _nosubj(), _nosubj(subject="NVDA"), _nosubj(subject="NVDA")])
    assert [r.status for r in res] == ["stored", "duplicate", "stored", "duplicate"]   # "" and NVDA are different keys
    assert [e.subject for e in store.list_events()] == ["", "NVDA"]


def test_subjectless_kind_needs_no_watch_entry_when_not_watch_filtered(store):
    _registrar_kind(store, watch_filtered=False)
    assert store.list_watch() == []
    assert store.publish("registrar", _nosubj()).status == "stored"
    store.add_watch(["NVDA"], kinds=["bar"])                                              # an unrelated watch changes nothing
    assert store.publish("registrar", _nosubj(ref="acc-2")).status == "stored"


def test_watch_filtered_kind_never_passes_without_a_subject(store):
    _registrar_kind(store, watch_filtered=True)
    store.add_watch(["NVDA"])
    assert store.publish("registrar", _nosubj()).status == "unwatched"                    # nothing to match: declare such kinds unfiltered
    assert store.publish("registrar", _nosubj(subject="NVDA")).status == "stored"


def test_subjectless_kind_may_publish_an_empty_payload(store):
    store.add_kind("row_voided", ["row_id"], ["registrar"])
    assert store.publish("registrar", {"kind": "row_voided", "ref": "r9", "event_time": T, "payload": {}}).status == "stored"


def test_list_filters_by_kind_and_source_with_subjectless_events(store):
    _registrar_kind(store)
    store.add_kind("job_failed", ["job"], ["registrar", "cron"])
    store.publish("registrar", _nosubj())
    store.publish("registrar", {"kind": "job_failed", "ref": "j1", "event_time": T, "payload": {"job": "x"}})
    store.publish("cron", {"kind": "job_failed", "ref": "j1", "event_time": T, "payload": {"job": "x"}})
    store.add_watch(["NVDA"])
    store.publish("newsfeeder", fact())
    assert [e.kind for e in store.list_events(kind="job_failed")] == ["job_failed", "job_failed"]
    assert [(e.source, e.kind) for e in store.list_events(source="registrar")] == [("registrar", "filing_ingested"), ("registrar", "job_failed")]
    assert [e.source for e in store.list_events(kind="job_failed", source="cron")] == ["cron"]
    assert len(store.list_events(kind="filing_ingested", source="cron")) == 0
    assert [e.kind for e in store.list_events(subject="NVDA")] == ["news_item"]
