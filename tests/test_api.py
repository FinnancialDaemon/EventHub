"""The REST API v1: publish, list, cursor, kinds, watch, health, scopes, rate limits, lockout, audit."""
import json
import sqlite3

import pytest

from conftest import fact

pytestmark = pytest.mark.unit


@pytest.fixture
def tokens(hub):
    return {
        "pub": hub.token("newsfeeder", ["publish"], source="newsfeeder"),
        "datafeeder": hub.token("datafeeder", ["publish"], source="datafeeder"),
        "cron": hub.token("cron", ["publish"], source="cron"),
        "read": hub.token("reader", ["read"]),
        "ack": hub.token("acker", ["ack"]),
        "both": hub.token("waker", ["read", "ack"]),
    }


# ---- health ----------------------------------------------------------------------------------------------------
def test_health_needs_no_token_and_lists_last_publish_per_source(hub, tokens):
    status, body = hub.request("GET", "/v1/health")
    assert status == 200 and body["status"] == "ready" and body["version"] and body["sources"] == {} and body["max_id"] == 0
    hub.request("POST", "/v1/events", tokens["pub"], fact(ref="a"))
    status, body = hub.request("GET", "/v1/health")
    assert body["sources"] == {"newsfeeder": "2026-01-05T14:30:00.000000+00:00"} and body["max_id"] == 1


# ---- publish ---------------------------------------------------------------------------------------------------
def test_publish_one_counts_and_dedupes(hub, tokens):
    status, body = hub.request("POST", "/v1/events", tokens["pub"], fact())
    assert status == 200 and (body["stored"], body["duplicates"], body["unwatched"]) == (1, 0, 0)
    status, body = hub.request("POST", "/v1/events", tokens["pub"], fact())
    assert status == 200 and (body["stored"], body["duplicates"], body["unwatched"]) == (0, 1, 0)
    assert hub.store.max_id() == 1


def test_publish_unwatched_is_counted_not_stored(hub, tokens):
    f = fact("bar", subject="NVDA", payload={"ts": "2026-01-05", "timeframe": "1d"})
    status, body = hub.request("POST", "/v1/events", tokens["datafeeder"], f)
    assert (body["stored"], body["unwatched"]) == (0, 1) and hub.store.max_id() == 0
    hub.store.add_watch(["NVDA"])
    status, body = hub.request("POST", "/v1/events", tokens["datafeeder"], f)
    assert (body["stored"], body["unwatched"]) == (1, 0)


def test_publish_batch_mixed_counts(hub, tokens):
    hub.store.add_watch(["NVDA"])
    bar = lambda ref, subject: fact("bar", ref, subject, {"ts": ref, "timeframe": "1d"})   # noqa: E731
    batch = {"events": [bar("1", "NVDA"), bar("1", "NVDA"), bar("2", "SOXX"), bar("3", "NVDA")]}
    status, body = hub.request("POST", "/v1/events", tokens["datafeeder"], batch)
    assert status == 200 and (body["stored"], body["duplicates"], body["unwatched"]) == (2, 1, 1)


def test_batch_limits_and_all_or_nothing(hub, tokens):
    many = {"events": [fact(ref=str(i)) for i in range(100)]}
    assert hub.request("POST", "/v1/events", tokens["pub"], many)[1]["stored"] == 100
    status, body = hub.request("POST", "/v1/events", tokens["pub"], {"events": [fact(ref=str(i)) for i in range(101)]})
    assert status == 422 and hub.store.max_id() == 100
    assert hub.request("POST", "/v1/events", tokens["pub"], {"events": []})[0] == 422
    bad = {"events": [fact(ref="ok1"), fact(ref="ok2", payload={"provider": "p", "title": "x"}), fact(ref="ok3")]}
    status, body = hub.request("POST", "/v1/events", tokens["pub"], bad)
    assert status == 422 and "event 2" in body["reason"] and hub.store.max_id() == 100        # nothing from the batch stored
    mixed = {"events": [fact(ref="ok1")], "kind": "source_stale"}
    assert hub.request("POST", "/v1/events", tokens["pub"], mixed)[0] == 422


def test_source_comes_from_the_token_never_from_the_body(hub, tokens):
    f = fact()
    f["source"] = "datafeeder"
    assert hub.request("POST", "/v1/events", tokens["pub"], f)[0] == 422                       # unknown field
    hub.request("POST", "/v1/events", tokens["pub"], fact())
    assert hub.store.list_events()[0].source == "newsfeeder"


def test_a_source_can_publish_only_kinds_naming_it(hub, tokens):
    status, body = hub.request("POST", "/v1/events", tokens["pub"], fact("bar", payload={"ts": "x"}, subject="NVDA"))
    assert status == 403 and body["code"] == "forbidden"
    msg = fact("message", payload={"topic": "t"})
    assert hub.request("POST", "/v1/events", tokens["pub"], msg)[0] == 403                    # a feeder can never publish a message
    assert hub.request("POST", "/v1/events", tokens["cron"], msg)[0] == 200


def test_messages_carry_user_text_labelled_and_refuse_unlabelled(hub, tokens):
    ok = fact("message", payload={"topic": "pm", "text": "hello", "origin": "user"})
    assert hub.request("POST", "/v1/events", tokens["cron"], ok)[0] == 200
    assert hub.request("POST", "/v1/events", tokens["cron"], fact("message", "r2", payload={"topic": "pm", "text": "x"}))[0] == 422
    assert hub.store.list_events()[0].payload["origin"] == "user"


@pytest.mark.parametrize("body", [b"not json", b"[]", b'"x"', b"null", b""])
def test_publish_refuses_bad_bodies(hub, tokens, body):
    status, out = hub.request("POST", "/v1/events", tokens["pub"], body)
    assert status in (400, 422) and out["code"] and hub.store.max_id() == 0


def test_body_size_limit(hub, tokens):
    status, out = hub.request("POST", "/v1/events", tokens["pub"], b"x" * (2 * 1024 * 1024))
    assert status == 413


# ---- scopes ----------------------------------------------------------------------------------------------------
def test_scopes_are_separate(hub, tokens):
    pub_f = fact()
    expect = {
        ("POST", "/v1/events"): {"pub": 200, "cron": 200, "datafeeder": 200, "read": 403, "ack": 403, "both": 403},
        ("GET", "/v1/events"): {"pub": 403, "read": 200, "ack": 403, "both": 200},
        ("GET", "/v1/events/stream?after=0"): {"pub": 403, "ack": 403},
        ("GET", "/v1/cursor"): {"pub": 403, "read": 200, "ack": 403, "both": 200},
        ("POST", "/v1/cursor"): {"pub": 403, "read": 403, "ack": 200, "both": 200},
        ("GET", "/v1/kinds"): {"pub": 403, "read": 200, "ack": 403},
        ("GET", "/v1/watch"): {"pub": 403, "read": 200, "ack": 403},
    }
    for (method, path), per_token in expect.items():
        for name, want in per_token.items():
            body = pub_f if path == "/v1/events" and method == "POST" else ({"last_id": 0} if method == "POST" else None)
            if path == "/v1/events" and method == "POST":
                body = dict(pub_f, ref=f"{name}-x")
                if name == "datafeeder":
                    body = fact("bar", f"{name}-x", "NVDA", {"ts": "t"})
                    hub.store.add_watch(["NVDA"])
                if name == "cron":
                    body = fact("message", "c", payload={"topic": "t"})
            status, _ = hub.request(method, path, tokens[name], body)
            assert status == want, (method, path, name, status)


def test_unauthenticated_and_bad_tokens_are_401(hub, tokens):
    assert hub.request("GET", "/v1/events")[0] == 401
    assert hub.request("GET", "/v1/events", "garbage")[0] == 401
    assert hub.request("GET", "/v1/events", tokens["read"][:-1] + ("1" if tokens["read"][-1] == "0" else "0"))[0] == 401
    hub.auth.revoke("reader")
    status, body = hub.request("GET", "/v1/events", tokens["read"])
    assert status == 401 and body["code"] == "unauthenticated"


def test_expired_token_is_401(hub, tokens):
    hub.clock.advance(days=31)
    assert hub.request("GET", "/v1/events", tokens["read"])[0] == 401


# ---- list events -----------------------------------------------------------------------------------------------
@pytest.fixture
def seeded(hub, tokens):
    hub.store.add_watch(["NVDA", "SOXX"])
    for i in range(3):
        hub.request("POST", "/v1/events", tokens["pub"], fact(ref=f"s{i}"))
        hub.clock.advance(minutes=10)
    hub.request("POST", "/v1/events", tokens["datafeeder"], fact("bar", "b1", "NVDA", {"ts": "t1"}))
    hub.request("POST", "/v1/events", tokens["datafeeder"], fact("bar", "b2", "SOXX", {"ts": "t2"}))
    hub.request("POST", "/v1/events", tokens["cron"], fact("message", "m1", payload={"topic": "t"}))
    return hub


def ids(body):
    return [e["id"] for e in body["events"]]


def test_list_events_shape_order_and_cursor(seeded, tokens):
    status, body = seeded.request("GET", "/v1/events", tokens["read"])
    assert status == 200 and ids(body) == [1, 2, 3, 4, 5, 6] and body["next_after"] == 6
    e = body["events"][3]
    assert set(e) == {"id", "source", "kind", "subject", "ref", "event_time", "ingest_time", "payload"}
    assert e["source"] == "datafeeder" and e["subject"] == "NVDA" and e["payload"] == {"ts": "t1"}
    status, body = seeded.request("GET", "/v1/events?after=2&limit=2", tokens["read"])
    assert ids(body) == [3, 4] and body["next_after"] == 4 and body["has_more"] is True
    status, body = seeded.request("GET", "/v1/events?after=6", tokens["read"])
    assert ids(body) == [] and body["next_after"] == 6 and body["has_more"] is False


def test_list_events_filters(seeded, tokens):
    get = lambda q: ids(seeded.request("GET", "/v1/events?" + q, tokens["read"])[1])             # noqa: E731
    assert get("kind=bar") == [4, 5]
    assert get("subject=NVDA") == [4]
    assert get("source=cron") == [6]
    assert get("kind=bar&subject=SOXX") == [5]
    assert get("kind=bar&after=4") == [5]
    # since/until are on ingest_time
    assert get("since=2026-01-05T14:50:00Z&until=2026-01-05T15:00:00Z") == [3, 4, 5, 6]
    assert get("until=2026-01-05T14:30:00Z") == [1]
    assert get("since=2026-01-05T14:50:01Z") == [4, 5, 6] and get("until=2026-01-05T14:40:00Z") == [1, 2]
    assert get("since=2026-01-05T14:50:01%2B00:00") == [4, 5, 6]                                  # a +00:00 zone, url-encoded


@pytest.mark.parametrize("query", ["after=-1", "after=x", "limit=0", "limit=5000", "limit=x", "since=yesterday", "since=2026-01-05T10:00:00",
                                   "subject=a%20b", "kind=BAD", "source=;", "nope=1", "after=999"])
def test_list_events_refuses_bad_queries(seeded, tokens, query):
    status, body = seeded.request("GET", "/v1/events?" + query, tokens["read"])
    assert status == 422 and body["code"] == "unprocessable"


# ---- kinds / watch (read-only) ---------------------------------------------------------------------------------
def test_kinds_and_watch_routes_are_read_only(hub, tokens):
    hub.store.add_watch(["NVDA"], note="semis")
    status, body = hub.request("GET", "/v1/kinds", tokens["read"])
    assert status == 200 and {k["name"] for k in body["kinds"]} >= {"news_item", "message"}
    k = [k for k in body["kinds"] if k["name"] == "bar"][0]
    assert k["keys"] == ["ts", "timeframe"] and k["sources"] == ["datafeeder"] and k["watch_filtered"] is True and k["active"] is True
    status, body = hub.request("GET", "/v1/watch", tokens["read"])
    assert body["watch"] == [{"subject": "NVDA", "kinds": None, "note": "semis", "active": True, "added_at": body["watch"][0]["added_at"]}]
    before = (hub.store.list_kinds(), hub.store.list_watch(), len(hub.store.history()))
    for path in ("/v1/kinds", "/v1/watch", "/v1/health", "/v1/tokens", "/v1/settings", "/v1/kinds/bar", "/v1/watch/NVDA"):
        for method in ("POST", "PUT", "PATCH", "DELETE"):
            for name in ("read", "ack", "both", "pub"):
                status, _ = hub.request(method, path, tokens[name], {"name": "x", "subject": "ZZZ"})
                assert status in (404, 405), (method, path, status)
    assert before == (hub.store.list_kinds(), hub.store.list_watch(), len(hub.store.history()))


# ---- cursor ----------------------------------------------------------------------------------------------------
def test_cursor_moves_forward_only_and_never_past_the_end(seeded, tokens):
    assert seeded.request("GET", "/v1/cursor", tokens["both"])[1]["last_id"] == 0
    assert seeded.request("POST", "/v1/cursor", tokens["both"], {"last_id": 4})[1]["last_id"] == 4
    got = seeded.request("GET", "/v1/cursor", tokens["both"])[1]
    assert got["consumer"] == "waker" and got["last_id"] == 4 and got["max_id"] == 6
    assert seeded.request("POST", "/v1/cursor", tokens["both"], {"last_id": 4})[0] == 200          # a retry
    assert seeded.request("POST", "/v1/cursor", tokens["both"], {"last_id": 3})[0] == 422          # backwards
    assert seeded.request("POST", "/v1/cursor", tokens["both"], {"last_id": 7})[0] == 422          # past the end
    assert seeded.request("POST", "/v1/cursor", tokens["both"], {"last_id": 6})[0] == 200
    assert seeded.store.get_cursor("waker") == 6
    for bad in ({"last_id": "5"}, {"last_id": True}, {"last_id": -1}, {}, {"last_id": 1, "x": 1}, [1]):
        assert seeded.request("POST", "/v1/cursor", tokens["both"], bad)[0] in (400, 422)


def test_each_token_has_its_own_cursor(seeded, tokens):
    seeded.request("POST", "/v1/cursor", tokens["both"], {"last_id": 5})
    other = seeded.token("other", ["read", "ack"])
    assert seeded.request("GET", "/v1/cursor", other)[1]["last_id"] == 0
    assert seeded.store.get_cursor("waker") == 5


# ---- rate limits -----------------------------------------------------------------------------------------------
def test_rate_limit_per_token_and_publish_tokens_get_more(make_hub):
    hub = make_hub(rate_per_minute=3, publish_rate_per_minute=5)
    read, other = hub.token("r1", ["read"]), hub.token("r2", ["read"])
    pub = hub.token("p", ["publish"], source="cron")
    assert [hub.request("GET", "/v1/kinds", read)[0] for _ in range(4)] == [200, 200, 200, 429]
    status, body = hub.request("GET", "/v1/kinds", read)
    assert body["code"] == "rate_limited"
    assert hub.request("GET", "/v1/kinds", other)[0] == 200                                       # per token
    codes = [hub.request("POST", "/v1/events", pub, fact("message", f"r{i}", payload={"topic": "t"}))[0] for i in range(6)]
    assert codes == [200] * 5 + [429]
    hub.clock.advance(seconds=61)
    assert hub.request("GET", "/v1/kinds", read)[0] == 200


def test_default_limits_are_120_and_600():
    from eventhub import api
    assert (api.RATE_PER_MINUTE, api.PUBLISH_RATE_PER_MINUTE, api.FAILURES_PER_MINUTE) == (120, 600, 10)


def test_rate_limited_calls_are_audited(make_hub):
    hub = make_hub(rate_per_minute=1)
    read = hub.token("r1", ["read"])
    hub.request("GET", "/v1/kinds", read)
    hub.request("GET", "/v1/kinds", read)
    assert "GET /v1/kinds -> 429" in hub.audit_text()


# ---- lockout: 10 failed attempts per address per minute --------------------------------------------------------
def test_ten_failures_per_address_lock_that_address_for_the_minute(hub, tokens):
    for _ in range(10):
        assert hub.request("GET", "/v1/kinds", "eh_" + "0" * 16 + "_" + "0" * 64, client="10.0.0.9")[0] == 401
    status, body = hub.request("GET", "/v1/kinds", tokens["read"], client="10.0.0.9")                # even a good token
    assert status == 429 and body["code"] == "too_many_failures"
    assert hub.request("GET", "/v1/kinds", tokens["read"], client="10.0.0.8")[0] == 200            # another address is fine
    hub.clock.advance(seconds=30)
    assert hub.request("GET", "/v1/kinds", tokens["read"], client="10.0.0.9")[0] == 429
    hub.clock.advance(seconds=31)
    assert hub.request("GET", "/v1/kinds", tokens["read"], client="10.0.0.9")[0] == 200


def test_nine_failures_do_not_lock(hub, tokens):
    for _ in range(9):
        hub.request("GET", "/v1/kinds", "bad", client="10.0.0.9")
    assert hub.request("GET", "/v1/kinds", tokens["read"], client="10.0.0.9")[0] == 200


def test_missing_token_counts_as_a_failure_but_403_does_not(hub, tokens):
    for _ in range(20):
        assert hub.request("GET", "/v1/events", tokens["pub"], client="10.0.0.7")[0] == 403         # wrong scope: not a failure
    assert hub.request("GET", "/v1/kinds", tokens["read"], client="10.0.0.7")[0] == 200
    for _ in range(10):
        hub.request("GET", "/v1/kinds", client="10.0.0.6")
    assert hub.request("GET", "/v1/kinds", client="10.0.0.6")[0] == 429


def test_lockout_applies_to_publish_and_stream_routes_too(hub, tokens):
    for _ in range(10):
        hub.request("GET", "/v1/kinds", "bad", client="10.0.0.5")
    assert hub.request("POST", "/v1/events", tokens["pub"], fact(), client="10.0.0.5")[0] == 429
    assert hub.request("GET", "/v1/events/stream", tokens["read"], client="10.0.0.5")[0] == 429
    assert hub.store.max_id() == 0


def test_lockout_is_audited(hub):
    for _ in range(10):
        hub.request("GET", "/v1/kinds", "bad", client="10.0.0.9")
    assert "lockout" in [r.event for r in hub.auth.audit()]


# ---- audit -----------------------------------------------------------------------------------------------------
def test_every_call_is_audited_with_template_and_status_and_no_body(hub, tokens):
    hub.request("POST", "/v1/events", tokens["pub"], fact(payload={"provider": "SENTINEL-VALUE", "last_ok": "x"}))
    hub.request("GET", "/v1/events?subject=SENTINEL-QUERY&after=99", tokens["read"])
    hub.request("GET", "/v1/events", tokens["pub"])
    hub.request("POST", "/v1/cursor", tokens["both"], {"last_id": 999})
    text = hub.audit_text()
    assert "POST /v1/events -> 200" in text and "GET /v1/events -> 422" in text and "GET /v1/events -> 403" in text
    assert "POST /v1/cursor -> 422" in text
    assert "SENTINEL" not in text
    assert "newsfeeder" in text                                                                    # the token's name, not a secret


def test_audit_and_responses_never_contain_a_secret(hub, tokens):
    secrets_ = [t.split("_", 2)[2] for t in tokens.values()]
    seen = []
    wrong = "eh_" + tokens["read"].split("_")[1] + "_" + "ab" * 32                                  # right id, wrong secret
    for tok in (wrong, "eh_" + "1" * 16 + "_" + secrets_[0], secrets_[1], "Bearer " + tokens["read"], tokens["read"] + "x", None):
        seen.append(hub.request("GET", "/v1/kinds", tok)[1])
    seen.append(hub.request("GET", "/v1/events", tokens["pub"])[1])
    seen.append(hub.request("POST", "/v1/events", tokens["pub"], fact(payload={"provider": tokens["read"]}))[1])
    blob = json.dumps(seen) + hub.audit_text()
    db = sqlite3.connect(hub.inst.auth_db)
    blob += json.dumps(db.execute("SELECT * FROM audit").fetchall())
    db.close()
    for token in tokens.values():
        assert token not in blob and token.split("_", 2)[2] not in blob


def test_internal_errors_show_nothing(hub, tokens, monkeypatch):
    def boom(*a, **k):
        raise RuntimeError("SELECT secret FROM /private/path")
    monkeypatch.setattr(hub.store, "list_events", boom)
    status, body = hub.request("GET", "/v1/events", tokens["read"])
    assert status == 500 and "private" not in json.dumps(body) and "SELECT" not in json.dumps(body)
    assert "GET /v1/events -> 500" in hub.audit_text()


def test_unknown_routes_and_methods(hub, tokens):
    assert hub.request("GET", "/v1/nope", tokens["read"])[0] == 404
    assert hub.request("GET", "/v2/events", tokens["read"])[0] == 404
    assert hub.request("DELETE", "/v1/events", tokens["read"])[0] == 405


# ---- real server -----------------------------------------------------------------------------------------------
def test_make_server_refuses_to_bind_beyond_loopback(hub):
    from eventhub.api import make_server
    from eventhub.errors import ConfigError
    with pytest.raises(ConfigError, match="loopback"):
        make_server(hub.ctx, "0.0.0.0", 0)


def test_real_http_round_trip(hub, tokens):
    hub.serve()
    assert hub.http("GET", "/v1/health")[0] == 200
    status, body = hub.http("POST", "/v1/events", tokens["pub"], fact())
    assert status == 200 and body["stored"] == 1
    status, body = hub.http("GET", "/v1/events", tokens["read"])
    assert status == 200 and ids(body) == [1]
    assert hub.http("GET", "/v1/events")[0] == 401
    assert hub.http("GET", "/v1/events", tokens["pub"])[0] == 403


# ---- subject-less kinds over REST -------------------------------------------------------------------------------
def test_subjectless_kind_over_rest_publish_dedupe_and_filters(hub, tokens):
    hub.store.add_kind("filing_ingested", ["filing_id"], ["registrar"])
    reg = hub.token("registrar", ["publish"], source="registrar")
    ev = {"kind": "filing_ingested", "ref": "a1", "event_time": "2026-01-05T14:00:00Z", "payload": {"filing_id": "a1"}}   # no subject
    assert hub.request("POST", "/v1/events", reg, ev)[1]["stored"] == 1
    assert hub.request("POST", "/v1/events", reg, dict(ev, subject=None))[1]["duplicates"] == 1
    assert hub.request("POST", "/v1/events", reg, {"events": [ev, dict(ev, ref="a2")]})[1]["duplicates"] == 1
    hub.request("POST", "/v1/events", tokens["pub"], fact())
    rows = hub.request("GET", "/v1/events?kind=filing_ingested", tokens["read"])[1]["events"]
    assert [(r["ref"], r["subject"], r["source"]) for r in rows] == [("a1", "", "registrar"), ("a2", "", "registrar")]
    rows = hub.request("GET", "/v1/events?source=registrar", tokens["read"])[1]["events"]
    assert len(rows) == 2 and len(hub.request("GET", "/v1/events?source=newsfeeder", tokens["read"])[1]["events"]) == 1


# ---- quality -----------------------------------------------------------------------------------------------------
def test_every_pull_rest_json_response_carries_quality_na(hub, tokens):
    """Events are not provider market data: every JSON body, success or error, says `"quality": "n/a"`."""
    hub.request("POST", "/v1/events", tokens["pub"], fact())
    calls = [("GET", "/v1/health", None), ("GET", "/v1/events", "read"), ("GET", "/v1/cursor", "read"),
             ("POST", "/v1/cursor", "ack"), ("GET", "/v1/kinds", "read"), ("GET", "/v1/watch", "read"),
             ("POST", "/v1/events", "pub"),
             ("GET", "/v1/events", None), ("GET", "/v1/events", "ack"), ("GET", "/v1/nope", None),
             ("DELETE", "/v1/events", "read"), ("GET", "/v1/events?bogus=1", "read"), ("POST", "/v1/events", "cron")]
    for method, path, who in calls:
        status, body = hub.request(method, path, tokens[who] if who else None, {} if method == "POST" else None)
        assert body["quality"] == "n/a" and "as_of" in body, (method, path, status, body)
    assert {s for s in [hub.request(m, p, tokens[w] if w else None, {} if m == "POST" else None)[0] for m, p, w in calls]} >= {200, 401, 403, 404, 405, 422}


def test_quality_on_valid_post_200_and_rate_limit_429(make_hub):
    hub = make_hub(rate_per_minute=1, publish_rate_per_minute=1)
    pub = hub.token("p", ["publish"], source="cron")
    status, body = hub.request("POST", "/v1/events", pub, fact("message", "q1", payload={"topic": "t"}))
    assert status == 200 and body["quality"] == "n/a" and "as_of" in body
    status, body = hub.request("POST", "/v1/events", pub, fact("message", "q2", payload={"topic": "t"}))
    assert status == 429 and body["quality"] == "n/a" and "as_of" in body


def _raw(port, data):
    import socket
    s = socket.create_connection(("127.0.0.1", port), timeout=5)
    s.sendall(data)
    out = b""
    while True:
        chunk = s.recv(65536)
        if not chunk:
            break
        out += chunk
    s.close()
    head, _, body = out.partition(b"\r\n\r\n")
    return int(head.split()[1]), head, body


def test_real_socket_400_and_stdlib_errors_are_json_with_quality_and_as_of(hub):
    port = hub.serve()
    for raw, want in ((b"POST /v1/events HTTP/1.1\r\nHost: x\r\nContent-Length: -5\r\nConnection: close\r\n\r\n", 400),
                      (b"OPTIONS /v1/events HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n", 501),
                      (b"GARBAGE x y\r\n\r\n", 400),
                      (b"GET /v1/health HTTP/9.9\r\nHost: x\r\nConnection: close\r\n\r\n", 505),
                      (b"GET /" + b"a" * 70000 + b" HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n", 414)):
        status, head, body = _raw(port, raw)
        assert status == want, (raw[:30], head)
        assert b"application/json" in head, head
        parsed = json.loads(body)
        assert parsed["quality"] == "n/a" and "as_of" in parsed and "code" in parsed, parsed
    status, head, body = _raw(port, b"HEAD /v1/health HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
    assert status == 501 and body == b""


def test_quality_on_real_server_error_bodies_and_stream_frames_unchanged(hub, tokens):
    import http.client
    hub.serve()
    c = http.client.HTTPConnection("127.0.0.1", hub.port)
    c.putrequest("POST", "/v1/events")
    c.putheader("Content-Length", str(50 * 1024 * 1024))                                # declared too large; nothing is sent
    c.endheaders()
    r = c.getresponse()
    assert r.status == 413 and json.loads(r.read())["quality"] == "n/a"
    c.close()
    hub.request("POST", "/v1/events", tokens["pub"], fact())
    c = http.client.HTTPConnection("127.0.0.1", hub.port)
    c.request("GET", "/v1/events/stream?after=0", headers={"Authorization": f"Bearer {tokens['read']}"})
    r = c.getresponse()
    frame = r.fp.readline().decode()
    while not frame.startswith("data:"):
        frame = r.fp.readline().decode()
    assert "quality" not in json.loads(frame[5:])                                      # SSE frames are not changed
    c.close()
