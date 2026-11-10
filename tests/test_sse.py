"""The SSE stream: server-side filters, cursor catch-up, reconnect with Last-Event-ID, heartbeat, limits."""
import http.client
import json
import time

import pytest

from conftest import fact

pytestmark = pytest.mark.unit


class Stream:
    def __init__(self, hub, token, query="", headers=None):
        self.conn = http.client.HTTPConnection("127.0.0.1", hub.port, timeout=5)
        h = {"Authorization": f"Bearer {token}", **(headers or {})}
        self.conn.request("GET", "/v1/events/stream" + query, headers=h)
        self.resp = self.conn.getresponse()
        self.status = self.resp.status

    def blocks(self, n, comments=False):
        """Read until n event blocks (id + data) arrived; returns [(id, data_dict)]; with comments=True also comment lines."""
        out, cur, extra = [], {}, []
        while len(out) < n:
            line = self.resp.fp.readline().decode()
            if line == "":
                break
            line = line.rstrip("\n")
            if line.startswith(":"):
                extra.append(line)
            elif line == "":
                if "data" in cur:
                    out.append((int(cur["id"]), json.loads(cur["data"])))
                cur = {}
            else:
                k, _, v = line.partition(": ")
                cur[k] = v
        return (out, extra) if comments else out

    def close(self):
        self.resp.close()                      # the response owns the socket once the server closes the connection
        self.conn.close()


@pytest.fixture
def live(hub):
    hub.serve()
    hub.t = {"pub": hub.token("newsfeeder", ["publish"], source="newsfeeder"),
             "df": hub.token("datafeeder", ["publish"], source="datafeeder"),
             "read": hub.token("waker", ["read", "ack"])}
    hub.store.add_watch(["NVDA"])
    return hub


def publish(hub, kind="source_stale", ref="r", subject="", **kw):
    tok = hub.t["df"] if kind == "bar" else hub.t["pub"]
    f = fact(kind, ref, subject, {"ts": ref, "timeframe": "1d"} if kind == "bar" else None, **kw)
    status, body = hub.http("POST", "/v1/events", tok, f)
    assert status == 200 and body["stored"] == 1, body


def test_catch_up_from_last_event_id_then_live(live):
    for i in range(5):
        publish(live, ref=f"r{i}")
    s = Stream(live, live.t["read"], headers={"Last-Event-ID": "2"})
    assert s.status == 200 and s.resp.getheader("Content-Type").startswith("text/event-stream")
    got = s.blocks(3)
    assert [i for i, _ in got] == [3, 4, 5]
    assert got[0][1]["id"] == 3 and got[0][1]["kind"] == "source_stale" and got[0][1]["source"] == "newsfeeder"
    publish(live, ref="live1")
    assert [i for i, _ in s.blocks(1)] == [6]
    s.close()


def test_wire_format_is_id_line_then_json_data_line(live):
    publish(live, ref="r0")
    s = Stream(live, live.t["read"], "?after=0")
    line = ""
    while not line.startswith("id:"):
        line = s.resp.fp.readline().decode()
    data = s.resp.fp.readline().decode()
    assert s.resp.fp.readline().decode() == "\n"
    assert line == "id: 1\n" and data.startswith("data: {") and json.loads(data[6:])["ref"] == "r0"
    s.close()


def test_after_query_is_equivalent_and_the_header_wins(live):
    for i in range(4):
        publish(live, ref=f"r{i}")
    s = Stream(live, live.t["read"], "?after=1")
    assert [i for i, _ in s.blocks(3)] == [2, 3, 4]
    s.close()
    s = Stream(live, live.t["read"], "?after=1", headers={"Last-Event-ID": "3"})
    assert [i for i, _ in s.blocks(1)] == [4]
    s.close()


def test_without_a_cursor_only_new_events_arrive(live):
    publish(live, ref="old")
    s = Stream(live, live.t["read"])
    publish(live, ref="new")
    got = s.blocks(1)
    assert [i for i, _ in got] == [2] and got[0][1]["ref"] == "new"
    s.close()


def test_filters_apply_in_catch_up_and_live(live):
    publish(live, "bar", "b1", "NVDA")
    publish(live, ref="stale1")
    publish(live, "bar", "b2", "NVDA")
    s = Stream(live, live.t["read"], "?after=0&kind=bar&subject=NVDA")
    assert [i for i, _ in s.blocks(2)] == [1, 3]
    publish(live, ref="stale2")                                   # filtered out
    publish(live, "bar", "b3", "NVDA")
    assert [i for i, _ in s.blocks(1)] == [5]
    s.close()
    s = Stream(live, live.t["read"], "?after=0&source=newsfeeder")
    assert [(i, d["kind"]) for i, d in s.blocks(2)] == [(2, "source_stale"), (4, "source_stale")]
    s.close()


def test_reconnect_misses_nothing_and_repeats_nothing(live):
    for i in range(3):
        publish(live, ref=f"r{i}")
    s = Stream(live, live.t["read"], "?after=0")
    seen = [i for i, _ in s.blocks(2)]
    s.close()
    for i in range(3, 6):
        publish(live, ref=f"r{i}")
    s = Stream(live, live.t["read"], headers={"Last-Event-ID": str(seen[-1])})
    seen += [i for i, _ in s.blocks(4)]
    s.close()
    assert seen == [1, 2, 3, 4, 5, 6]


def test_last_event_id_beyond_the_end_is_refused_not_silently_skipped(live):
    publish(live)
    s = Stream(live, live.t["read"], headers={"Last-Event-ID": "99"})
    assert s.status == 422
    s.close()
    for bad in ("x", "-1", "1.5", ""):
        s = Stream(live, live.t["read"], "?after=" + bad)
        assert s.status == 422, bad
        s.close()
    s = Stream(live, live.t["read"], "?nope=1")
    assert s.status == 422
    s.close()


def test_stream_needs_the_read_scope(live):
    assert Stream(live, live.t["pub"]).status == 403
    ack = live.token("acker", ["ack"])
    assert Stream(live, ack).status == 403
    assert Stream(live, "eh_" + "0" * 16 + "_" + "0" * 64).status == 401


def test_streaming_does_not_move_the_cursor(live):
    publish(live)
    s = Stream(live, live.t["read"], "?after=0")
    s.blocks(1)
    s.close()
    assert live.http("GET", "/v1/cursor", live.t["read"])[1]["last_id"] == 0


def test_heartbeat_comment_keeps_an_idle_stream_alive(make_hub):
    hub = make_hub(heartbeat_seconds=0.2, poll_seconds=0.05)
    hub.serve()
    tok = hub.token("waker", ["read"])
    s = Stream(hub, tok)
    line = s.resp.fp.readline().decode()                           # the opening comment
    assert line.startswith(":") or line.startswith("retry")
    deadline = time.time() + 3
    found = False
    while time.time() < deadline and not found:
        found = s.resp.fp.readline().decode().startswith(": heartbeat")
    assert found
    s.close()


def test_a_closed_client_frees_its_stream_slot(make_hub):
    hub = make_hub(heartbeat_seconds=0.1, poll_seconds=0.05, max_streams=1)
    hub.serve()
    tok = hub.token("waker", ["read"])
    s = Stream(hub, tok)
    assert s.status == 200
    assert Stream(hub, tok).status == 429                          # the one slot is taken
    s.close()
    deadline = time.time() + 3
    status = 429
    while status == 429 and time.time() < deadline:
        time.sleep(0.1)
        s2 = Stream(hub, tok)
        status = s2.status
        s2.close()
    assert status == 200


def test_the_stream_open_is_audited_and_counts_for_the_rate_limit(make_hub):
    hub = make_hub(rate_per_minute=2)
    hub.serve()
    tok = hub.token("waker", ["read"])
    for _ in range(2):
        Stream(hub, tok).close()
    assert Stream(hub, tok).status == 429
    text = hub.audit_text()
    assert "GET /v1/events/stream -> 200" in text and "GET /v1/events/stream -> 429" in text


def test_stream_data_is_exactly_what_the_list_returns(live):
    publish(live, ref="r0", subject="")
    listed = live.http("GET", "/v1/events", live.t["read"])[1]["events"]
    s = Stream(live, live.t["read"], "?after=0")
    assert s.blocks(1)[0][1] == listed[0]
    s.close()


def test_stream_filters_by_kind_and_source_for_subjectless_events(live):
    live.store.add_kind("filing_ingested", ["filing_id"], ["registrar"])
    reg = live.token("registrar", ["publish"], source="registrar")
    ev = {"kind": "filing_ingested", "ref": "a1", "event_time": "2026-01-05T14:00:00Z", "payload": {"filing_id": "a1"}}
    publish(live, ref="r0", subject="NVDA")
    assert live.http("POST", "/v1/events", reg, ev)[1]["stored"] == 1
    s = Stream(live, live.t["read"], "?after=0&kind=filing_ingested")
    [(_, data)] = s.blocks(1)
    assert data["kind"] == "filing_ingested" and data["subject"] == "" and data["source"] == "registrar"
    s.close()
    s = Stream(live, live.t["read"], "?after=0&source=registrar")
    assert s.blocks(1)[0][1]["ref"] == "a1"
    s.close()
