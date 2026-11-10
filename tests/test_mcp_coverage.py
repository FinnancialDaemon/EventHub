"""Every REST route has an MCP tool or a written reason it has none, and the tools really exist (no `mcp` package needed)."""
import pytest

from eventhub import api, mcp_server
from eventhub.mcp_coverage import COVERAGE, TOOL_NAMES

pytestmark = pytest.mark.unit
NO_TOOL_GETS = ("GET /v1/events/stream", "GET /v1/cursor")


def route_keys():
    return {f"{r.method} {r.template}" for r in api.ROUTES}


def test_every_route_is_covered_and_nothing_else():
    assert set(COVERAGE) == route_keys()


def test_each_entry_is_a_real_tool_on_its_own_get_route_or_a_real_reason():
    for key, (kind, value) in COVERAGE.items():
        assert kind in ("tool", "reason"), key
        if kind == "tool":
            assert value in mcp_server.BY_NAME, key
            assert key == f"GET {mcp_server.BY_NAME[value].path}", key
        else:
            assert len(value) >= 30 and value[0].isalpha(), key


def test_the_tools_are_the_four_read_tools_and_each_has_a_route():
    assert TOOL_NAMES == {"list_events", "get_kinds", "get_watch", "get_health"}
    assert {v for k, v in COVERAGE.values() if k == "tool"} == TOOL_NAMES
    assert {f"GET {t.path}" for t in mcp_server.TOOLS} <= route_keys()


def test_no_write_route_has_a_tool_and_only_stream_and_cursor_reads_have_none():
    for r in api.ROUTES:
        key = f"{r.method} {r.template}"
        if r.method != "GET" or key in NO_TOOL_GETS:
            assert COVERAGE[key][0] == "reason", r
        else:
            assert COVERAGE[key][0] == "tool", r


def test_a_route_without_coverage_would_fail(monkeypatch):
    extra = api._route("GET", "/v1/new_thing", "health", None)
    monkeypatch.setattr(api, "ROUTES", api.ROUTES + (extra,))
    assert set(COVERAGE) != route_keys()


def test_a_tool_that_mirrors_no_route_would_fail(monkeypatch):
    monkeypatch.setattr(api, "ROUTES", tuple(r for r in api.ROUTES if r.template != "/v1/kinds"))
    assert {f"GET {t.path}" for t in mcp_server.TOOLS} - route_keys() == {"GET /v1/kinds"}
