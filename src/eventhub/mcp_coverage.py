"""Which MCP tool mirrors each REST route, or why none does. A test requires an entry for every route in `api.ROUTES` and nothing else, and
that each tool entry names a real tool (`mcp_server.TOOLS`) on that very GET route, so a new route cannot appear without a decision.
Agents read only: no publish, ack, stream, registry, watch or token tool. Importing this module does not import `mcp`."""
from eventhub.mcp_server import BY_NAME, TOOLS

TOOL_NAMES = {t.name for t in TOOLS}

COVERAGE = {
    "GET /v1/health": ("tool", "get_health"),
    "POST /v1/events": ("reason", "Publishing is a write: agents hold no publish scope, so an agent cannot inject an event or a message."),
    "GET /v1/events": ("tool", "list_events"),
    "GET /v1/events/stream": ("reason", "Agents are sessions and hold no stream open; waking an agent is the waker's job, not a tool."),
    "GET /v1/cursor": ("reason", "A cursor belongs to the waker's token; an agent reads with list_events and its own after id."),
    "POST /v1/cursor": ("reason", "Moving a cursor is the consumer's ack (scope ack), which agents do not hold."),
    "GET /v1/kinds": ("tool", "get_kinds"),
    "GET /v1/watch": ("tool", "get_watch"),
}
