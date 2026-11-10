# EventHub

Small local event hub: feeders, cron and other components publish facts, and consumers get them by push with replay.
Append-only SQLite, no broker. *Publish a fact once, wake whoever needs to know.*

**Status: steps 1-3 built (config, clock, errors, token store, event store, the REST API with SSE stream, and the `eventhub tokens|kinds|watch|send` CLIs, with tests); the daemon, `install.sh`/`setup.sh` (step 4, EventHub side) and the read-only MCP server `eventhub mcp` with `skills/eventhub/SKILL.md` (step 5); publishers and the waker (6-7) are not built.** The design is in [`docs/eventhub.md`](docs/eventhub.md).

EventHub collects events from the components of a system in one place. Data feeders publish a fact when something new arrives for a
ticker you watch (a news item, a filing, a daily bar, a split, a stale source), you can inject your own messages from a crontab with
`eventhub send`, and other components can publish their own registered kinds of event. Events are stored in an append-only SQLite
table with `event_time` and `ingest_time`, and each new row is pushed to subscribers over a live stream. A consumer that was offline
catches up from its stored cursor, so nothing is missed and nothing needs polling. A watch list filters market data to the subjects you
chose.

EventHub is deliberately not a broker: no clustering, no delivery policies. It carries ids, times and URLs, never outside text. It
judges nothing, applies no thresholds, and stays off any critical path. Tokens are created only at the local CLI, with separate scopes
for publishing, reading and acknowledging, and each publisher is limited to its own kinds of event.

Part of the FinnancialDaemon system, next to
[DataFeeder](https://github.com/FinnancialDaemon/DataFeeder) (prices, port 8703),
[NewsFeeder](https://github.com/FinnancialDaemon/NewsFeeder) (news, port 8701),
[Registrar](https://github.com/FinnancialDaemon/Registrar) (thesis journal) and
[InfraSetup](https://github.com/FinnancialDaemon/InfraSetup) (installer). EventHub listens on port **8704**.
