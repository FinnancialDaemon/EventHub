# EventHub

Standalone local event hub (port 8704): components publish facts to one append-only SQLite table (`events.db`), consumers receive them by
push (SSE) with cursor replay. **Status: design only; no code yet.** Read `docs/eventhub.md` first (design, decisions, build order);
if the doc and the code disagree, the code wins and the doc gets fixed.

Siblings (own repos, same conventions): DataFeeder, NewsFeeder, InfraSetup, Registrar, all under `~/FinnancialDaemon/`. The trading system is
`~/agentic_trading`; it runs EventHub as a process (`bin/trading events ...`, planned) and reaches it over REST. EventHub never imports it.

## Rules (do not weaken without asking)
- **Standalone:** import nothing from the trading system, the feeders or any other project (a test enforces it).
- **Not a broker:** no topics, consumer groups, clustering or delivery policies. If it must grow, NATS JetStream goes underneath the same
  interface (`publish`, `subscribe(filter, from_cursor)`).
- **Mechanism vs politics:** the hub stores and delivers facts. The kind registry, the watch list, thresholds and which agent a topic wakes
  are the user's, set only at the CLI and stored in `events.db`, never constants in code. Shipped seeds are labelled "example, not a recommendation".
- **No outside text:** payloads carry ids, times and URLs only; keys come from the kind registry; strings are capped at 512 characters. The one free-text
  field is a user-written `message.text`, labelled `origin: user`.
- **No write path for agents:** no REST route or MCP tool changes the registry, the watch list, settings or tokens. MCP is read-only; agents hold no `publish` scope.
- **Tokens:** `eh_<id>_<secret>`, SHA-256 only, created only at the local CLI, scopes `publish` / `read` / `ack`, same tool and limits as the feeders
  (max 90 days, rotation with grace, audit). A publisher's `source` is bound to its token and limited to the kinds that name it. Secrets never in a log, error or output.
- **Never on the protection path:** nothing in the trading engine waits on the hub.
- Dependencies pinned; ask before adding one. Every change ships with tests (no network; a guard blocks everything but loopback).
- `install.sh`/`setup.sh`: idempotent, no sudo, no system pip, never print a token, never choose anything for the user (same as the feeders).

## Environment
Python 3.12, always in `.venv` (never install into the system Python). Data lives outside the repo: `EVENTHUB_HOME` (default `~/.eventhub`), instance via `--instance`.

## Working style
Short, decision-oriented answers with a recommended option; say what was not verified. Do not commit or push unless asked.
