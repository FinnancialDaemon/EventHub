# EventHub

Standalone local event hub (port 8704): components publish facts to one append-only SQLite table (`events.db`), consumers receive them by
push (SSE) with cursor replay. **Status: steps 1-3 of the build order built (`config`, `clock`, `errors`, `auth`, `store`, `api` + SSE, `send`, `tokens` / `kinds` / `watch` / `send` CLIs, tests); step 4 EventHub side built (`daemon`: `eventhub run|start|stop|status`, `install.sh`, `setup.sh`; contract in docs section 13); step 5 built: `eventhub mcp` (read-only stdio MCP, optional `mcp` extra) + `skills/eventhub/SKILL.md`; publishers (6-7) not started.** Read `docs/eventhub.md` first (design, decisions, build order);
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
- **Response envelope:** every pull-REST JSON body (success and error) carries `as_of` and `"quality": "n/a"`; SSE frames do not. **Token lifetime:** `AuthStore.create` requires `ttl` (keyword-only, no default anywhere), maximum 90d.
- **No write path for agents:** no REST route or MCP tool changes the registry, the watch list, settings or tokens. MCP is read-only; agents hold no `publish` scope.
- **Tokens:** `eh_<id>_<secret>`, SHA-256 only, created only at the local CLI, scopes `publish` / `read` / `ack`, same tool and limits as the feeders
  (max 90 days, rotation with grace, audit). A publisher's `source` is bound to its token and limited to the kinds that name it. Secrets never in a log, error or output.
- **Never on the protection path:** nothing in the trading engine waits on the hub.
- **MCP:** one tool per GET route that is not the stream/cursor; a test requires a tool or a written reason per route. Never add a tool that publishes, acks, writes or handles tokens. The token never appears in a result, error or log. The core must run, and its tests pass, without importing `mcp`.
- Dependencies pinned; ask before adding one. Every change ships with tests (no network; a guard blocks everything but loopback).
- `install.sh`/`setup.sh` (flags as DataFeeder's where they apply; `docs/install.md`): idempotent, no sudo, no system pip, never print a token, never choose anything for the user (same as the feeders).

## Token CLI convention (v2.1)
`eventhub tokens rotate NAME [--grace D] [--file PATH]`: with `--file` the new secret goes only to PATH (mode 600, never overwrites, no symlink, empty PATH refused), written inside the rotation transaction (a failed write rotates nothing); prints only the path. `eventhub tokens audit --user NAME --json`: (both flags together, no --failed/--limit) JSON list of tokens named NAME or NAME.<service> (status, expiry, calls, last_used; never a secret or hash); NAME matches `[a-z][a-z0-9_-]{0,23}`. Without the new flags both commands behave as before.

## Layout
- `src/eventhub/`: `auth.py` (`eh_...` tokens, `eventhub-auth.db`), `store.py` (`events.db`: append-only events, kind registry + seeds, dedupe, watch list, cursors), `cli.py` (`eventhub run|start|stop|status|tokens|kinds|watch|send ...`), `api.py` (REST v1 + SSE, stdlib `ThreadingHTTPServer`, loopback), `send.py` (`eventhub send`, outbound HTTP to loopback only; `daemon.py` makes the one other call, the loopback health check), `daemon.py` (`run`/pidfile/signals/health check; the daemon binds loopback only), `mcp_server.py` (`eventhub mcp`: four read tools, optional `mcp` extra imported only inside functions, loopback only, token scrubbed), `mcp_coverage.py` (a tool or a written reason per REST route, checked against the real tools), `config.py`, `clock.py`, `errors.py`. Standard library only (runtime has no dependencies; `mcp` is an optional pinned extra, `requirements-mcp.lock`).
- `skills/eventhub/SKILL.md`: how an agent reads events.
- `tests/`: pytest, no network (a guard blocks everything but loopback). Run with `.venv/bin/pytest`.

## Environment
Python 3.12, always in `.venv` (never install into the system Python): `python3.12 -m venv .venv`, `.venv/bin/pip install -r requirements.lock -r requirements-mcp.lock && .venv/bin/pip install -e '.[test,mcp]'` (the MCP lock is optional; `./install.sh --no-mcp` skips it).
Data lives outside the repo: `EVENTHUB_HOME` (else `$FINDAEMON_HOME/eventhub`, else `~/.eventhub`), instance via `--instance`. Tests use a temp home.

## Working style
Short, decision-oriented answers with a recommended option; say what was not verified. Do not commit or push unless asked.
