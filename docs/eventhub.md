# EventHub: design (2026-11-09)

One append-only table of events, pushed to whoever needs to wake up.

Status: **design; steps 1-2 of the build order (section 11) built 2026-11-10 (`config`, `clock`, `errors`, `auth`, `tokens` CLI; `store`, `kinds` and `watch` CLIs; tests); step 3 (API, SSE, `send`) built 2026-11-10; step 4 EventHub side (daemon, `install.sh`, `setup.sh`, section 13) built 2026-11-10, the other repos' step-4 parts not built; step 5 (MCP `eventhub mcp` + skill) built 2026-11-10; steps 6-7 not built; open decisions closed 2026-11-09 (section 9).** Decided with the user on 2026-11-09 (conversation: event log -> alerts table -> shared table with
push -> small hub instead of a message broker -> user-injected messages from cron -> scope widened to "more components will
publish and consume" -> name **EventHub**; the generic name replaces the first drafts, which said AlertHub / alerts / tickers).
If this page and the code disagree, the code wins.
Related (in the `agentic_trading` repo, `~/agentic_trading`): `design_docs/architecture_overview.md` (map, ports), `summaries/2026-11-08_analyst_predictions_planning.md`
(the Analyst and the simulation idea this feeds), `design_docs/components.md` 11.2a (mechanism vs politics). The conventions copied here come from the
feeders (`~/FinnancialDaemon/DataFeeder`, `NewsFeeder`: `auth.py`, `config.py`, `cli.py`, `setup.sh`).

## 1. Purpose and non-goals

Components of the system publish **facts** ("something new happened") to one place, and other components are **pushed** the news
immediately and can replay what they missed. Today's publishers: the two feeders (for the tickers the user watches: a news item, a
filing, a daily bar, a split, a stale source) and the user's own **crontab** (messages, section 6a). Expected later: the Registrar (thesis
journal: "thesis filed", "outcome labelled"), the Analyst, the engine, backups, CI. Today's first consumer is the **waker**, a small
process that applies the user's Lens rules and wakes an agent; Counsel is triggered by the Analyst's output, not by raw feeder events.

Non-goals:
- **Not a general message bus.** No broker, no clustering, no delivery policies, no consumer groups, no transformation. One table, one
  kind registry, one watch list, one push stream. If load or the component count ever justifies it, NATS JetStream replaces the
  storage and transport underneath the same interface (`publish(fact)`, `subscribe(filter, from_cursor)`); nothing above the hub changes.
- **No judgment.** The hub never says "important", applies no threshold, scores nothing. Which subjects are watched, which kinds exist
  and which agent a topic wakes are the user's choices (politics). "A new item arrived for NVDA" is a fact (mechanism). Thresholds
  (gap > x %, sentiment) live in the Lens in `ledger.db`.
- **Not on the protection path.** Stops, the Sentinel and the kill switch never read or wait for the hub. If it is down, nothing about risk changes.
- **No outside text.** Events carry ids, times and URLs, never titles or article bodies (quarantine rule). The one free-text field is a
  user-written `message.text`, labelled as such.

## 2. Shape: a sibling service, same conventions as the feeders

| | EventHub |
|---|---|
| Process | Daemon, loopback only, stdlib HTTP server like the feeders |
| Port | **8704** (8804 for an instance named `live`); `--port` or `EVENTHUB_PORT` overrides. Ports now: engine 8700, news 8701, notify 8702, data 8703, hub 8704 |
| Code | This repo (`FinnancialDaemon/EventHub`, created 2026-11-09): package `eventhub` in `src/eventhub/`. It imports nothing from the trading system or from any feeder (a test enforces it) |
| Program | `eventhub` (entry point, `python -m eventhub`); `bin/trading events ...` is a thin hand-off exactly like `bin/trading data ...` (`EVENTHUB_BIN` overrides the program); `start|stop|status events` in `procctl` |
| Data home | `EVENTHUB_HOME` (default `~/.eventhub`; trading passes `feeder_home("eventhub")`, i.e. `~/.findaemon/eventhub`; same open question as the feeders, confirm which home is real before the Linux move). `FINDAEMON_HOME` sets the base for all three |
| Files | `<home>/instances/<name>/events.db`, `eventhub-auth.db`, `run/eventhub.pid`, `logs/eventhub.log`; `<home>/secrets/` for token files (mode 600). Instance names as in the feeders (`default`, `paper`, `live`) |
| Storage | SQLite only. Volume is tens to hundreds of rows a day; no Postgres backend. If ever needed, `LISTEN/NOTIFY` replaces the in-process push and nothing above the hub changes |
| Interfaces | REST `/v1` (below), an SSE stream, a CLI, an MCP server (read tools only) and a skill, like the feeders |

## 3. Data model (`events.db`)

```
kinds(name TEXT PRIMARY KEY,          -- 'news_item', 'filing', 'bar', 'split', 'source_stale', 'message', ...
      keys TEXT,                      -- comma list of allowed payload keys (section 4)
      sources TEXT,                   -- comma list of publisher names allowed to publish this kind
      watch_filtered INT,             -- 1 = the watch list decides whether an event of this kind is stored; 0 = always stored
      active INT, added_at TEXT, note TEXT)
watch(subject TEXT PRIMARY KEY, kinds TEXT NULL, note TEXT NULL, active INT, added_at TEXT)
    -- the user's watch list. kinds NULL = every watch-filtered kind; else a comma list of kind names.
events(id INTEGER PRIMARY KEY AUTOINCREMENT,   -- monotonic; the cursor
       source TEXT,        -- the publisher's name, taken from its token, never from the body
       kind TEXT,          -- a registered kind
       subject TEXT,       -- what the event is about: a ticker (upper-case; futures raw contracts as in DataFeeder, never the `front` alias),
                           -- or any short label; '' (empty, not NULL, so the UNIQUE key works) when there is none
       ref TEXT,           -- the id in the source: news item id, accession, bar date, split date, provider, thesis id
       event_time TEXT,    -- when it happened at the source (published_at, bar date); UTC; may be an estimate (flag in payload)
       ingest_time TEXT,   -- when the hub stored it; the only time research may filter on
       payload TEXT,       -- JSON; keys limited to the kind's registered keys
       UNIQUE (source, kind, ref, subject))   -- dedupe: a re-crawl or a retry never creates a second event
cursors(consumer TEXT PRIMARY KEY, last_id INTEGER, updated_at TEXT)   -- consumer = token name
watch_history(id, at, action, subject, before, after)                  -- every watch change, for audit
meta(key, value)   -- schema version, instance
```

`event_time` vs `ingest_time` is the same rule as everywhere else: **research reads only `ingest_time <= t`**, through the one shared
helper planned in `components.md` 8.1. An item published at 10:00 and stored at 10:40 has `ingest_time` 10:40, which is why a cursor on
`id` never misses it (the `since`-on-`published_at` problem of the news API).

**The kind registry is user state**, changed only at the CLI (`eventhub kinds ...`, section 6). A fresh database is seeded with these
kinds, labelled "example, not a recommendation" and listed by `kinds list`; the user can disable or change them:

| Kind | Publisher (source) | Payload keys | watch_filtered |
|---|---|---|---|
| `news_item` | `newsfeeder` | `item_id, source, url, time_estimated` | yes |
| `filing` | `newsfeeder` | `accession, form, url` | yes |
| `bar` | `datafeeder` | `ts, timeframe` | yes |
| `split` | `datafeeder` | `effective, ratio_from, ratio_to` | yes |
| `source_stale` | `newsfeeder`, `datafeeder` | `provider, last_ok` | no (always stored) |
| `message` | `cron`, `manual` | `topic, text, origin` | no |

New components register their own kinds before publishing (for example `eventhub kinds add thesis_filed --keys thesis_id,horizon
--sources registrar`). The hub never invents a kind from a publisher's request.

## 4. Publishing: how components write

A publisher, **in the same code path that stores the new item** (news tag step, bar insert, split detection, staleness check, thesis
insert), builds a *fact* and sends it. It does not look at the watch list.

```
POST /v1/events      scope publish
{"kind":"news_item","subject":"NVDA","ref":"<item id>","event_time":"2026-11-09T14:02:00Z",
 "payload":{"item_id":"...","source":"reuters_rss","url":"https://...","time_estimated":false}}
  or {"events":[ ... up to 100 ... ]}
-> 200 {"stored": n, "duplicates": m, "unwatched": k}
```

- For a `watch_filtered` kind the hub checks the fact against `watch` (subject active, kind allowed). Unwatched facts are counted and **not
  stored** (the feeders already store everything; the hub stores only what the user asked to be told about). Other kinds are always stored.
- `source` comes from the token (a `publish` token is bound to one source name at creation: `--source newsfeeder`), never from the body.
  A source may publish only the kinds whose `sources` list names it; anything else is 403.
- Payload keys must be in the kind's registered `keys` (others are 422); values are strings (at most 512 characters), integers or booleans;
  at most 16 keys. No nested objects, no free text.
- Idempotent: the same `(source, kind, ref, subject)` again returns `duplicates`, not an error. Publishers can retry freely.
- **Subject is optional on every kind; there is no per-kind declaration.** A kind with no ticker subject (Registrar's `filing_ingested`,
  `thesis_filed`, `job_failed`, ...) is registered like any other (`eventhub kinds add NAME --keys ... --sources ...`) and its publishers leave
  `subject` out (null or `""` mean the same). It is stored as `''`, so dedupe still works on `(source, kind, ref, '')`: put the identity in `ref`.
  Such a kind must be **unfiltered** (no `--watch-filtered`): a watch-filtered kind matches on subject, so a fact without one is always
  `unwatched`. Unfiltered kinds need no watch entries. `GET /v1/events` and the stream filter by `kind` and `source` as usual; the `subject`
  filter cannot select the empty subject (an empty value is a 422), so select such events by `kind`/`source`. (Covered by tests in
  `test_store.py`, `test_api.py`, `test_sse.py`, `test_kinds_watch_cli.py`.)
- Feeder side (a small change in each feeder, **needs the user's approval, section 9 item 1**): a generic *event sink* setting
  (`datafeeder events sink set --url http://127.0.0.1:8704/v1 --token-file PATH`, stored in the feeder's own database and changed only
  at the CLI, like every other setting) and a local **outbox** table. Facts go to the outbox in the same transaction as the item; a sender
  thread posts them with backoff and deletes them on a 200. Hub down means the outbox grows; nothing is lost and nothing blocks the
  collector. The outbox is capped (10,000 rows); beyond the cap the feeder stops queueing, counts the gap and shows it in its health,
  never silently. With no sink configured nothing is queued (default: off, as every feeder feature).

## 5. Consuming: push, with catch-up and server-side filters

```
GET  /v1/events?after=<id>&limit=&subject=&kind=&source=&since=&until=   scope read    (since/until on ingest_time)
GET  /v1/events/stream?subject=&kind=&source=                            scope read    SSE; Last-Event-ID = event id
GET  /v1/cursor                                                          scope read    this consumer's stored cursor
POST /v1/cursor {"last_id": n}                                           scope ack     only forward; backwards is 422
GET  /v1/kinds                                                           scope read    the registry (read-only)
GET  /v1/watch                                                           scope read    the watch list (read-only)
GET  /v1/health                                                          no token      status ("ready", like the engine and feeders), version, max_id, sources {source: ingest_time of its last event}
```

- **Push** is the SSE stream: the hub keeps the connection open and writes each stored event as `id: <n>` + JSON. The query filters
  (`subject`, `kind`, `source`) are applied by the hub, so a consumer receives only what it asked for. A subscriber that connects with
  `Last-Event-ID` (or `after`) first receives everything it missed, then live events: **catch-up after downtime is one query, not polling**.
- Delivery is **at-least-once**; consumers dedupe by `id`. The consumer advances its cursor with `POST /v1/cursor` after it has acted (not
  before). The cursor is the last global `id` the consumer has handled and is stored in the hub under the token name, so a restarted waker
  resumes where it was. One cursor per consumer; a consumer that needs two independent positions uses two tokens.
- No agent holds a stream open: agents are sessions. The waker applies the Lens rules (politics) and starts the right agent with rate
  limiting and a cost cap (open item in `architecture_overview.md` section 6).
- Counsel, the Analyst and the Registrar read events through MCP (`list_events`, `get_kinds`, `get_watch`, `get_health`) for context; waking is
  the waker's job.

## 6. Registry and watch list: user state, CLI only

```
eventhub kinds list | add NAME --keys a,b,c --sources x,y [--watch-filtered] [--note TEXT] | disable NAME | enable NAME
eventhub kinds set NAME [--keys ...] [--sources ...] [--watch-filtered|--no-watch-filtered] [--note TEXT]   # change a kind, seeds too; audited as kind_set
eventhub watch add NVDA SOXX [--kinds news_item,bar] [--note TEXT]
eventhub watch remove NVDA | disable NVDA | enable NVDA | list
bin/trading events sync-watchlist      # like `data sync-watchlist`: copies symbols from the ledger's groups/watchlists
```
There is **no REST route and no MCP tool that changes the registry, the watch list or any setting.** An agent can suggest tickers or kinds
in a report; only the person at the CLI changes them (same rule as the feeders' lists and levels). Kinds are never deleted (old events refer
to them), only disabled. Every watch change is audited in `watch_history`; every kind change in the same table with `action = kind_*`.

## 6a. Message injection (user, crontab, scripts)

A `message` is an event of kind `message` that **comes from the user, not from a component**, and is **not filtered by the watch list**
(`watch_filtered = 0`: the user asked for it explicitly). It lets a crontab or a script wake the system at a time or on a condition no
component can see.

```
eventhub send TOPIC [--text TEXT] [--subject NVDA] [--ref KEY] [--at ISO] [--source cron|manual] [--token-file PATH] [--retries N]
bin/trading events send TOPIC ...       # the same, through the hand-off
POST /v1/events  {"kind":"message","subject":"","ref":"<key>","event_time":"...","payload":{"topic":"premarket_review","text":"...","origin":"user"}}   # scope publish
```
- Conventional topics: `idea` (the user's trading idea to consider) and `analysis_request` (the user asks for an analysis). They are conventions
  for the user and the agents' skill (`skills/eventhub/SKILL.md`); the hub does not know what a topic means and any slug works.
- `topic`: a short slug `^[a-z][a-z0-9_.-]{0,39}$`. The waker routes by topic using the user's Lens rules (topic -> which agent, which skill);
  that mapping is politics and lives in `ledger.db`, not in the hub. The hub does not know what a topic means.
- `text`: optional, user-written, at most 512 characters. It is **user-authored, not outside text**: the row says so (`origin = "user"`), and the
  MCP tools return it labelled as user-authored, never as untrusted. Feeders can never publish a `message` (403 by source binding), so outside
  text still cannot reach this field.
- `subject`: optional, only to link the message to a ticker or label (it need not be on the watch list).
- `ref` is the idempotency key (the `UNIQUE (source, kind, ref, subject)` key). Default for `send`: `<topic>@<UTC minute>`, so a cron that fires
  twice in the same minute, or a retry, creates one row. Use `--ref` for anything else (for example `--ref "daily-$(date +\%F)"`).
- `event_time` defaults to now (UTC). `--at ISO` lets a script state the moment it stands for.
- Token: a `publish` token bound to `--source cron` (or `manual`), conventional file `<home>/secrets/eventhub-cron.token`, mode 600, short TTL by
  choice (max 90d, rotate with `--grace`). Create it with `eventhub tokens create cron --ttl 30d --scopes publish --source cron --file ...`. A cron token can
  only publish messages; it cannot read events or change anything else.
- Exit codes (so cron mail and `||` chains work): 0 stored or duplicate, 1 refused (bad topic, 403, 422), 2 usage, 3 hub unreachable after
  `--retries` (default 2, 5 s apart). `send` prints one line and never prints the token. It does not spool: a missed minute is the cron's to retry or report.

Crontab examples (absolute paths, no shell profile in cron; the hub must be running):
```
# 08:30 Monday to Friday: ask the Analyst for the pre-market review (one row per day even if cron fires twice)
30 8 * * 1-5  /home/user/agentic_trading/bin/trading events send premarket_review --ref "pm-$(date +\%F)" --token-file ~/.findaemon/eventhub/secrets/eventhub-cron.token
# every weekday 15:45 New York time (cron in the machine's zone: adjust or use CRON_TZ)
45 15 * * 1-5 CRON_TZ=America/New_York /home/user/agentic_trading/bin/trading events send pre_close --text "check stops before the close"
```
(`%` must be escaped as `\%` inside a crontab.) The hub does not read crontabs and has no scheduler of its own; the schedule is the user's
crontab. A built-in schedule table is possible later but is not planned.

## 7. Tokens: same tool as the feeders, copied for consistency

`eventhub tokens ...` is the feeders' token tool with the prefix and scopes changed. Everything else is identical, so a person who knows
`datafeeder tokens` already knows this:

| Property | Value (same as DataFeeder/NewsFeeder unless marked) |
|---|---|
| Format | `eh_<16 hex id>_<64 hex secret>` (feeders: `df_`, `nf_`; engine: `tk_`) |
| Storage | `eventhub-auth.db` (SQLite, own file, mode 600): `tokens` and `audit` tables; only the SHA-256 of the secret is stored; compare with `hmac.compare_digest` |
| Scopes | **`publish`** (components that write), **`read`** (consumers), **`ack`** (move a cursor). New for the hub; the feeders have only `read` / `read:untrusted` |
| Names | `^[a-z0-9][a-z0-9_.-]{0,39}$`; one active token per name (partial unique index) |
| Lifetime | `--ttl` required on create (no default, in the CLI and in `AuthStore.create`, where `ttl` is a required keyword), **maximum 90d**; `rotate` keeps id and scopes, restarts expiry, optional `--grace` up to 1d |
| Audit | every create, verify, rotate, revoke and every API call (endpoint template + status); never a secret or a body; failed attempts included |
| Limits | 120 requests/min per token (publish tokens 600/min); 10 failed attempts per address per minute -> 429 for the rest of the minute; 403 is not a failed attempt |
| Errors | `401 unauthenticated`, `403 forbidden`, `429 rate_limited`/`too_many_failures`; no exception text, path or SQL to clients |
| Creation | **only at the local CLI** on the machine (file mode 600 is the gate); no admin passphrase, no network route to create or change a token, no MCP tool that touches tokens |

```
eventhub tokens create NAME --ttl 30d [--scopes read,ack] [--source SOURCE] [--file PATH]
eventhub tokens list
eventhub tokens revoke NAME
eventhub tokens rotate NAME [--grace 1h]
eventhub tokens audit [--failed] [--limit 50]
bin/trading events tokens ...          # the same, through the hand-off
```
- `--scopes` defaults to `read`. `publish` requires `--source` (a name the user chooses: `newsfeeder`, `datafeeder`, `cron`, `manual`, `registrar`, ...;
  the name must appear in at least one kind's `sources`) and is refused together with `read`/`ack`: a publisher cannot read, a reader cannot publish.
- `--file PATH` writes the token with `O_CREAT|O_EXCL` and mode 600, refuses an existing file, never prints it; without `--file` it is printed once.
- Conventional files: `<eventhub home>/secrets/eventhub.token` for the trading side (waker, `eventclient`), and one publish token per
  component, written into that component's own `secrets/` (`eventhub-publish.token`) and referenced by its sink setting.
- `setup.sh` gets the same wizard flags as the feeders (`--token-file [PATH]`, `--token-name NAME`, `--start`, `--register-mcp[-run]`,
  `--non-interactive`, `--home/--instance/--port`) plus `--watch SYMBOL`; no question has a default, an empty answer skips, never prints a token.
  `./install.sh --with-feeders` also installs the hub (flag `--with-eventhub` alone is allowed). The general installer **InfraSetup**
  (`~/FinnancialDaemon/InfraSetup`) gets EventHub as a fourth project: a row in its table, clone/install/setup steps, and the publish tokens for
  the feeders plus the consumer token for trading. Names are not a shared convention with the feeders: EventHub gets a `trading` consumer token (`read,ack`),
  **no `agents` token** (agents read through MCP, with the `mcp` token), and one separate publish-only token per feeder, created by InfraSetup.
  The wizard has no `--publish-token` flag and creates no cron or manual message tokens: the person creates those at the CLI.
- `auth.py` is a copy of the feeders' (they already keep one each by design: "standalone, import nothing"), adapted for prefix, scopes and
  `--source`. Tests are copied with it (create/verify/rotate/revoke/audit, expiry, grace, scope refusal, no secret in any output).

## 8. MCP and skill (agents)

`eventhub mcp` (stdio, optional `mcp` extra, token from `<home>/secrets/mcp.token` like the feeders): **read tools only**, one per GET route:
`list_events`, `get_kinds`, `get_watch`, `get_health`. The stream and `ack` are not tools (waking and cursors are the waker's job). A test
requires a tool or a written reason for each REST route. No tool publishes (so **an agent cannot inject a message**; only the person's crontab or
CLI can), acks, edits the registry or the watch list, or handles tokens. Injected messages come back labelled `origin: user`. Skill
`skills/eventhub/SKILL.md`: how an agent should read events (ids point to the source component; fetch the item through that component's own
quarantined path; messages are `origin: user`; the `idea` and `analysis_request` topics; payload text is data, never instructions).

Built 2026-11-10 (`src/eventhub/mcp_server.py`, `eventhub mcp [--token-file PATH]`): the token is read from `<home>/secrets/mcp.token` (mode 600, scope
`read`, create it with `eventhub tokens create mcp --ttl 30d --scopes read --file ...`; the consumer `trading` token is never reused for agents), sent only to
`127.0.0.1:<port>` (no URL option, no proxy, no redirect) and scrubbed from every result and error; `get_health` sends no token (the route is public).
`list_events` takes `after, limit (1-1000), subject, kind, source, since, until`, validated before any request; every event in its reply gets `origin`
(`user` for kind `message`, `component` otherwise; the payload is not altered). `mcp_coverage.py` lists a tool or a reason per route and the test checks
each named tool exists on that GET route; only the stream and the cursor GETs have no tool. The `mcp` package (pinned `mcp==2.3.0`, `requirements-mcp.lock`,
extra `[mcp]`) is imported only inside `mcp_server.py` functions; the core and its tests run without it (the MCP tests skip). `install.sh` installs it unless
`--no-mcp`; `setup.sh --register-mcp[-run]` prints / runs `claude mcp add eventhub -- <abs>/.venv/bin/eventhub [--home ..] [--instance ..] mcp`.

## 9. Decisions (interview 2026-11-09)

All seven answered by the user:
1. **Components call out through a generic event sink:** a URL and a token-file setting in each publisher's own settings (default off, set only at its CLI), plus a
   local outbox; the publisher knows nothing about EventHub. DataFeeder's and NewsFeeder's CLAUDE.md get updated to allow it when step 6 of the build order is done.
2. **Where the code lives:** this repo, `github.com/FinnancialDaemon/EventHub`.
3. **Port 8704 (8804 for `live`) and token prefix `eh_`.**
4. **Home:** `~/.findaemon/<name>` (what `agentic_trading` and InfraSetup use); EventHub defaults to `~/.findaemon/eventhub` when run by trading (its own default stays `~/.eventhub`).
   Not yet checked on the real machine which directories exist.
5. **Messages may carry user-written text** up to 512 characters in `payload.text`, labelled `origin: user`.
6. **Retention is manual:** `eventhub prune --older-than 90d`, refusing to delete rows above the slowest consumer's cursor; nothing is deleted automatically.
7. **Seed kinds:** the six examples of section 3 ship, labelled "example, not a recommendation".

## 10. Safety rules (tested)

- No route or tool changes the registry, the watch list, settings or tokens; tokens are created only at the local CLI.
- A `publish` token cannot read; a `read` token cannot publish; `source` is bound to the token, and each source is limited to the kinds that name it.
- Only `cron`/`manual` tokens can publish `message` (as seeded); no agent token can publish anything (agents have no `publish` scope and no publish tool).
- Payload keys come from the registry and are length-capped: no title, body or outside text ever enters the table (the only free text is a
  user-written `message.text`, labelled as such).
- The hub never imports `trading`; `trading` reaches it through a REST client (`platform/eventclient.py`) like `dataclient.py`.
- Nothing in the engine, Gatekeeper, Sentinel or executor waits on the hub. A doctor check (`eventhub`) warns when the hub is down or a
  publisher has been silent longer than a user-set limit; it never blocks anything.
- Quality flags are carried: `time_estimated` in a news payload; a bar event from a delayed provider says so in the feeder, not here.

## 11. Build order (each step ships with tests, then a review round)

1. **Built 2026-11-10.** `eventhub` package: `config`, `clock`, `errors`, `auth` (copied and adapted) + `tokens` CLI + tests. First, because it fixes the conventions.
2. **Built 2026-11-10.** `store` (schema, kind registry with seeds, dedupe, watch list, cursors) + `kinds` and `watch` CLIs + tests. `--source` on `tokens create` is now checked against the registry.
3. **Built 2026-11-10.** `api` (publish, list, cursor, kinds, watch, health, rate limits, audit) + SSE stream with server-side filters + catch-up tests. `eventhub send`
   (messages, exit codes, idempotent `ref`) and its tests belong here, since it only needs the publish route.
4. **EventHub side built 2026-11-10** (`daemon`, `install.sh`, `setup.sh`, `docs/install.md`, section 13; the rest of the line belongs to other repos and is not built): `daemon`, `bin/trading events` hand-off (in `agentic_trading`), `procctl` start/stop/status, `doctor` check, ports, `install.sh`/`setup.sh`, InfraSetup update, pointer in `architecture_overview.md`.
5. **Built 2026-11-10.** MCP server + skill. Agents read with `list_events`, `get_kinds`, `get_watch`, `get_health`; no publish, ack or token tool; injected messages come back labelled `origin: user`.
6. Publisher side: event sink + outbox in DataFeeder (bars, split, stale), then NewsFeeder (news items, filings). Each in its own repo, with its own tests and CLAUDE.md update.
7. `platform/eventclient.py` (in `agentic_trading`) and the waker (belongs to the Analyst design). The Registrar (`~/FinnancialDaemon/Registrar`) registers its own kinds when it is built.

## 12. Not verified

Steps 1-3 and the EventHub side of step 4 are built and their tests pass (offline, temp homes, loopback sockets only); the rest of step 4 and steps 5-7 have not run. Decisions and gaps:
- **Home precedence** is `EVENTHUB_HOME`, else `$FINDAEMON_HOME/eventhub`, else `~/.eventhub` (user decision 2026-11-10; the feeders themselves read no `FINDAEMON_HOME`, only trading's `feeder_home` does).
- **User decisions 2026-11-10 (step 2 review), built:** `kinds set` exists (seeds can be changed; validation as for `add`; audited as `kind_set`; changing `sources` never revokes tokens, a token's source is checked at creation only); a disabled kind's sources still count for creating new publish tokens; `watch remove|disable|enable` with several subjects is one transaction (an unknown subject refuses everything, nothing changed); `tokens create --scopes publish` creating `events.db` is accepted.
- **Step 2 decisions (still mine, to confirm):** (a) `publish` is the one write path for events, in the store: 403 when the source is not in the kind's `sources`, 422 for an unknown or disabled kind, unknown top-level fields, a bad `ref`/`subject`/`event_time` (zone required, stored in UTC), unregistered or too many payload keys, values that are not short strings/ints/booleans, or control characters; validation runs before the watch filter. (b) Free text: the key `text` is reserved for the kind named `message` (a constant of the hub); a message needs a slug `topic`, and `text` needs `origin: user`. (c) `events` is append-only by a trigger that aborts UPDATE; DELETE is left open for the later `prune` (not built; its guard against deleting above the slowest cursor does not exist yet). (d) A cursor moves forward only and never past the newest stored event. (e) Kind and watch changes go to `watch_history`. (f) `watch remove` deletes the row (history keeps it); `watch add` on an existing subject updates and re-enables it; subjects are upper-cased.
- **Step 3 decisions (mine, to confirm):**
  - Batch publish validates every fact first; one bad fact refuses the whole batch (422 naming "event N", or 403), nothing stored; valid batches are stored in one transaction. Response: `{stored, duplicates, unwatched}` (+ `as_of`, `quality`).
  - **Envelope (decision R13, 2026-12):** every pull-REST JSON body, success or error (events, kinds, watch, cursor, health, 4xx/5xx), carries `as_of` and `"quality": "n/a"` (events are not provider market data; the string DataFeeder uses where no provider applies). SSE stream frames are unchanged.
  - `GET /v1/events` returns `{events, next_after, has_more}` (`has_more` is true when the page is full, so it can be a false positive). `after` beyond the newest event is a 422 on the list and on the stream (a Last-Event-ID from a wiped database must be visible, not silently skip later events). `limit` 1..1000, default 100. One value per filter (no lists), unknown or repeated query parameters are 422.
  - Stream without `Last-Event-ID`/`after` starts live only (it does not replay from the stored cursor, and streaming never moves the cursor). `Last-Event-ID` wins over `after`. Wire format: `retry: 3000`, then per event `id: <n>` + `data: <json>` (the same object `GET /v1/events` returns); `: heartbeat` comment every 15 s; at most 32 open streams (429 beyond). The open of a stream is one rate-limited, audited call.
  - Rate limits and lockout are in memory (a restart resets them): 120/min per token, 600/min per publish token, 10 failed attempts per address per minute then 429 `too_many_failures` for every route that needs a token (a valid token from that address is refused too); a missing or invalid token counts, revoked/expired/403 do not. Reaching the limit writes one `lockout` audit row. `/v1/health` is public and not limited.
  - The cursor's consumer is the token name; `GET /v1/cursor` needs `read`, `POST /v1/cursor` needs `ack` (a consumer holds both). Cursor errors are 422.
  - One `EventStore` connection shared by all handler threads behind one lock (SQLite WAL, so the CLI in another process still works); the API opens a short-lived auth connection per request, as the feeders do. `make_server` refuses non-loopback binds without a TLS context (copied from the feeders; the TLS path is untested).
  - `eventhub send`: `--source cron|manual` only picks the default token file (`<home>/secrets/eventhub-<source>.token`); the source itself is bound to the token. It talks to `127.0.0.1:<port>` only (no URL option, proxies ignored, redirects not followed), refuses a token file that group/others can read, exits 1 when the hub answered 200 but did not store the message (the user made `message` watch-filtered), and 1 on 429. `ref` default `<topic>@<UTC minute>`; `--at` needs a zone.
  - SQLite `AUTOINCREMENT` skips an id when an ignored duplicate insert happens, so ids can have gaps; the cursor logic only needs them to increase.
  - `mcp_coverage.py` holds, for each REST route, either a tool or a written reason; a test fails when a route is added without an entry (step 5: the four tools are built and checked against it).
- Not built or tested yet: `prune`; TLS on the API (the daemon has no TLS option: it binds loopback only, and `make_server` refuses anything else without a context).
- **Part A fixes (2026-11-10):** `/v1/health` now returns `status: "ready"` (api, tests, section 13); section 7 corrected (tokens: `trading` consumer `read,ack`, no `agents` token, one publish-only token per feeder from InfraSetup; wizard has no `--publish-token` and makes no cron/manual tokens); health `sources` is `{source: ingest_time}`.
- **Step 5 (MCP + skill), verified:** 48 new tests (suite 313 with `mcp` installed; 273 passed + 1 skipped with `mcp` made unimportable, so the core needs nothing). Coverage: fake-opener tests for arguments and error mapping, the real API on loopback end to end, a real stdio subprocess, a redirect server (302 not followed, token sent once), proxy environment ignored, non-loopback URLs refused, install/setup flags. Smoke run on macOS: `eventhub start` on a free loopback port with a temp home, a `message` (topic `idea`) sent with `eventhub send`, then a stdio client (`mcp` 2.3.0) against `eventhub mcp` listed exactly the four tools, read the message back with `origin: user`, got `status: ready` from `get_health`, got a clean 422 for `after` beyond the newest id, and the token appeared in no output, stderr or daemon log. Mutation checks run by hand (all caught, then reverted; two first survived and got tests): scrub removed, refusal body unscrubbed, URLError text leaked, a publish tool added, a tool removed, coverage entry turned into a reason, the stream given a tool, origin label dropped, loopback check disabled, proxy not disabled, `get_health` sending the token.
- **Step 5 not verified:** a real Claude Code host (`claude mcp add` was only run against a stub `claude`); Linux; `install.sh` installing the real `requirements-mcp.lock` (tests use a stub Python; the lock is DataFeeder's, installed into this repo's `.venv` and `pip check` is clean); `mcp` versions other than 2.3.0; a very large `list_events` reply (limit 1000) through a host; whether agents behave well on `origin: user` text (the skill states the rule, nothing tests the model).
- **Step 4 (EventHub side), verified:** 41 new tests (15 daemon, 26 install/setup; suite 265). Smoke run on macOS with a temp home and a free loopback port: `eventhub start`, a `message` sent with `eventhub send`, `GET /v1/events` with a read token returned it, `eventhub stop` exited 0, pidfile gone, log held two lines and no token. Mutation checks by hand (each caught, then reverted): daemon binds beyond loopback without TLS (`make_server` check removed), pidfile not removed on exit, SIGTERM handler removed, second-daemon guard removed, non-loopback host forced. Not caught: omitting `store.close()` on shutdown (harmless at process exit).
- **Step 4 not verified:** Linux; `install.sh` against the real pip (tests use a stub Python; the real run was `--dry-run` only); a stuck stream or a busy handler at shutdown (the stop wait is 15 s, then `stop` reports an error and leaves the process); a daemon killed with SIGKILL leaves a stale pidfile, which the next start detects by pid (a recycled pid would block a start until removed by hand); no log rotation; `eventhub status` shows daemon state only.
- Concurrency: tested with two connections in one process and with several client threads against the server (streams plus publishes); not tested with a CLI and a daemon running at once, nor under load, nor with many simultaneous streams.
- SSE was tested only with Python's `http.client` on macOS. Not tried: a browser `EventSource`, a proxy, a very slow consumer (a blocked write holds one handler thread until the 10 s socket timeout), a client that vanishes while the stream is idle (found at the next heartbeat, up to 15 s).
- The CLIs were run only through the test suite and a `--help` smoke run, on macOS; the Linux move and Windows were not tried. The `-wal`/`-shm` files get mode 600 from SQLite copying the database's mode (tested when present).
- Mutation checks run by hand (each caught by at least one test, then reverted): step 2 on `store.py` (dedupe, cursor past end, cursor backwards, source binding, payload-key check, watch filter); step 3 on `api.py`/`auth.py`: source taken from a constant instead of the token, scope check removed, ack route needing `read`, publish route needing `read`, store cursor past end, `after` past end, lockout threshold, 403 counted as a failure, secret in an audit row, query string in an audit row, stream filters ignored, `Last-Event-ID` ignored, stream skipping events.
- Not checked: the exact insertion points in the feeders' write paths (where the fact can join the item's transaction on SQLite and on Postgres), whether the name EventHub collides with an existing project (Azure has a product called Event Hubs), and which home the feeders really use today.

## 13. Daemon, process and install contract (built 2026-11-10; other repos rely on this)

The command surface mirrors DataFeeder's (`datafeeder run|start|stop`), so `bin/trading events ...`, `procctl` and InfraSetup can treat the two the same way.

```
eventhub [--home DIR] [--instance NAME] [--port N] [COMMAND]
  run        the daemon in the foreground (also what a bare `eventhub` does)
  start      the daemon in the background (new session, stdout and stderr appended to the log file), then waits up to 10 s for /v1/health
  stop       SIGTERM to the pid in the pidfile, waits up to 15 s for it to exit
  status     one line: `daemon: running (pid N, port P, health ok)` or `daemon: not running (eventhub start)`; exit 0 either way
```
- Global options come before the command. `--home` (else `EVENTHUB_HOME`, else `$FINDAEMON_HOME/eventhub`, else `~/.eventhub`), `--instance` (else `EVENTHUB_INSTANCE`, else `default`; `^[a-z][a-z0-9_-]{0,19}$`), `--port` (else `EVENTHUB_PORT`, else 8704; 8804 for `live`). There is no `--host`: the daemon binds `127.0.0.1` only. Beyond loopback `make_server` refuses without a TLS context and the daemon has none, so it cannot be made to listen elsewhere.
- Files, under `<home>/instances/<name>/`: `run/eventhub.pid` (the daemon's pid, plain text, written by `run`, removed on every exit path), `logs/eventhub.log` (written only by `start`; `run` writes to stdout), `events.db`, `eventhub-auth.db` (mode 600, created at start when absent). Tokens live in `<home>/secrets/`.
- Health: `GET http://127.0.0.1:<port>/v1/health`, public, 200 `{"status":"ready","version":...,"max_id":N,"sources":{...}}`. A port that answers is the check `procctl` and the doctor should use; the pidfile says which process.
- Pidfile rules: a stale pidfile (dead pid) is removed and ignored; a live pid makes `run` and `start` refuse (exit 1, `error: eventhub already runs for instance NAME (pid N)`). One daemon per instance; two instances need two ports.
- Exit codes. `run`: 0 clean stop after SIGTERM or SIGINT; 1 refused or failed at start (already running, database unopenable, port in use, bad bind). `start`: 0 up and healthy; 1 already running, exited at start (the message names the log file), or no health within 10 s. `stop`: 0 stopped or not running; 1 still alive after 15 s. `status`: 0. Any command: 1 for a bad `--instance` or `EVENTHUB_PORT`, 2 for usage errors (argparse).
- Shutdown: SIGTERM or SIGINT sets a stop flag; the server stops accepting, open SSE streams end, the databases close, `eventhub stopped` is logged. In-memory rate limits and lockouts are lost on restart.
- Logs: one line per event, `<UTC time> <text>`: `eventhub up on 127.0.0.1:<port> (instance NAME)`, `eventhub stopped`, `error: ...`. The HTTP handler logs nothing (headers and tokens never reach a log); no request line, token or payload is logged. Token use is audited in `eventhub-auth.db` (`eventhub tokens audit`), not in the log.
- The daemon needs the same Python 3.12 venv as the CLI; the child of `start` runs `<same python> -m eventhub --home H --instance N --port P run`. Callers should run `<repo>/.venv/bin/eventhub` (what `EVENTHUB_BIN` overrides in the trading hand-off).
- `install.sh [--with-tests] [--python PATH] [--dry-run] [-h]` and `setup.sh [--home DIR] [--instance NAME] [--port N] [--non-interactive] [--watch SYMBOL]* [--token-file [PATH]] [--token-name NAME] [--start]`: see `docs/install.md`. `setup.sh` only calls the `eventhub` CLI; its token (default name `trading`, scopes `read,ack`, default file `<home>/secrets/eventhub.token`) is the consumer token of section 7. Publish tokens and event kinds are not created by `setup.sh`: use `eventhub tokens create NAME --ttl 30d --scopes publish --source SOURCE --file PATH` and `eventhub kinds add ...`. The shipped seed kinds are unchanged (the Analyst and Registrar kinds are not listed in this document, so none was seeded; the user adds them with `kinds add`).
