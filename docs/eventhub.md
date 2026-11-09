# EventHub: design (2026-11-09)

One append-only table of events, pushed to whoever needs to wake up.

Status: **design, nothing built; open decisions closed 2026-11-09 (section 9).** Decided with the user on 2026-11-09 (conversation: event log -> alerts table -> shared table with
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
GET  /v1/health                                                          no token      status, version, per-source last_publish_at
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
  choice (max 90d, rotate with `--grace`). Create it with `eventhub tokens create cron --scopes publish --source cron --file ...`. A cron token can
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
| Lifetime | default 30d, **maximum 90d**; `rotate` keeps id and scopes, restarts expiry, optional `--grace` up to 1d |
| Audit | every create, verify, rotate, revoke and every API call (endpoint template + status); never a secret or a body; failed attempts included |
| Limits | 120 requests/min per token (publish tokens 600/min); 10 failed attempts per address per minute -> 429 for the rest of the minute; 403 is not a failed attempt |
| Errors | `401 unauthenticated`, `403 forbidden`, `429 rate_limited`/`too_many_failures`; no exception text, path or SQL to clients |
| Creation | **only at the local CLI** on the machine (file mode 600 is the gate); no admin passphrase, no network route to create or change a token, no MCP tool that touches tokens |

```
eventhub tokens create NAME [--scopes read,ack] [--source SOURCE] [--ttl 30d] [--file PATH]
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
  the feeders plus the consumer token for trading, created under the same shared-name convention.
- `auth.py` is a copy of the feeders' (they already keep one each by design: "standalone, import nothing"), adapted for prefix, scopes and
  `--source`. Tests are copied with it (create/verify/rotate/revoke/audit, expiry, grace, scope refusal, no secret in any output).

## 8. MCP and skill (agents)

`eventhub mcp` (stdio, optional `mcp` extra, token from `<home>/secrets/mcp.token` like the feeders): **read tools only**, one per GET route:
`list_events`, `get_kinds`, `get_watch`, `get_health`. The stream and `ack` are not tools (waking and cursors are the waker's job). A test
requires a tool or a written reason for each REST route. No tool publishes (so **an agent cannot inject a message**; only the person's crontab or
CLI can), acks, edits the registry or the watch list, or handles tokens. Injected messages come back labelled `origin: user`. Skill
`skills/eventhub/SKILL.md`: how an agent should read events (ids point to the source component; fetch the item through that component's own
quarantined path).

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

1. `eventhub` package: `config`, `clock`, `errors`, `auth` (copied and adapted) + `tokens` CLI + tests. First, because it fixes the conventions.
2. `store` (schema, kind registry with seeds, dedupe, watch list, cursors) + `kinds` and `watch` CLIs + tests.
3. `api` (publish, list, cursor, kinds, watch, health, rate limits, audit) + SSE stream with server-side filters + catch-up tests. `eventhub send`
   (messages, exit codes, idempotent `ref`) and its tests belong here, since it only needs the publish route.
4. `daemon`, `bin/trading events` hand-off (in `agentic_trading`), `procctl` start/stop/status, `doctor` check, ports, `install.sh`/`setup.sh`, InfraSetup update, pointer in `architecture_overview.md`.
5. MCP server + skill. Agents read with `list_events`, `get_kinds`, `get_watch`, `get_health`; no publish, ack or token tool; injected messages come back labelled `origin: user`.
6. Publisher side: event sink + outbox in DataFeeder (bars, split, stale), then NewsFeeder (news items, filings). Each in its own repo, with its own tests and CLAUDE.md update.
7. `platform/eventclient.py` (in `agentic_trading`) and the waker (belongs to the Analyst design). The Registrar (`~/FinnancialDaemon/Registrar`) registers its own kinds when it is built.

## 12. Not verified

Nothing here has run. Not checked: the exact insertion points in the feeders' write paths (where the fact can join the item's transaction on
SQLite and on Postgres), SSE behaviour through the stdlib server under the feeders' thread model, whether the name EventHub collides with an
existing project (Azure has a product called Event Hubs), and which home the feeders really use today.
