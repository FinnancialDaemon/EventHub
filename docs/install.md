# Install and setup

Two scripts at the repo root, copied from DataFeeder's conventions. Both are plain bash, safe to re-run, and never use sudo or the system Python's pip.

## install.sh

    ./install.sh [--no-mcp] [--with-tests] [--python PATH] [--dry-run] [-h]

| Flag | Effect |
|---|---|
| `--no-mcp` | skip `requirements-mcp.lock` and the `[mcp]` extra (the agent tools) |
| `--with-tests` | also install the `[test]` extra (pytest) |
| `--python PATH` | use this Python 3.12 instead of `python3.12` from PATH |
| `--dry-run` | print the steps, change nothing |

DataFeeder's `--with-postgres` does not exist here: the hub is SQLite only. `--no-mcp` is identical to DataFeeder's.

Steps: find Python 3.12 (otherwise an error with the install hint: `brew install python@3.12` on macOS,
`sudo apt install python3.12 python3.12-venv` on Debian/Ubuntu, which you run yourself); create `.venv` if absent
(an existing one is kept); `pip install -r requirements.lock`, then `-r requirements-mcp.lock` (unless `--no-mcp`); `pip install -e .` (with `[mcp]` and/or `[test]` as chosen); `pip check`.
It ends by printing what it did, what it left alone and the next step, `./setup.sh`. Re-running reinstalls the pinned
versions (no change when they match) and keeps `.venv`.

It never: creates or touches the data home (`~/.eventhub`), registers a kind, creates a token, starts a daemon, opens the
network beyond pip's package downloads.

## setup.sh

A re-runnable wizard over `.venv/bin/eventhub`. Run it bare for the interactive mode: it shows the shipped example kinds
labelled "example, not a recommendation", then asks each question with a plain prompt. **Nothing has a default; an empty
answer skips the step.** Input is validated before anything is changed; one bad answer rejects the run with a message and
no partial change.

    ./setup.sh [--home DIR] [--instance NAME] [--port N] --non-interactive [steps]

`--home`, `--instance`, `--port` are passed to every CLI call (default: the program's own: `EVENTHUB_HOME`, else
`$FINDAEMON_HOME/eventhub`, else `~/.eventhub`). With `--non-interactive` nothing is asked and only the flagged steps run
(no flags: nothing changes, not even `events.db` is created).

| Step flag (repeatable ones marked *) | CLI call |
|---|---|
| `--watch SYMBOL` * | `watch add SYMBOL` (upper-cased; letters, digits and `. _ = ^ / : -`, at most 64) |
| `--token-file [PATH]`, `--token-name NAME` | `tokens create NAME --ttl 30d --scopes read,ack --file PATH`; name default `trading`, path default `<home>/secrets/eventhub.token`; an existing file is never overwritten (the step is skipped with a message) |
| `--start` | `start`, then checks `GET /v1/health` |
| `--register-mcp` / `--register-mcp-run` | prints `claude mcp add eventhub -- <abs>/.venv/bin/eventhub [--home .. --instance ..] mcp`; the `-run` form also executes it when `claude` is on PATH. The command has no `--token-file`: the server reads `<home>/secrets/mcp.token` (scope `read`), which the wizard does not create (it prints the `eventhub tokens create mcp --ttl 30d --scopes read --file ...` command when the file is missing); the consumer token is never reused for agents |

Not offered: `--collect-once` (the hub fetches nothing), `--publish-token`, cron or manual message tokens (the person creates them at the CLI). Event kinds and publish tokens
are the user's and are made with the CLI: `eventhub kinds add NAME --keys a,b --sources SOURCE`,
`eventhub tokens create NAME --ttl 30d --scopes publish --source SOURCE --file PATH`.

The token is written to its file (mode 600) and never printed. The wizard ends with `eventhub status`, the kind registry
and the watch list, and the exact commands to run the daemon.

## Daemon

`eventhub start` (background; log in `<home>/instances/<name>/logs/eventhub.log`), `eventhub stop`, `eventhub status`,
`eventhub run` (foreground). Port 8704 (8804 for `live`), loopback only. Full contract: `docs/eventhub.md` section 13.

## Uninstall

Delete `.venv` (and the repo if you like) and the data home (`~/.eventhub`, or your `--home`). Nothing else is installed.

## Tests

`tests/test_install_setup.py` runs both scripts offline in temp dirs with a fake HOME: `install.sh` against a stub
Python (no real pip), `setup.sh` against the real CLI and a temp home; one test starts and stops a daemon on a free
loopback port.
