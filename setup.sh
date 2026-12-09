#!/usr/bin/env bash
# EventHub setup wizard: a guided, re-runnable wrapper over the `eventhub` CLI (.venv/bin/eventhub).
# Mechanism here, politics yours: no question has a default, an empty answer skips the step, and with no
# flags in --non-interactive mode nothing is changed. Never prints a token.
set -euo pipefail

usage() {
  cat <<'USAGE'
Usage: ./setup.sh [--home DIR] [--instance NAME] [--port N] [--non-interactive] [steps...]

Pass-through (default: the program's own default, EVENTHUB_HOME, else $FINDAEMON_HOME/eventhub, else ~/.eventhub):
  --home DIR  --instance NAME  --port N

  --non-interactive            ask nothing; do only the steps given by the flags below
Steps (each repeatable flag may be given several times):
  --watch SYMBOL               add this ticker or label to the watch list (the user's list; empty by default)
  --token-file [PATH]          create an API token (scopes read,ack: a consumer such as the trading system) and write
                               it to PATH (mode 600, never overwritten); without PATH: <home>/secrets/eventhub.token
  --token-name NAME            name of that token (default: trading)
  --start                      start the daemon and check /v1/health
  --register-mcp               print the `claude mcp add eventhub ...` command (read tools only; token file <home>/secrets/mcp.token)
  --register-mcp-run           also run it, if `claude` is on PATH
  -h, --help                   this text

Event kinds and publish tokens are not set here: see `eventhub kinds` and `eventhub tokens create NAME --ttl 30d --scopes publish --source NAME`.
USAGE
}

die() { echo "error: $*" >&2; exit 2; }

HOME_ARG=""; INSTANCE_ARG=""; PORT_ARG=""; NONINT=0
SYMS=(); TOKEN_FILE=""; TOKEN_DEFAULT=0; TOKEN_NAME="trading"
START=0; TOKEN_REQ=0; REG=0; REG_RUN=0
while [ $# -gt 0 ]; do
  case "$1" in
    --home) [ $# -ge 2 ] || die "--home needs a directory"; HOME_ARG="$2"; shift ;;
    --instance) [ $# -ge 2 ] || die "--instance needs a name"; INSTANCE_ARG="$2"; shift ;;
    --port) [ $# -ge 2 ] || die "--port needs a number"; PORT_ARG="$2"; shift ;;
    --non-interactive) NONINT=1 ;;
    --watch) [ $# -ge 2 ] || die "--watch needs a symbol"; SYMS+=("$2"); shift ;;
    --token-file)
      TOKEN_REQ=1
      if [ $# -ge 2 ] && [ "${2#-}" = "$2" ]; then TOKEN_FILE="$2"; shift; else TOKEN_DEFAULT=1; fi ;;
    --token-name) [ $# -ge 2 ] || die "--token-name needs a name"; TOKEN_NAME="$2"; shift ;;
    --start) START=1 ;;
    --register-mcp) REG=1 ;;
    --register-mcp-run) REG=1; REG_RUN=1 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "error: unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
  shift
done

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VENV="$ROOT/.venv"
EH_BIN="$VENV/bin/eventhub"
if [ ! -x "$EH_BIN" ]; then
  echo "error: $EH_BIN not found; run ./install.sh first" >&2
  exit 1
fi

G=()   # global CLI options, placed before the command
[ -n "$HOME_ARG" ] && G+=(--home "$HOME_ARG")
[ -n "$INSTANCE_ARG" ] && G+=(--instance "$INSTANCE_ARG")
[ -n "$PORT_ARG" ] && G+=(--port "$PORT_ARG")
eh() { "$EH_BIN" ${G[@]+"${G[@]}"} "$@"; }

# the home the program will use (for the default token path); resolved the way the program does
if [ -n "$HOME_ARG" ]; then H="$HOME_ARG"
elif [ -n "${EVENTHUB_HOME:-}" ]; then H="$EVENTHUB_HOME"
elif [ -n "${FINDAEMON_HOME:-}" ]; then H="$FINDAEMON_HOME/eventhub"
else H="$HOME/.eventhub"; fi
case "$H" in "~"*) H="$HOME${H#\~}" ;; esac
case "$H" in /*) ;; *) H="$PWD/$H" ;; esac
DEFAULT_TOKEN="$H/secrets/eventhub.token"

ask() {  # ask "prompt" -> REPLY (empty at EOF)
  local p="$1"
  printf '%s ' "$p" >&2
  REPLY=""
  read -r REPLY || true
  printf '\n' >&2 2>/dev/null || true
}
yes() { case "$1" in y|Y|yes|YES|Yes) return 0 ;; *) return 1 ;; esac; }

if [ "$NONINT" -eq 0 ]; then
  echo "EventHub setup. Every question may be left empty: an empty answer skips that step."
  echo "Nothing is chosen for you; shipped examples are shown only as examples."
  echo
  echo "--- shipped event kinds (example, not a recommendation) ---"
  eh kinds list || true
  echo
  ask "Tickers or labels to watch, separated by spaces (empty = skip):"
  for d in $REPLY; do SYMS+=("$d"); done
  ask "Token file for a consumer such as the trading system (a path; 'default' = $DEFAULT_TOKEN; empty = skip):"
  if [ "$REPLY" = "default" ]; then TOKEN_REQ=1; TOKEN_DEFAULT=1; elif [ -n "$REPLY" ]; then TOKEN_REQ=1; TOKEN_FILE="$REPLY"; fi
  ask "Start the daemon now? (y/N, empty = no):"; yes "$REPLY" && START=1
  ask "Print the command that registers the MCP server with Claude Code? (y/N):"; yes "$REPLY" && REG=1
  if [ "$REG" -eq 1 ]; then ask "Run that command too, if claude is installed? (y/N):"; yes "$REPLY" && REG_RUN=1; fi
fi
[ -z "$TOKEN_FILE" ] && TOKEN_FILE="$DEFAULT_TOKEN"   # only used when a token is requested
case "$TOKEN_FILE" in "~"*) TOKEN_FILE="$HOME${TOKEN_FILE#\~}" ;; esac

# ---- validate everything before changing anything -----------------------------------------------------------
SUBJECT_RE='^[A-Za-z0-9][A-Za-z0-9._=^/:-]{0,63}$'
TOKEN_NAME_RE='^[a-z0-9][a-z0-9_.-]{0,39}$'
INSTANCE_RE='^[a-z][a-z0-9_-]{0,19}$'
bad=0
fail() { echo "error: $*" >&2; bad=1; }
upper() { printf '%s' "$1" | tr '[:lower:]' '[:upper:]'; }

NSYM=(); for s in ${SYMS[@]+"${SYMS[@]}"}; do
  u="$(upper "$s")"
  [[ "$u" =~ $SUBJECT_RE ]] || { fail "symbol '$s' is not valid (letters, digits and . _ = ^ / : -, up to 64 characters, starting with a letter or digit)"; continue; }
  NSYM+=("$u"); done
[[ "$TOKEN_NAME" =~ $TOKEN_NAME_RE ]] || fail "token name '$TOKEN_NAME' is not valid (lowercase letters, digits, . - and _)"
if [ -n "$PORT_ARG" ] && { ! [[ "$PORT_ARG" =~ ^[0-9]+$ ]] || [ "${#PORT_ARG}" -gt 5 ] || [ "$PORT_ARG" -gt 65535 ]; }; then fail "--port must be a number from 0 to 65535"; fi
if [ -n "$INSTANCE_ARG" ] && ! [[ "$INSTANCE_ARG" =~ $INSTANCE_RE ]]; then fail "--instance '$INSTANCE_ARG' is not valid (a lowercase letter, then letters, digits, - or _; at most 20)"; fi
[ "$bad" -eq 0 ] || { echo "nothing was changed." >&2; exit 2; }

# ---- apply ---------------------------------------------------------------------------------------------------
changed=0
step() { echo "== $*"; changed=1; }
if [ ${#NSYM[@]} -gt 0 ]; then step "watch ${NSYM[*]}"; eh watch add "${NSYM[@]}"; fi

if [ "$TOKEN_REQ" -eq 1 ]; then
  step "token '$TOKEN_NAME'"
  if [ -e "$TOKEN_FILE" ]; then
    echo "skipped: $TOKEN_FILE already exists (never overwritten; remove it or use 'tokens rotate' to renew)"
  else
    eh tokens create "$TOKEN_NAME" --ttl 30d --scopes read,ack --file "$TOKEN_FILE"
  fi
fi

port_of() {  # the port this instance listens on, as the program resolves it
  EH_I="$INSTANCE_ARG" EH_P="$PORT_ARG" "$VENV/bin/python" -c '
import os, sys
from eventhub import config
p = os.environ.get("EH_P")
print(config.get_instance(os.environ.get("EH_I") or None, sys.argv[1] or None, int(p) if p else None).port)' "$HOME_ARG"
}
PORT="$(port_of 2>/dev/null || echo 8704)"

if [ "$START" -eq 1 ]; then
  step "start the daemon"
  eh start || { echo "error: the daemon did not start (if it already runs, 'eventhub stop' first)" >&2; exit 1; }
  if curl -fsS --noproxy '*' --max-time 5 "http://127.0.0.1:$PORT/v1/health" >/dev/null 2>&1; then
    echo "health: ok (http://127.0.0.1:$PORT/v1/health)"
  else
    echo "error: /v1/health did not answer on port $PORT" >&2; exit 1
  fi
fi

BIN_CMD="$EH_BIN"; [ ${#G[@]} -gt 0 ] && BIN_CMD="$EH_BIN ${G[*]}"
# the agent token is its own file (<home>/secrets/mcp.token, scope read), never the consumer token; it is not created here
MCP_TOKEN="$H/secrets/mcp.token"
MCP_ARGS=(${G[@]+"${G[@]}"} mcp)
if [ "$REG" -eq 1 ]; then
  step "register the MCP server"
  echo "command: claude mcp add eventhub -- $EH_BIN ${MCP_ARGS[*]}"
  if ! "$VENV/bin/python" -c 'import mcp' >/dev/null 2>&1; then echo "note: the mcp package is not installed in .venv (./install.sh without --no-mcp)"; fi
  if [ ! -e "$MCP_TOKEN" ]; then echo "note: $MCP_TOKEN does not exist yet; create it: $BIN_CMD tokens create mcp --ttl 30d --scopes read --file $MCP_TOKEN"; fi
  if [ "$REG_RUN" -eq 1 ]; then
    if command -v claude >/dev/null 2>&1; then claude mcp add eventhub -- "$EH_BIN" "${MCP_ARGS[@]}"
    else echo "claude is not on PATH; run the command above where it is installed"; fi
  fi
fi
[ "$changed" -eq 1 ] || echo "No step was selected: nothing was changed."
echo
echo "== summary"
eh status || true
if [ "$changed" -eq 1 ] || [ "$NONINT" -eq 0 ]; then eh kinds list || true; eh watch list || true; fi   # no flags: do not even create events.db
echo
echo "Next commands:"
echo "  run the daemon:   $BIN_CMD start        (stop: $BIN_CMD stop; foreground: $BIN_CMD run)"
echo "  register a kind:  $BIN_CMD kinds add NAME --keys a,b --sources SOURCE"
echo "  publish token:    $BIN_CMD tokens create NAME --ttl 30d --scopes publish --source SOURCE --file PATH"
echo "  agent token:      $BIN_CMD tokens create mcp --ttl 30d --scopes read --file $MCP_TOKEN"
echo "  send a message:   $BIN_CMD send TOPIC --text TEXT     (needs a cron/manual publish token)"
echo "  read events:      curl -H \"Authorization: Bearer \$TOKEN\" http://127.0.0.1:$PORT/v1/events"
echo "  re-run this wizard any time: ./setup.sh"
