"""`eventhub send TOPIC ...`: one `message` event from the user's crontab or a script, through the publish route of the local hub.

The message is the user's, not outside text: `payload.origin = "user"`. The source (`cron` or `manual`) is bound to the token, not
chosen here: `--source` only picks the default token file `<home>/secrets/eventhub-<source>.token`. The token goes to
127.0.0.1 only (no URL option, no proxy, no redirect) and is never printed. One line of output.

Exit codes: 0 stored or duplicate, 1 refused (bad input, 401, 403, 422, 429, not stored), 3 hub unreachable after the retries.
(2 is usage, from argparse.) `send` does not spool: a missed minute is the cron's to retry or report.
"""
import json
import os
import re
import stat
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

from eventhub.auth import PREFIX
from eventhub.errors import EventHubError
from eventhub.store import CONTROL_RE, MAX_STR, STRICT_CONTROL_RE, SUBJECT_RE, TOPIC_RE

EXIT_OK, EXIT_REFUSED, EXIT_UNREACHABLE = 0, 1, 3
RETRY_SECONDS = 5
DEFAULT_RETRIES = 2
SOURCES = ("cron", "manual")
TIMEOUT = 10
TOKEN_RE = re.compile(rf"^{PREFIX}_[0-9a-f]{{16}}_[0-9a-f]{{64}}\Z")


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def _opener():
    return urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect)


def _read_token(path: Path) -> str:
    try:
        st = path.stat()
        if not stat.S_ISREG(st.st_mode):
            raise EventHubError(f"{path} is not a file")
        if st.st_mode & 0o077:
            raise EventHubError(f"{path} must be readable by its owner only (mode 600)")
        text = path.read_text().strip()
    except OSError:
        raise EventHubError(f"cannot read the token file {path}") from None
    if not TOKEN_RE.match(text):
        raise EventHubError(f"{path} does not hold an eventhub token")
    return text


def build_fact(topic, text, subject, ref, at, now: datetime) -> dict:
    if not TOPIC_RE.match(topic or ""):
        raise EventHubError("bad topic: a slug like premarket_review (lowercase letters, digits, _ . -, max 40)")
    if text is not None and (len(text) > MAX_STR or CONTROL_RE.search(text)):
        raise EventHubError(f"text must be at most {MAX_STR} characters, without control characters")
    if subject and not SUBJECT_RE.match(subject):
        raise EventHubError("bad subject: a ticker or short label")
    when = now.astimezone(timezone.utc)
    if ref is None:
        ref = f"{topic}@{when:%Y-%m-%dT%H:%MZ}"                    # one row per topic and minute
    if not ref or len(ref) > MAX_STR or STRICT_CONTROL_RE.search(ref):
        raise EventHubError(f"ref must be a non-empty string of at most {MAX_STR} characters")
    if at is not None:
        try:
            when = datetime.fromisoformat(at.replace("Z", "+00:00"))
        except ValueError:
            when = None
        if when is None or when.tzinfo is None:
            raise EventHubError("--at must be an ISO 8601 time with a zone (for example 2026-01-05T09:30:00-05:00)")
    payload = {"topic": topic, "origin": "user"}
    if text is not None:
        payload["text"] = text
    return {"kind": "message", "subject": subject or "", "ref": ref,
            "event_time": when.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"), "payload": payload}


def send_message(instance, args, clock, out, sleep=time.sleep) -> int:
    try:
        token_path = Path(args.token_file).expanduser() if args.token_file else instance.secrets_dir / f"eventhub-{args.source}.token"
        fact = build_fact(args.topic, args.text, args.subject, args.ref, args.at, clock.now())
        token = _read_token(token_path)
    except EventHubError as e:
        out(f"error: {e}")
        return EXIT_REFUSED
    request = urllib.request.Request(f"http://127.0.0.1:{instance.port}/v1/events", data=json.dumps(fact).encode(), method="POST",
                                     headers={"Content-Type": "application/json", "Authorization": f"Bearer {token}"})
    opener, attempts = _opener(), 1 + max(0, args.retries)
    for attempt in range(attempts):
        try:
            with opener.open(request, timeout=TIMEOUT) as r:
                status, body = r.status, r.read()
        except urllib.error.HTTPError as e:
            status, body = e.code, e.read()
        except (urllib.error.URLError, OSError):
            if attempt + 1 < attempts:
                sleep(RETRY_SECONDS)
            continue
        return _report(status, body, args.topic, out)
    out(f"error: the hub is not reachable at 127.0.0.1:{instance.port} (tried {attempts} times)")
    return EXIT_UNREACHABLE


def _report(status, body, topic, out) -> int:
    try:
        data = json.loads(body)
    except ValueError:
        data = {}
    if status == 200:
        if data.get("stored"):
            out(f"stored message {topic}")
            return EXIT_OK
        if data.get("duplicates"):
            out(f"duplicate message {topic} (already stored)")
            return EXIT_OK
        out(f"error: message {topic} was not stored (the hub's watch list filtered it)")
        return EXIT_REFUSED
    reason = data.get("reason") if isinstance(data, dict) and isinstance(data.get("reason"), str) else "refused"
    out(f"error: refused by the hub ({status}): {reason[:200]}")
    return EXIT_REFUSED
