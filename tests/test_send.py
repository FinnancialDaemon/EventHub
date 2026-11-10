"""`eventhub send`: messages from the user's crontab or scripts."""
import os
import socket

import pytest

from eventhub import cli as eh_cli

pytestmark = pytest.mark.unit


def token_file(hub, name="cron", token=None, mode=0o600, scopes=("publish",), source=None):
    token = token or hub.token(name, list(scopes), source=source or name)
    path = hub.inst.secrets_dir / f"eventhub-{name}.token"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(token + "\n")
    os.chmod(path, mode)
    return path, token


@pytest.fixture
def send(hub):
    hub.serve()
    sleeps = []

    def run(*argv, port=None):
        lines = []
        code = eh_cli.main(["--home", str(hub.inst.home), "--instance", "paper", "--port", str(port or hub.port), "send", *argv],
                           out=lines.append, clock=hub.clock, sleep=sleeps.append)
        return code, "\n".join(lines)
    run.sleeps = sleeps
    return run


def test_send_stores_a_message_with_origin_user_and_defaults(hub, send):
    token_file(hub)
    code, out = send("premarket_review", "--text", "hello there", "--subject", "nvda")
    assert code == 0 and out.startswith("stored") and "premarket_review" in out and len(out.splitlines()) == 1
    e = hub.store.list_events()[0]
    assert (e.source, e.kind, e.subject, e.ref) == ("cron", "message", "nvda", "premarket_review@2026-01-05T14:30Z")
    assert e.payload == {"topic": "premarket_review", "text": "hello there", "origin": "user"}
    assert e.event_time == "2026-01-05T14:30:00.000000+00:00"


def test_send_without_text_or_subject(hub, send):
    token_file(hub)
    assert send("pre_close")[0] == 0
    e = hub.store.list_events()[0]
    assert e.subject == "" and e.payload == {"topic": "pre_close", "origin": "user"}


def test_same_minute_or_same_ref_is_one_row_and_exit_0(hub, send):
    token_file(hub)
    assert send("t")[0] == 0
    code, out = send("t")
    assert code == 0 and out.startswith("duplicate")
    hub.clock.advance(minutes=1)
    assert send("t")[0] == 0
    assert send("t", "--ref", "daily-1")[0] == 0 and send("t", "--ref", "daily-1")[1].startswith("duplicate")
    assert len(hub.store.list_events()) == 3                                   # (ids may skip: an ignored duplicate uses one)


def test_at_sets_event_time_in_utc(hub, send):
    token_file(hub)
    assert send("t", "--at", "2026-01-05T09:30:00-05:00")[0] == 0
    assert hub.store.list_events()[0].event_time == "2026-01-05T14:30:00.000000+00:00"
    assert send("t", "--at", "2026-01-05T09:30:00", "--ref", "x")[0] == 1                      # a zone is required


@pytest.mark.parametrize("args", [("Bad Topic",), ("1abc",), ("",), ("a" * 41,), ("t", "--text", "x" * 513), ("t", "--text", "bad\x00"),
                                  ("t", "--subject", "a b"), ("t", "--ref", "x" * 513), ("t", "--ref", "")])
def test_bad_input_is_refused_before_sending(hub, send, args):
    token_file(hub)
    code, out = send(*args)
    assert code == 1 and hub.store.max_id() == 0 and "error" in out


def test_text_of_512_characters_is_accepted_and_newlines_allowed(hub, send):
    token_file(hub)
    assert send("t", "--text", "x" * 512)[0] == 0
    assert send("t", "--text", "line1\nline2", "--ref", "n")[0] == 0


def test_hub_refusals_exit_1(hub, send):
    path, tok = token_file(hub, "feed", source="newsfeeder")                                    # a feeder token: 403 for messages
    code, out = send("t", "--token-file", str(path))
    assert code == 1 and "403" in out and hub.store.max_id() == 0
    rpath, _ = token_file(hub, "rd", token=hub.token("rd", ["read"]))
    code, out = send("t", "--token-file", str(rpath))
    assert code == 1


def test_a_bad_or_missing_token_exits_1(hub, send):
    assert send("t")[0] == 1                                                                      # no default token file
    path, _ = token_file(hub, "cron", token="eh_" + "0" * 16 + "_" + "0" * 64)
    code, out = send("t", "--token-file", str(path))
    assert code == 1 and "401" in out
    bogus = hub.inst.secrets_dir / "bogus.token"
    bogus.write_text("not a token\n")
    os.chmod(bogus, 0o600)
    code, out = send("t", "--token-file", str(bogus))
    assert code == 1 and "not a token" not in out


def test_a_token_file_readable_by_others_is_refused(hub, send):
    path, token = token_file(hub, mode=0o644)
    code, out = send("t")
    assert code == 1 and "600" in out and token not in out and hub.store.max_id() == 0


def test_source_option_picks_the_default_token_file(hub, send):
    token_file(hub, "manual")
    assert send("t", "--source", "manual")[0] == 0
    assert hub.store.list_events()[0].source == "manual"


def test_unreachable_hub_retries_then_exits_3(hub, send):
    token_file(hub)
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    dead = s.getsockname()[1]
    s.close()
    code, out = send("t", "--retries", "2", port=dead)
    assert code == 3 and send.sleeps == [5, 5] and len(out.splitlines()) == 1
    send.sleeps.clear()
    assert send("t", "--retries", "0", port=dead)[0] == 3 and send.sleeps == []


def test_default_retries_is_two(hub, send):
    token_file(hub)
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    dead = s.getsockname()[1]
    s.close()
    assert send("t", port=dead)[0] == 3 and send.sleeps == [5, 5]


def test_unwatched_message_is_not_a_success(hub, send):
    token_file(hub)
    hub.store.set_kind("message", watch_filtered=True)                                           # the user made messages watch-filtered
    code, out = send("t")
    assert code == 1 and "not stored" in out


def test_the_token_is_never_printed(hub, send):
    path, token = token_file(hub)
    for argv in (("t",), ("t",), ("Bad Topic",), ("t", "--retries", "0")):
        code, out = send(*argv)
        assert token not in out and token.split("_", 2)[2] not in out


def test_send_usage_errors_exit_2(hub):
    with pytest.raises(SystemExit) as e:
        eh_cli.main(["send"], out=lambda t="": None)
    assert e.value.code == 2
    with pytest.raises(SystemExit) as e:
        eh_cli.main(["send", "t", "--source", "other"], out=lambda t="": None)
    assert e.value.code == 2


def test_send_talks_to_loopback_only(hub):
    import inspect
    from eventhub import send as send_mod
    src = inspect.getsource(send_mod)
    assert "127.0.0.1" in src and "--url" not in src and "ProxyHandler({})" in src
