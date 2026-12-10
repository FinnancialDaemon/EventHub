"""`eventhub kinds ...`, `eventhub watch ...`, and the registry check on `tokens create --source`."""
import pytest

from eventhub import cli as eh_cli
from eventhub.auth import AuthStore
from eventhub.clock import FakeClock
from eventhub.config import get_instance
from eventhub.errors import AuthError
from eventhub.store import EventStore

pytestmark = pytest.mark.unit


@pytest.fixture
def inst(temp_home):
    return get_instance("paper", temp_home)


@pytest.fixture
def cli(inst):
    clock = FakeClock()

    def run(*argv):
        lines = []
        code = eh_cli.main(["--home", str(inst.home), "--instance", inst.name, *argv], out=lines.append, clock=clock)
        return code, "\n".join(lines)
    return run


# ---- kinds -----------------------------------------------------------------------------------------------------
def test_kinds_list_shows_seeds_labelled_as_examples(cli, inst):
    code, out = cli("kinds", "list")
    assert code == 0 and len(out.splitlines()) == 6
    for name in ("news_item", "filing", "bar", "split", "source_stale", "message"):
        assert name in out
    assert out.count("example, not a recommendation") == 6
    assert "keys=item_id,source,url,time_estimated" in out and "sources=newsfeeder,datafeeder" in out
    assert (inst.events_db.stat().st_mode & 0o777) == 0o600


def test_kinds_add_disable_enable(cli):
    code, out = cli("kinds", "add", "thesis_filed", "--keys", "thesis_id,horizon", "--sources", "registrar", "--note", "mine")
    assert code == 0
    listing = cli("kinds", "list")[1]
    assert "thesis_filed" in listing and "mine" in listing and "active" in listing
    assert cli("kinds", "disable", "thesis_filed")[0] == 0
    assert "disabled" in [l for l in cli("kinds", "list")[1].splitlines() if "thesis_filed" in l][0]
    assert cli("kinds", "enable", "thesis_filed")[0] == 0
    assert cli("kinds", "disable", "nope")[0] == 1


def test_kinds_add_watch_filtered_flag_and_refusals(cli):
    assert cli("kinds", "add", "k1", "--keys", "a", "--sources", "x", "--watch-filtered")[0] == 0
    assert "watch_filtered" in [l for l in cli("kinds", "list")[1].splitlines() if l.startswith("k1")][0]
    assert cli("kinds", "add", "k1", "--keys", "a", "--sources", "x")[0] == 1            # exists
    assert cli("kinds", "add", "k2", "--keys", "text", "--sources", "x")[0] == 1         # free text reserved


def test_kinds_add_requires_sources():
    with pytest.raises(SystemExit) as e:
        eh_cli.main(["kinds", "add", "k", "--keys", "a"], out=lambda t="": None)
    assert e.value.code == 2


# ---- watch -----------------------------------------------------------------------------------------------------
def test_watch_add_list_remove(cli):
    assert cli("watch", "add", "nvda", "SOXX", "--kinds", "news_item,bar", "--note", "semis")[0] == 0
    code, out = cli("watch", "list")
    assert code == 0 and "NVDA" in out and "SOXX" in out and "kinds=news_item,bar" in out and "semis" in out
    assert cli("watch", "disable", "NVDA")[0] == 0
    assert "disabled" in [l for l in cli("watch", "list")[1].splitlines() if l.startswith("NVDA")][0]
    assert cli("watch", "enable", "NVDA")[0] == 0
    assert cli("watch", "remove", "SOXX")[0] == 0
    assert "SOXX" not in cli("watch", "list")[1]
    assert cli("watch", "remove", "SOXX")[0] == 1
    assert cli("watch", "add", "bad subject")[0] == 1
    assert cli("watch", "add", "NVDA", "--kinds", "nope")[0] == 1


def test_watch_list_all_kinds_wording(cli):
    cli("watch", "add", "NVDA")
    assert "kinds=all" in cli("watch", "list")[1]


def test_empty_lists_print_nothing_but_succeed(cli):
    assert cli("watch", "list") == (0, "")


# ---- tokens --source against the registry (carry-forward from step 1) -------------------------------------------
def test_publish_token_source_must_name_a_registered_kind(cli):
    code, out = cli("tokens", "create", "p", "--ttl", "30d", "--scopes", "publish", "--source", "stranger")
    assert code == 1 and "registered kind" in out
    assert "p " not in cli("tokens", "list")[1]
    assert cli("tokens", "create", "p", "--ttl", "30d", "--scopes", "publish", "--source", "newsfeeder")[0] == 0
    assert cli("tokens", "create", "c", "--ttl", "30d", "--scopes", "publish", "--source", "cron")[0] == 0


def test_a_newly_registered_source_can_then_get_a_token(cli):
    assert cli("tokens", "create", "r", "--ttl", "30d", "--scopes", "publish", "--source", "registrar")[0] == 1
    cli("kinds", "add", "thesis_filed", "--keys", "thesis_id", "--sources", "registrar")
    assert cli("tokens", "create", "r", "--ttl", "30d", "--scopes", "publish", "--source", "registrar")[0] == 0


def test_refused_source_is_audited_and_writes_no_file(cli, inst):
    path = inst.home / "secrets" / "p.token"
    assert cli("tokens", "create", "p", "--ttl", "30d", "--scopes", "publish", "--source", "stranger", "--file", str(path))[0] == 1
    assert not path.exists()
    assert "registered kind" in cli("tokens", "audit", "--failed")[1]


def test_read_tokens_need_no_registry_and_do_not_create_events_db(cli, inst):
    assert cli("tokens", "create", "w", "--ttl", "30d", "--scopes", "read,ack")[0] == 0
    assert not inst.events_db.exists()


def test_auth_store_checks_known_sources_when_given(tmp_path):
    a = AuthStore(tmp_path / "a.db", FakeClock())
    with pytest.raises(AuthError, match="registered kind"):
        a.create("p", ["publish"], ttl="30d", source="x", known_sources={"cron"})
    a.create("p", ["publish"], ttl="30d", source="cron", known_sources={"cron"})
    a.create("r", ["read"], ttl="30d", known_sources=set())                            # not a publish token: unaffected


# ---- step 2 follow-ups ------------------------------------------------------------------------------------------
def line(cli, name):
    return [l for l in cli("kinds", "list")[1].splitlines() if l.startswith(name)][0]


def test_kinds_set_changes_a_seed(cli):
    code, out = cli("kinds", "set", "news_item", "--keys", "item_id,url", "--sources", "newsfeeder,other", "--note", "mine",
                    "--no-watch-filtered")
    assert code == 0
    row = line(cli, "news_item")
    assert "keys=item_id,url " in row and "sources=newsfeeder,other" in row and "always_stored" in row and "mine" in row
    assert cli("kinds", "set", "news_item", "--watch-filtered")[0] == 0 and "watch_filtered" in line(cli, "news_item")


def test_kinds_set_refusals(cli):
    assert cli("kinds", "set", "nope", "--note", "x")[0] == 1
    assert cli("kinds", "set", "bar", "--keys", "text")[0] == 1
    assert cli("kinds", "set", "bar", "--sources", "BAD")[0] == 1
    assert cli("kinds", "set", "bar")[0] == 1                                  # nothing to change
    assert "keys=ts,timeframe" in line(cli, "bar")


def test_kinds_set_is_in_the_history(cli, inst):
    cli("kinds", "set", "bar", "--note", "n")
    store = EventStore(inst.events_db, FakeClock())
    assert store.history()[-1].action == "kind_set"
    store.close()


def test_changing_sources_does_not_revoke_existing_tokens(cli, inst):
    token = cli("tokens", "create", "nf", "--ttl", "30d", "--scopes", "publish", "--source", "newsfeeder")[1].splitlines()[0]
    assert cli("kinds", "set", "news_item", "--sources", "other")[0] == 0
    cli("kinds", "set", "filing", "--sources", "other")
    auth = AuthStore(inst.auth_db, FakeClock())
    assert auth.verify(token, "publish").source == "newsfeeder"
    auth.close()
    assert " active " in [l for l in cli("tokens", "list")[1].splitlines() if l.startswith("nf")][0]


def test_a_disabled_kinds_sources_still_count_for_new_tokens(cli):
    cli("kinds", "disable", "bar")
    assert cli("tokens", "create", "df", "--ttl", "30d", "--scopes", "publish", "--source", "datafeeder")[0] == 0


def test_watch_multi_subject_is_all_or_nothing_in_the_cli(cli):
    cli("watch", "add", "NVDA", "SOXX")
    for verb in ("remove", "disable", "enable"):
        code, out = cli("watch", verb, "NVDA", "NOPE")
        assert code == 1 and "NOPE" in out
    listing = cli("watch", "list")[1]
    assert "NVDA" in listing and "SOXX" in listing and "disabled" not in listing
    assert cli("watch", "disable", "NVDA", "SOXX")[0] == 0 and listing != cli("watch", "list")[1]


def test_publish_token_creation_creates_events_db(cli, inst):
    assert not inst.events_db.exists()
    cli("tokens", "create", "c", "--ttl", "30d", "--scopes", "publish", "--source", "cron")
    assert inst.events_db.exists()                                              # accepted by the user (2026-11-10)


def test_kinds_add_for_a_subjectless_kind_needs_no_subject_declaration(cli, inst):
    assert cli("kinds", "add", "filing_ingested", "--keys", "filing_id,form", "--sources", "registrar")[0] == 0
    store = EventStore(inst.events_db, FakeClock())
    f = {"kind": "filing_ingested", "ref": "a1", "event_time": "2026-01-05T14:00:00Z", "payload": {"filing_id": "a1"}}
    assert store.publish("registrar", f).status == "stored" and store.publish("registrar", f).status == "duplicate"
    store.close()
