"""Instance layout, ports, homes and the environment overrides."""
import pytest

from eventhub import config
from eventhub.errors import ConfigError

pytestmark = pytest.mark.unit


def test_defaults_and_layout(tmp_path):
    inst = config.get_instance("paper", tmp_path)
    assert inst.events_db == tmp_path / "instances" / "paper" / "events.db"
    assert inst.auth_db == tmp_path / "instances" / "paper" / "eventhub-auth.db"   # never collides with another system's auth db
    assert inst.pidfile == tmp_path / "instances" / "paper" / "run" / "eventhub.pid"
    assert inst.logfile == tmp_path / "instances" / "paper" / "logs" / "eventhub.log"
    assert inst.secrets_dir == tmp_path / "secrets"
    assert inst.port == 8704 and config.get_instance("live", tmp_path).port == 8804
    assert config.get_instance(None, tmp_path).name == "default"


def test_default_home_is_dot_eventhub(monkeypatch, tmp_path):
    monkeypatch.delenv("EVENTHUB_HOME")
    monkeypatch.setenv("HOME", str(tmp_path))
    assert config.eventhub_home() == tmp_path / ".eventhub"


def test_empty_eventhub_home_counts_as_unset(monkeypatch, tmp_path):
    monkeypatch.setenv("EVENTHUB_HOME", "")
    monkeypatch.setenv("HOME", str(tmp_path))
    assert config.eventhub_home() == tmp_path / ".eventhub"


def test_findaemon_home_is_the_base_and_eventhub_home_wins(monkeypatch, tmp_path):
    monkeypatch.delenv("EVENTHUB_HOME")
    monkeypatch.setenv("FINDAEMON_HOME", str(tmp_path / "opt"))
    assert config.eventhub_home() == tmp_path / "opt" / "eventhub"
    monkeypatch.setenv("EVENTHUB_HOME", str(tmp_path / "own"))
    assert config.eventhub_home() == tmp_path / "own"


def test_homes_are_absolute(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("EVENTHUB_HOME", "rel/dir")
    assert config.eventhub_home().is_absolute()
    monkeypatch.delenv("EVENTHUB_HOME")
    monkeypatch.setenv("FINDAEMON_HOME", "rel/base")
    assert config.eventhub_home() == tmp_path / "rel" / "base" / "eventhub"


def test_env_and_flag_overrides(monkeypatch, tmp_path):
    monkeypatch.setenv("EVENTHUB_HOME", str(tmp_path / "h"))
    monkeypatch.setenv("EVENTHUB_INSTANCE", "live")
    monkeypatch.setenv("EVENTHUB_PORT", "9123")
    inst = config.get_instance()
    assert inst.home == tmp_path / "h" and inst.name == "live" and inst.port == 9123
    assert config.get_instance(port=9999).port == 9999
    monkeypatch.setenv("EVENTHUB_PORT", "x")
    with pytest.raises(ConfigError):
        config.get_instance().port


def test_bad_instance_name_is_refused(tmp_path):
    for bad in ("../evil", "Upper", "a b", "x" * 21, "-a"):
        with pytest.raises(ConfigError):
            config.get_instance(bad, tmp_path)
