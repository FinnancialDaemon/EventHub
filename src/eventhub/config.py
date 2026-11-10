"""Where the hub keeps its files, and on which port it listens.

    EVENTHUB_HOME (default ~/.eventhub)            --home DIR overrides it
      FINDAEMON_HOME, when EVENTHUB_HOME is unset, is the base shared with the feeders: the home is <base>/eventhub
      secrets/                    token files (mode 600), outside any repo
      instances/<name>/           events.db, eventhub-auth.db, run/, logs/

An instance name separates data sets (`default`, `paper`, `live`). The auth file has its own name so it never collides
with another system's auth database. Ports: base 8700 (8800 for an instance named `live`) + 4; `--port` or EVENTHUB_PORT
overrides.
"""
import os
import re
from dataclasses import dataclass
from pathlib import Path

from eventhub.errors import ConfigError

DEFAULT_INSTANCE = "default"
NAME_RE = re.compile(r"^[a-z][a-z0-9_-]{0,19}\Z")
PORT_OFFSET = 4


def eventhub_home() -> Path:
    """EVENTHUB_HOME, else $FINDAEMON_HOME/eventhub, else ~/.eventhub (empty counts as unset); always absolute so daemons
    started from any directory agree."""
    raw = os.environ.get("EVENTHUB_HOME")
    if raw:
        return Path(raw).expanduser().absolute()
    base = os.environ.get("FINDAEMON_HOME")
    if base:
        return (Path(base).expanduser() / "eventhub").absolute()
    return (Path.home() / ".eventhub").absolute()


@dataclass(frozen=True)
class Instance:
    name: str
    home: Path
    port_override: int | None = None

    @property
    def root(self) -> Path: return self.home / "instances" / self.name
    @property
    def run_dir(self) -> Path: return self.root / "run"
    @property
    def logs_dir(self) -> Path: return self.root / "logs"
    @property
    def events_db(self) -> Path: return self.root / "events.db"
    @property
    def auth_db(self) -> Path: return self.root / "eventhub-auth.db"
    @property
    def secrets_dir(self) -> Path: return self.home / "secrets"
    @property
    def pidfile(self) -> Path: return self.run_dir / "eventhub.pid"
    @property
    def logfile(self) -> Path: return self.logs_dir / "eventhub.log"

    @property
    def port(self) -> int:
        if self.port_override is not None:
            return self.port_override
        env = os.environ.get("EVENTHUB_PORT", "").strip()
        if env:
            if not env.isdigit() or not 0 <= int(env) <= 65535:
                raise ConfigError(f"EVENTHUB_PORT must be a port number, got {env!r}")
            return int(env)
        return (8800 if self.name == "live" else 8700) + PORT_OFFSET


def get_instance(name: str | None = None, home: Path | str | None = None, port: int | None = None) -> Instance:
    name = name or os.environ.get("EVENTHUB_INSTANCE") or DEFAULT_INSTANCE
    if not NAME_RE.fullmatch(name):
        raise ConfigError("bad instance name: use a lowercase letter, then letters, digits, - or _ (max 20)")
    return Instance(name, Path(home).expanduser().absolute() if home else eventhub_home(), port)
