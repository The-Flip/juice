"""Configuration: a TOML file plus environment overrides.

Mirrors `tap.config` deliberately — airtap also has a device roster, so it needs
a file, and the same rule holds: **secrets live in the environment**, not the
file (a secret in a config file is a secret in a backup). The uplink token and
the SSH password are read from the file if present but normally come from the
environment.

Precedence: environment > TOML > compiled default. Search path, first hit wins:
`$AIRTAP_CONFIG`, `./airtap.toml`, `/etc/airtap/airtap.toml`.
"""

from __future__ import annotations

import os
import tomllib
from dataclasses import dataclass, field
from pathlib import Path

CONFIG_ENV = "AIRTAP_CONFIG"
DEFAULT_CONFIG_PATHS = (Path("airtap.toml"), Path("/etc/airtap/airtap.toml"))

DEFAULT_POLL_SECONDS = 60.0
DEFAULT_RETENTION_DAYS = 30
DEFAULT_BACKFILL_HOURS = 24
DEFAULT_CONNECT_TIMEOUT = 10
DEFAULT_COMMAND_TIMEOUT = 15.0
DEFAULT_UPLINK_TIMEOUT = 20.0
DEFAULT_UPLINK_BATCH = 500
# juice's /api/v2/air/ingest rejects a batch larger than this (keep in step).
INGEST_MAX_ROWS = 20_000

_KNOWN_TABLES = {
    "airtap": {
        "id",
        "buffer_path",
        "poll_seconds",
        "retention_days",
        "backfill_hours",
        "log_level",
        "log_dir",
        "log_retention_days",
    },
    "uplink": {"url", "token", "enabled", "timeout_seconds", "batch_rows"},
    "ssh": {"user", "key_path", "password", "connect_timeout", "command_timeout"},
}
_KNOWN_ARRAYS = {"device": {"ip", "mac", "name"}}


class ConfigError(Exception):
    """A malformed or unusable configuration; fatal at startup."""


@dataclass(frozen=True, slots=True)
class DeviceSpec:
    ip: str
    mac: str
    name: str


@dataclass(frozen=True, slots=True)
class Uplink:
    url: str | None = None
    token: str | None = None
    enabled: bool = True
    timeout_seconds: float = DEFAULT_UPLINK_TIMEOUT
    batch_rows: int = DEFAULT_UPLINK_BATCH

    @property
    def active(self) -> bool:
        """True when airtap should actually ship (enabled and a URL is set)."""
        return self.enabled and bool(self.url)


@dataclass(frozen=True, slots=True)
class Ssh:
    user: str = "root"
    key_path: Path | None = None
    password: str | None = None
    connect_timeout: int = DEFAULT_CONNECT_TIMEOUT
    command_timeout: float = DEFAULT_COMMAND_TIMEOUT


@dataclass(frozen=True, slots=True)
class Config:
    id: str = "airtap"
    buffer_path: Path = Path("/data/airtap/buffer.db")
    poll_seconds: float = DEFAULT_POLL_SECONDS
    retention_days: int = DEFAULT_RETENTION_DAYS
    backfill_hours: int = DEFAULT_BACKFILL_HOURS
    log_level: str = "INFO"
    log_dir: Path | None = None
    log_retention_days: int = 365
    uplink: Uplink = field(default_factory=Uplink)
    ssh: Ssh = field(default_factory=Ssh)
    devices: tuple[DeviceSpec, ...] = ()


def _check_schema(data: dict) -> None:
    for table, keys in data.items():
        if table in _KNOWN_ARRAYS:
            if not isinstance(keys, list):
                raise ConfigError(f"[[{table}]] must be an array of tables")
            for entry in keys:
                unknown = set(entry) - _KNOWN_ARRAYS[table]
                if unknown:
                    raise ConfigError(
                        f"unknown key(s) in [[{table}]]: {', '.join(sorted(unknown))}"
                    )
            continue
        if table not in _KNOWN_TABLES:
            raise ConfigError(f"unknown config table [{table}]")
        unknown = set(keys) - _KNOWN_TABLES[table]
        if unknown:
            raise ConfigError(f"unknown key(s) in [{table}]: {', '.join(sorted(unknown))}")


def _config_path(explicit: str | Path | None) -> Path | None:
    # An explicitly chosen file (--config or $AIRTAP_CONFIG) that does not exist
    # is fatal: falling through to the defaults would start with an empty device
    # roster and an inactive uplink, which looks healthy but collects nothing.
    for selector in (explicit, os.environ.get(CONFIG_ENV)):
        if selector:
            candidate = Path(selector)
            if not candidate.is_file():
                raise ConfigError(f"config file not found: {selector}")
            return candidate
    for candidate in DEFAULT_CONFIG_PATHS:
        if candidate.is_file():
            return candidate
    return None


def load(path: str | Path | None = None) -> Config:
    """Read the config file (if any) and apply environment overrides."""
    data: dict = {}
    found = _config_path(path)
    if found:
        with found.open("rb") as fh:
            data = tomllib.load(fh)
        _check_schema(data)

    base = data.get("airtap", {})
    up = data.get("uplink", {})
    sh = data.get("ssh", {})

    devices = tuple(
        DeviceSpec(ip=str(d["ip"]), mac=str(d["mac"]).upper(), name=str(d.get("name", "")))
        for d in data.get("device", [])
    )
    _check_devices(devices)

    key = os.environ.get("AIR_SSH_KEY") or sh.get("key_path")
    batch_rows = int(up.get("batch_rows", DEFAULT_UPLINK_BATCH))
    # 1..INGEST_MAX_ROWS: 0 ships nothing (an empty unsent() every flush), and a
    # value above juice's per-request cap would have the server reject any full
    # batch, leaving it pending and blocking everything behind it.
    if not 1 <= batch_rows <= INGEST_MAX_ROWS:
        raise ConfigError(f"[uplink].batch_rows must be 1..{INGEST_MAX_ROWS} (got {batch_rows})")
    uplink = Uplink(
        url=os.environ.get("AIR_UPLINK_URL") or up.get("url"),
        token=os.environ.get("AIR_UPLINK_TOKEN") or up.get("token"),
        enabled=bool(up.get("enabled", True)),
        timeout_seconds=float(up.get("timeout_seconds", DEFAULT_UPLINK_TIMEOUT)),
        batch_rows=batch_rows,
    )
    retention_days = int(base.get("retention_days", DEFAULT_RETENTION_DAYS))
    # Negative days would put Buffer.prune's cutoff in the future and delete
    # recent rows, unsent ones included. 0 disables pruning.
    if retention_days < 0:
        raise ConfigError(f"[airtap].retention_days must be >= 0 (got {retention_days})")
    ssh = Ssh(
        user=str(sh.get("user", "root")),
        key_path=Path(key) if key else None,
        password=os.environ.get("AIR_SSH_PASSWORD") or sh.get("password"),
        connect_timeout=int(sh.get("connect_timeout", DEFAULT_CONNECT_TIMEOUT)),
        command_timeout=float(sh.get("command_timeout", DEFAULT_COMMAND_TIMEOUT)),
    )
    log_dir = os.environ.get("AIRTAP_LOG_DIR") or base.get("log_dir")
    return Config(
        id=str(base.get("id", "airtap")),
        buffer_path=Path(base.get("buffer_path", "/data/airtap/buffer.db")),
        poll_seconds=float(base.get("poll_seconds", DEFAULT_POLL_SECONDS)),
        retention_days=retention_days,
        backfill_hours=int(base.get("backfill_hours", DEFAULT_BACKFILL_HOURS)),
        log_level=str(os.environ.get("AIRTAP_LOG_LEVEL") or base.get("log_level", "INFO")).upper(),
        log_dir=Path(log_dir) if log_dir else None,
        log_retention_days=int(base.get("log_retention_days", 365)),
        uplink=uplink,
        ssh=ssh,
        devices=devices,
    )


def _check_devices(devices: tuple[DeviceSpec, ...]) -> None:
    seen: set[str] = set()
    for d in devices:
        if not d.ip or not d.mac:
            raise ConfigError(f"[[device]] needs both ip and mac (got ip={d.ip!r}, mac={d.mac!r})")
        if d.mac in seen:
            raise ConfigError(f"duplicate [[device]] mac {d.mac}")
        seen.add(d.mac)
