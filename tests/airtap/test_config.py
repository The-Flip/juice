"""Config loading: TOML, environment overrides, precedence and validation."""

from __future__ import annotations

import pytest

from airtap.config import Config, ConfigError, load

SAMPLE = """
[airtap]
id = "bumper-air"
buffer_path = "/data/airtap/buffer.db"
poll_seconds = 60
retention_days = 30

[uplink]
url = "https://juice.example/api/v2/air/ingest"
enabled = true

[ssh]
user = "root"
connect_timeout = 10

[[device]]
ip = "192.168.2.72"
mac = "582d34717e82"
name = "workshop"

[[device]]
ip = "192.168.2.83"
mac = "582D34717F1C"
name = "front"
"""


def _write(tmp_path, text):
    p = tmp_path / "airtap.toml"
    p.write_text(text)
    return p


def test_defaults_without_a_file(tmp_path, monkeypatch):
    monkeypatch.delenv("AIRTAP_CONFIG", raising=False)
    monkeypatch.chdir(tmp_path)
    cfg = load()
    assert isinstance(cfg, Config)
    assert cfg.id == "airtap" and cfg.poll_seconds == 60.0
    assert cfg.devices == ()
    assert cfg.uplink.active is False  # no URL


def test_loads_file(tmp_path):
    cfg = load(_write(tmp_path, SAMPLE))
    assert cfg.id == "bumper-air"
    assert len(cfg.devices) == 2
    assert cfg.devices[0].name == "workshop"
    # MAC is upper-cased for a stable key.
    assert cfg.devices[0].mac == "582D34717E82"
    assert cfg.uplink.active is True


def test_env_overrides_file(tmp_path, monkeypatch):
    monkeypatch.setenv("AIR_UPLINK_URL", "https://override/ingest")
    monkeypatch.setenv("AIR_UPLINK_TOKEN", "secret-token")
    monkeypatch.setenv("AIR_SSH_PASSWORD", "rockchip")
    cfg = load(_write(tmp_path, SAMPLE))
    assert cfg.uplink.url == "https://override/ingest"
    assert cfg.uplink.token == "secret-token"
    assert cfg.ssh.password == "rockchip"


def test_unknown_table_rejected(tmp_path):
    with pytest.raises(ConfigError, match="unknown config table"):
        load(_write(tmp_path, "[bogus]\nx = 1\n"))


def test_unknown_key_rejected(tmp_path):
    with pytest.raises(ConfigError, match="retention_dayz"):
        load(_write(tmp_path, "[airtap]\nretention_dayz = 5\n"))


def test_duplicate_device_mac_rejected(tmp_path):
    text = '[[device]]\nip = "1.1.1.1"\nmac = "AA"\n[[device]]\nip = "2.2.2.2"\nmac = "aa"\n'
    with pytest.raises(ConfigError, match="duplicate"):
        load(_write(tmp_path, text))


def test_device_needs_ip_and_mac(tmp_path):
    with pytest.raises(ConfigError, match="needs both ip and mac"):
        load(_write(tmp_path, '[[device]]\nip = "1.1.1.1"\nmac = ""\n'))


def test_missing_explicit_path_rejected(tmp_path):
    # A chosen file that does not exist must not fall through to defaults.
    with pytest.raises(ConfigError, match="config file not found"):
        load(tmp_path / "nope.toml")


def test_missing_env_path_rejected(tmp_path, monkeypatch):
    monkeypatch.setenv("AIRTAP_CONFIG", str(tmp_path / "nope.toml"))
    with pytest.raises(ConfigError, match="config file not found"):
        load()


@pytest.mark.parametrize("bad", [0, -1, 20_001])
def test_batch_rows_out_of_range_rejected(tmp_path, bad):
    with pytest.raises(ConfigError, match="batch_rows"):
        load(_write(tmp_path, f"[uplink]\nbatch_rows = {bad}\n"))


def test_negative_retention_rejected(tmp_path):
    with pytest.raises(ConfigError, match="retention_days"):
        load(_write(tmp_path, "[airtap]\nretention_days = -1\n"))


def test_zero_retention_allowed(tmp_path):
    # 0 disables pruning; it is valid.
    assert load(_write(tmp_path, "[airtap]\nretention_days = 0\n")).retention_days == 0
