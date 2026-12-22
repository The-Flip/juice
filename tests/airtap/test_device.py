"""The SSH layer's pure parts: the remote scripts and the ssh argv.

The live read against a real board can only run on the museum box; here we pin
the command shapes so a careless edit to a node path or an ssh option is caught.
"""

from __future__ import annotations

from pathlib import Path

from airtap.config import DeviceSpec, Ssh
from airtap.device import (
    _is_auth_failure,
    backfill_script,
    gather_script,
    install_key_command,
    ssh_argv,
)

SPEC = DeviceSpec(ip="192.168.2.72", mac="582D34717E82", name="workshop")


def test_gather_reads_every_node_and_prints_prefixed_block():
    s = gather_script()
    for node in (
        "temperature_shtv4_read",
        "pm_9500_read",
        "light_opt3004_read",
        "co2_scd40_read",
        "voc_sgp40_read",
        "/data/etc/tmp/noise_level",
    ):
        assert node in s
    # the prefixes the parser keys on
    for prefix in ("SHT=", "PM=", "LIGHT=", "NOISE=", "CO2=", "VOC=", "DB="):
        assert prefix in s
    # reads the latest host_cache row with the expected columns
    assert "table_host_cache_data" in s
    assert "temperature,humidity,co2,pm25,pm10,tvoc,noise,battery,timestamp" in s


def test_backfill_script_filters_by_timestamp():
    s = backfill_script(1797900000)
    assert "WHERE timestamp >= 1797900000" in s
    assert "ORDER BY timestamp" in s


def test_ssh_argv_is_key_only_and_multiplexed():
    argv = ssh_argv(SPEC, Ssh(key_path=Path("/k/id")), gather_script(), Path("/state/known_hosts"))
    assert argv[0] == "ssh"
    joined = " ".join(argv)
    assert "BatchMode=yes" in joined  # never prompts for a password
    assert "ControlMaster=auto" in joined and "ControlPersist=60" in joined
    # per-board control socket (keyed on MAC) so boards don't serialize
    assert "ControlPath=/state/cm-582D34717E82.sock" in joined
    assert "-i" in argv and "/k/id" in argv
    assert argv[-2] == "root@192.168.2.72"


def test_ssh_argv_without_key_omits_identity():
    argv = ssh_argv(SPEC, Ssh(key_path=None), "echo hi", Path("/s/known_hosts"))
    assert "-i" not in argv


def test_install_key_command_is_idempotent_and_safe():
    pub = "ssh-ed25519 AAAAC3Nz...xyz airtap@bumper"
    cmd = install_key_command(pub)
    assert "~/.ssh/authorized_keys" in cmd
    assert "grep -qF" in cmd  # don't append a key already present
    assert "chmod 700 ~/.ssh" in cmd and "chmod 600 ~/.ssh/authorized_keys" in cmd
    assert pub in cmd


def test_auth_failure_detection():
    assert _is_auth_failure("Permission denied (publickey).")
    assert _is_auth_failure("root@host: Permission denied")
    assert not _is_auth_failure("ssh: connect to host 1.2.3.4 port 22: Connection refused")
    assert not _is_auth_failure("")
