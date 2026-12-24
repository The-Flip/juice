"""The SSH layer's pure parts: the remote scripts and the ssh argvs.

The live read against a real board can only run on the museum box; here we pin
the command shapes so a careless edit to a node path or an ssh option is caught.
These boards run a read-only rootfs, so auth is by **password** into a
multiplexed master — not a key (see airtap/device.py).
"""

from __future__ import annotations

from pathlib import Path

import pytest

from airtap.config import DeviceSpec, Ssh
from airtap.device import (
    Device,
    SSHError,
    _MasterDownError,
    backfill_script,
    gather_script,
    master_argv,
    read_argv,
)

SPEC = DeviceSpec(ip="192.168.2.72", mac="582D34717E82", name="workshop")
SSH = Ssh(user="root", password="rockchip", connect_timeout=10)
SOCK = Path("/state/cm-582D34717E82.sock")
KH = Path("/state/known_hosts")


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
    assert "/sys/class/power_supply/battery/capacity" in s
    for prefix in ("SHT=", "PM=", "LIGHT=", "NOISE=", "BATT=", "CO2=", "VOC=", "DB=", "DBRC="):
        assert prefix in s
    # The DB query's own exit status is captured (not masked by a `head` pipe),
    # so a failed per-metric read surfaces instead of a silent NULL minute.
    assert "DRC=$?" in s
    assert "| head -1" not in s
    # co2/tvoc and the calibration reference come from the retained per-metric
    # tables, joined on timestamp — never the volatile host_cache queue.
    assert "table_host_cache_data" not in s
    for table in (
        "table_co2e_data",
        "table_tvoc_data",
        "table_temp_data",
        "table_humi_data",
        "table_pm25_data",
        "table_pm10_data",
        "table_noise_data",
    ):
        assert table in s
    # Driven from co2e with LEFT joins, so a missing sensor row at a timestamp
    # yields a NULL field, not a dropped minute's CO₂/tVOC.
    assert "LEFT JOIN" in s


def test_backfill_script_filters_by_timestamp():
    s = backfill_script(1797900000)
    assert "WHERE c.timestamp >= 1797900000" in s
    assert "ORDER BY c.timestamp" in s
    assert "table_host_cache_data" not in s


def test_backfill_script_preserves_query_exit_status():
    # The cleanup rm must not mask a failed copy/query as an empty result.
    s = backfill_script(1797900000)
    assert "rc=$?" in s
    assert s.strip().endswith("exit $rc")
    assert "rm -f" in s and s.index("rm -f") < s.index("exit $rc")


def test_master_argv_opens_a_password_multiplexed_master():
    argv = master_argv(SPEC, SSH, SOCK, KH)
    assert argv[0] == "ssh"
    joined = " ".join(argv)
    # backgrounded master, no remote command
    assert "-M" in argv and "-N" in argv and "-f" in argv
    # password only — key auth is impossible on these read-only-rootfs boards
    assert "PreferredAuthentications=password" in joined
    assert "PubkeyAuthentication=no" in joined
    assert "-i" not in argv  # no identity/key
    # per-board control socket, persisted; host key recorded on first connect
    assert "ControlPath=/state/cm-582D34717E82.sock" in joined
    assert "ControlPersist=15m" in joined
    assert "StrictHostKeyChecking=accept-new" in joined
    assert "UserKnownHostsFile=/state/known_hosts" in joined
    assert argv[-1] == "root@192.168.2.72"  # no remote command


def test_read_argv_reuses_the_master_without_auth():
    argv = read_argv(SPEC, SSH, SOCK, "echo hi")
    joined = " ".join(argv)
    # never blocks on a password; fails fast (255) if the master is gone
    assert "BatchMode=yes" in joined
    assert "ControlMaster=no" in joined
    assert "ControlPath=/state/cm-582D34717E82.sock" in joined
    assert argv[-2] == "root@192.168.2.72"
    assert argv[-1] == "echo hi"


async def test_run_retries_once_then_converts_a_dead_master_to_ssherror(tmp_path):
    # If the master is still down after one reopen+retry, _run must surface
    # SSHError (the documented type `gather`/`backfill`/`probe` expect), not let
    # the internal _MasterDownError escape.
    dev = Device(SPEC, SSH, tmp_path)
    reads = 0

    async def never_alive() -> bool:
        return False

    async def reopen() -> None:
        return None

    async def always_down(_cmd: str) -> str:
        nonlocal reads
        reads += 1
        raise _MasterDownError("transport down")

    dev._master_alive = never_alive  # type: ignore[method-assign]
    dev._open_master = reopen  # type: ignore[method-assign]
    dev._read = always_down  # type: ignore[method-assign]

    with pytest.raises(SSHError):
        await dev.gather()
    assert reads == 2  # the initial read and exactly one retry
