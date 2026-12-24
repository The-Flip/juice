"""Reading a monitor over SSH, robustly.

Each monitor is a Rockchip/BusyBox board running dropbear. airtap reads it with
the system `ssh` client over a **multiplexed** connection (OpenSSH
`ControlMaster`). This is chosen over a pure-Python SSH library because the
museum box already talks to these boards with OpenSSH (proven against their
dropbear), and because nothing in airtap's own test environment can reach the
boards to validate a library against them.

**Auth is by password.** These boards run on a read-only squashfs rootfs: `/root`
cannot be written, so an SSH key can never be installed in
`/root/.ssh/authorized_keys` (the only place their stock dropbear reads one), and
`/etc/default/dropbear` is read-only too. Key auth is therefore impossible — the
one credential that works is the password. dropbear only accepts a password on a
tty, so airtap opens **one persistent master connection per board** by driving
the password through a pty once (`ssh -M -N -f`); every per-minute read then
reuses that master's socket with `BatchMode` and pays no handshake and no auth.
A master that has died (device reboot, idle timeout) is detected and reopened.

Every read is bounded: `ConnectTimeout` and `ServerAlive*` cap a stuck network
at the ssh layer, and an outer `asyncio.wait_for` is the backstop. One slow or
dead board therefore cannot hold up the others — the collector reads them
concurrently.
"""

from __future__ import annotations

import asyncio
import logging
import os
import pty
import select
import signal
import time
from pathlib import Path

from airtap.config import DeviceSpec, Ssh

log = logging.getLogger(__name__)

# The sensor nodes, read live. Kept here next to the gather script they feed.
_NODES = {
    "T": "/sys/bus/i2c/devices/1-0044/temperature_shtv4_read",
    "P": "/sys/bus/i2c/devices/3-0012/pm_9500_read",
    "L": "/sys/bus/i2c/devices/1-0045/light_opt3004_read",
    "C": "/sys/bus/i2c/devices/1-0062/co2_scd40_read",
    "V": "/sys/bus/i2c/devices/1-0059/voc_sgp40_read",
}
_NOISE_FILE = "/data/etc/tmp/noise_level"
# Battery is a live power-supply node, not a database field: unlike co2/tvoc it
# has no retained per-metric table, and reading it live gives a 1-min value.
_BATTERY_FILE = "/sys/class/power_supply/battery/capacity"
_DB_PATH = "/userdata/etc/Snow2.db"
_DB_COPY = "/tmp/airtap-read.db"

# The calibrated 15-min series lives in per-metric tables that the board retains
# ~24 h regardless of cloud sync. We reconstruct one row by joining them on the
# shared timestamp, producing exactly airtap.readings.DB_COLUMNS then the
# timestamp — the pipe-separated shape the DB parser expects. (The device's
# `table_host_cache_data` is its pending-upload-to-cloud queue; it empties as
# soon as the device reaches the Qingping cloud, so it is deliberately unused.)
#
# The firmware writes all per-metric rows on one 15-min grid (verified aligned on
# all three boards: identical row counts and min/max timestamps), so the join is
# complete in practice. We drive from table_co2e_data (CO₂, a metric juice must
# not lose) and **LEFT** JOIN the rest, so if the firmware ever omits one
# sensor's row at a timestamp, that field comes back NULL (parsed to None) rather
# than dropping the whole minute's CO₂/tVOC — the parser already treats an absent
# field as None.
_DB_SELECT_COLS = "tp.value, h.value, c.value, p25.value, p10.value, v.value, ns.value, c.timestamp"
_DB_FROM_JOIN = (
    "table_co2e_data c "
    "LEFT JOIN table_temp_data tp USING(timestamp) "
    "LEFT JOIN table_humi_data h USING(timestamp) "
    "LEFT JOIN table_pm25_data p25 USING(timestamp) "
    "LEFT JOIN table_pm10_data p10 USING(timestamp) "
    "LEFT JOIN table_tvoc_data v USING(timestamp) "
    "LEFT JOIN table_noise_data ns USING(timestamp)"
)

# How long a master connection persists with no client. Comfortably longer than
# the poll cadence, so reads reuse it; short enough that a crashed airtap's
# master self-cleans rather than lingering.
_MASTER_PERSIST = "15m"
# ssh's own convention: 255 means ssh failed (transport/auth), any other
# non-zero is the remote command's own exit status.
_SSH_TRANSPORT_FAIL = 255


class SSHError(Exception):
    """A read over SSH failed (timeout, connection, or non-zero exit)."""


class _MasterDownError(Exception):
    """Internal: the multiplexed connection is gone; reopen it and retry once."""


def gather_script() -> str:
    """The remote shell that reads every sensor + the latest per-metric DB row.

    Prints one prefixed line per source (see `airtap.readings.parse_gather`); a
    node that can't be read just yields an empty value, not a failure, so one
    dead sensor never loses the whole reading. sqlite3's default column
    separator is `|`, which is what the DB= parser expects.
    """
    reads = "; ".join(f"{k}=$(cat {path} 2>/dev/null)" for k, path in _NODES.items())
    return (
        f"{reads}; "
        f"N=$(cat {_NOISE_FILE} 2>/dev/null); "
        f"B=$(cat {_BATTERY_FILE} 2>/dev/null); "
        f"cp {_DB_PATH} {_DB_COPY} 2>/dev/null; "
        # Capture sqlite3's own exit status (DRC) before `rm` overwrites $?. No
        # `| head -1`: LIMIT 1 already yields one line, and a pipe would hand back
        # head's status, hiding a failed query (missing table, bad copy) behind a
        # silent empty DB= and a NULL co2/tvoc minute. The parser reports DRC≠0.
        f'D=$(sqlite3 {_DB_COPY} "SELECT {_DB_SELECT_COLS} FROM {_DB_FROM_JOIN} '
        f'ORDER BY c.timestamp DESC LIMIT 1" 2>/dev/null); DRC=$?; '
        f"rm -f {_DB_COPY}; "
        r"printf 'SHT=%s\nPM=%s\nLIGHT=%s\nNOISE=%s\nBATT=%s\nCO2=%s\nVOC=%s\nDB=%s\nDBRC=%s\n' "
        r'"$T" "$P" "$L" "$N" "$B" "$C" "$V" "$D" "$DRC"'
    )


def backfill_script(since_unix: int) -> str:
    """Remote shell that dumps the per-metric rows since `since_unix` (one per line).

    Each line is the same pipe-separated shape as the gather's DB= value, so the
    collector reuses the DB parser. Used to recover the calibrated 15-min series
    after airtap (or the box) was offline — the board keeps ~24 h of the
    per-metric tables locally, whether or not it has reached the cloud.
    """
    # Keep the query's exit status across the cleanup `rm` (whose own success
    # would otherwise mask a failed copy/query as an empty — "zero rows" —
    # result). A successful query with no rows still exits 0.
    return (
        f"cp {_DB_PATH} {_DB_COPY} 2>/dev/null; "
        f'sqlite3 {_DB_COPY} "SELECT {_DB_SELECT_COLS} FROM {_DB_FROM_JOIN} '
        f'WHERE c.timestamp >= {int(since_unix)} ORDER BY c.timestamp"; rc=$?; '
        f"rm -f {_DB_COPY}; exit $rc"
    )


def master_argv(spec: DeviceSpec, ssh: Ssh, sock: Path, known_hosts: Path) -> list[str]:
    """The `ssh` argv that opens a backgrounded, password-authenticated master.

    `-M -N -f`: no remote command, authenticate (we feed the password over a
    pty), then fork to the background and hold the master open. The ControlPath
    is per-board (keyed on the MAC) so boards never serialize behind one socket.
    """
    return [
        "ssh",
        "-M",
        "-N",
        "-f",
        "-o",
        f"ControlPath={sock}",
        "-o",
        f"ControlPersist={_MASTER_PERSIST}",
        "-o",
        "StrictHostKeyChecking=accept-new",
        "-o",
        f"UserKnownHostsFile={known_hosts}",
        "-o",
        "PreferredAuthentications=password",
        "-o",
        "PubkeyAuthentication=no",
        "-o",
        "NumberOfPasswordPrompts=1",
        "-o",
        f"ConnectTimeout={ssh.connect_timeout}",
        "-o",
        "ServerAliveInterval=15",
        "-o",
        "ServerAliveCountMax=3",
        f"{ssh.user}@{spec.ip}",
    ]


def read_argv(spec: DeviceSpec, ssh: Ssh, sock: Path, remote_cmd: str) -> list[str]:
    """The `ssh` argv for a read that reuses the master socket (no auth, no prompt).

    `BatchMode=yes` guarantees it never blocks on a password: if the master is
    gone, ssh fails fast (exit 255) rather than trying to prompt, and the caller
    reopens the master and retries.
    """
    return [
        "ssh",
        "-o",
        "BatchMode=yes",
        "-o",
        "ControlMaster=no",
        "-o",
        f"ControlPath={sock}",
        "-o",
        f"ConnectTimeout={ssh.connect_timeout}",
        f"{ssh.user}@{spec.ip}",
        remote_cmd,
    ]


class Device:
    """A monitor: knows how to read itself over a password-authed SSH master."""

    def __init__(self, spec: DeviceSpec, ssh: Ssh, state_dir: Path) -> None:
        self.spec = spec
        self.ssh = ssh
        state_dir.mkdir(parents=True, exist_ok=True)
        self._known_hosts = state_dir / "known_hosts"
        self._known_hosts.touch(exist_ok=True)
        self._sock = state_dir / f"cm-{spec.mac}.sock"
        self._master_lock = asyncio.Lock()

    @property
    def mac(self) -> str:
        return self.spec.mac

    @property
    def name(self) -> str:
        return self.spec.name or self.spec.mac

    async def gather(self) -> str:
        """Read every sensor + the latest DB row. Raises SSHError on failure."""
        return await self._run(gather_script())

    async def backfill(self, since_unix: int) -> str:
        """Dump per-metric rows since `since_unix`. Raises SSHError on failure."""
        return await self._run(backfill_script(since_unix))

    async def _run(self, remote_cmd: str) -> str:
        if not await self._master_alive():
            await self._open_master()
        try:
            return await self._read(remote_cmd)
        except _MasterDownError:
            # The master died under us (reboot, idle); reopen once and retry.
            log.info("Air %s: master connection down; reopening", self.name)
            await self._open_master()
            try:
                return await self._read(remote_cmd)
            except _MasterDownError as exc:
                # Still down after a fresh master: this is a real failure, not an
                # internal signal. Surface it as SSHError so callers (gather,
                # backfill, `airtap probe`) see the documented exception type.
                raise SSHError(
                    f"{self.name}: transport still down after reopening the master: {exc}"
                ) from exc

    async def _read(self, remote_cmd: str) -> str:
        argv = read_argv(self.spec, self.ssh, self._sock, remote_cmd)
        rc, out, err = await self._subprocess(argv, self.ssh.command_timeout, remote_cmd)
        if rc == 0:
            return out
        if rc == _SSH_TRANSPORT_FAIL:
            raise _MasterDownError(err[:200])
        # A non-255 exit is the remote command's own status (e.g. the backfill
        # query failed): a real error, not a dead master.
        raise SSHError(f"{self.name}: remote command exit {rc}: {err[:200]}")

    async def _master_alive(self) -> bool:
        if not self._sock.exists():
            return False
        argv = [
            "ssh",
            "-O",
            "check",
            "-o",
            f"ControlPath={self._sock}",
            f"{self.ssh.user}@{self.spec.ip}",
        ]
        rc, _, _ = await self._subprocess(argv, self.ssh.connect_timeout, "control check")
        return rc == 0

    async def _open_master(self) -> None:
        async with self._master_lock:
            if await self._master_alive():
                return  # another task opened it while we waited
            if not self.ssh.password:
                raise SSHError(f"{self.name}: no ssh password configured; cannot open connection")
            # Clear any stale socket so `-M` does not refuse ("already exists").
            await self._close_master()
            argv = master_argv(self.spec, self.ssh, self._sock, self._known_hosts)
            ok = await asyncio.to_thread(
                _pty_run, argv, self.ssh.password, self.ssh.connect_timeout + 10.0
            )
            if not ok or not await self._master_alive():
                raise SSHError(f"{self.name}: could not open ssh master (password auth failed?)")

    async def _close_master(self) -> None:
        if self._sock.exists():
            argv = [
                "ssh",
                "-O",
                "exit",
                "-o",
                f"ControlPath={self._sock}",
                f"{self.ssh.user}@{self.spec.ip}",
            ]
            await self._subprocess(argv, self.ssh.connect_timeout, "control exit")
        try:
            self._sock.unlink()
        except OSError:
            pass

    async def close(self) -> None:
        """Tear the master down (shutdown)."""
        await self._close_master()

    async def _subprocess(self, argv: list[str], timeout: float, what: str) -> tuple[int, str, str]:
        """Run ssh, bounded; return (returncode, stdout, stderr). Reaps on cancel."""
        try:
            proc = await asyncio.create_subprocess_exec(
                *argv, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
            )
        except OSError as exc:
            raise SSHError(f"{self.name}: cannot launch ssh: {exc}") from exc
        try:
            out, err = await asyncio.wait_for(proc.communicate(), timeout=timeout)
        except TimeoutError as exc:
            # Cancelling communicate() does not stop the ssh child; kill and reap
            # it so a slow board's connection cannot outlive the failed read.
            await _terminate(proc)
            raise SSHError(f"{self.name}: {what} timed out after {timeout:.0f}s") from exc
        except asyncio.CancelledError:
            await _terminate(proc)
            raise
        return (
            proc.returncode if proc.returncode is not None else -1,
            out.decode("utf-8", "replace"),
            err.decode("utf-8", "replace").strip(),
        )


async def _terminate(proc: asyncio.subprocess.Process) -> None:
    """Kill a subprocess and reap it, so no ssh child is left running."""
    if proc.returncode is not None:
        return
    try:
        proc.kill()
    except ProcessLookupError:
        return
    try:
        await proc.wait()
    except Exception:  # noqa: BLE001, S110 - best-effort reap; nothing to do on failure
        pass


def _pty_run(argv: list[str], password: str, timeout: float) -> bool:
    """Run an ssh argv under a pty, typing `password` at the prompt; True on exit 0.

    dropbear only accepts a password on a tty, so the master-opening `ssh` is
    driven through a pty. Blocking — the caller runs it in a thread. Host-key
    checking is left to the argv (accept-new against the per-device known_hosts).
    """
    pid, fd = pty.fork()
    if pid == 0:  # child
        os.execvp("ssh", argv)  # noqa: S606 - fixed argv, no shell
        os._exit(127)
    sent = False
    status: int | None = None
    start = time.time()
    while time.time() - start < timeout:
        r, _, _ = select.select([fd], [], [], 1)
        if fd in r:
            try:
                data = os.read(fd, 4096)
            except OSError:
                break
            if data and not sent and b"assword" in data:
                os.write(fd, password.encode() + b"\n")
                sent = True
        done_pid, st = os.waitpid(pid, os.WNOHANG)
        if done_pid != 0:
            status = st
            break
    if status is None:  # timed out or EOF without reap — make sure it's gone
        try:
            os.kill(pid, signal.SIGKILL)
        except OSError:
            pass
        try:
            _, status = os.waitpid(pid, 0)
        except ChildProcessError:
            status = None
    try:
        os.close(fd)
    except OSError:
        pass
    return status is not None and os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0
