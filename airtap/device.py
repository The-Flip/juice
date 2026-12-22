"""Reading a monitor over SSH, robustly.

Each monitor is a Rockchip/BusyBox board running dropbear. airtap reads it with
the system `ssh` client over a **multiplexed** connection (OpenSSH
`ControlMaster`): the first read opens a master connection that later reads
reuse, so per-minute reads don't pay a handshake, and a dead master is
transparently reopened. This is chosen over a pure-Python SSH library because
the museum box already talks to these boards with OpenSSH (proven against their
dropbear), and because nothing in airtap's own test environment can reach the
boards to validate a library against them.

**Auth is key-first, with a password self-heal.** Normal reads use key auth in
`BatchMode` (no password prompt possible). If key auth is refused — e.g. a
reboot wiped `authorized_keys` on a board whose rootfs doesn't persist it —
airtap logs in once with the configured password over a pty, re-installs the
public key, and retries. The password is the recovery credential, never the
steady-state one.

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
_DB_PATH = "/userdata/etc/Snow2.db"
_DB_COPY = "/tmp/airtap-read.db"
# host_cache columns, must match airtap.readings.DB_COLUMNS then the timestamp.
_DB_SELECT_COLS = "temperature,humidity,co2,pm25,pm10,tvoc,noise,battery,timestamp"


class SSHError(Exception):
    """A read over SSH failed (timeout, connection, or non-zero exit)."""


def gather_script() -> str:
    """The remote shell that reads every sensor + the latest database row.

    Prints one prefixed line per source (see `airtap.readings.parse_gather`); a
    node that can't be read just yields an empty value, not a failure, so one
    dead sensor never loses the whole reading. sqlite3's default column
    separator is `|`, which is what the DB= parser expects.
    """
    reads = "; ".join(f"{k}=$(cat {path} 2>/dev/null)" for k, path in _NODES.items())
    return (
        f"{reads}; "
        f"N=$(cat {_NOISE_FILE} 2>/dev/null); "
        f"cp {_DB_PATH} {_DB_COPY} 2>/dev/null; "
        f'D=$(sqlite3 {_DB_COPY} "SELECT {_DB_SELECT_COLS} FROM table_host_cache_data '
        f'ORDER BY timestamp DESC LIMIT 1" 2>/dev/null | head -1); '
        f"rm -f {_DB_COPY}; "
        r"printf 'SHT=%s\nPM=%s\nLIGHT=%s\nNOISE=%s\nCO2=%s\nVOC=%s\nDB=%s\n' "
        r'"$T" "$P" "$L" "$N" "$C" "$V" "$D"'
    )


def backfill_script(since_unix: int) -> str:
    """Remote shell that dumps the host_cache rows since `since_unix` (one per line).

    Each line is the same pipe-separated shape as the gather's DB= value, so the
    collector reuses the DB parser. Used to recover the calibrated 15-min series
    after airtap (or the box) was offline — the board keeps ~24 h locally.
    """
    # Keep the query's exit status across the cleanup `rm` (whose own success
    # would otherwise mask a failed copy/query as an empty — "zero rows" —
    # result). A successful query with no rows still exits 0.
    return (
        f"cp {_DB_PATH} {_DB_COPY} 2>/dev/null; "
        f'sqlite3 {_DB_COPY} "SELECT {_DB_SELECT_COLS} FROM table_host_cache_data '
        f'WHERE timestamp >= {int(since_unix)} ORDER BY timestamp"; rc=$?; '
        f"rm -f {_DB_COPY}; exit $rc"
    )


def ssh_argv(spec: DeviceSpec, ssh: Ssh, remote_cmd: str, known_hosts: Path) -> list[str]:
    """The `ssh` argv for a key-authenticated, multiplexed read of one board.

    The ControlPath is per-board (keyed on the MAC), so each board has its own
    master connection and they never serialize behind one socket.
    """
    sock = known_hosts.parent / f"cm-{spec.mac}.sock"
    argv = [
        "ssh",
        "-o",
        "BatchMode=yes",
        "-o",
        "PreferredAuthentications=publickey",
        "-o",
        "PubkeyAuthentication=yes",
        "-o",
        "StrictHostKeyChecking=accept-new",
        "-o",
        f"UserKnownHostsFile={known_hosts}",
        "-o",
        f"ConnectTimeout={ssh.connect_timeout}",
        "-o",
        "ServerAliveInterval=5",
        "-o",
        "ServerAliveCountMax=2",
        "-o",
        "ControlMaster=auto",
        "-o",
        f"ControlPath={sock}",
        "-o",
        "ControlPersist=60",
    ]
    if ssh.key_path:
        argv += ["-o", "IdentitiesOnly=yes", "-i", str(ssh.key_path)]
    argv += [f"{ssh.user}@{spec.ip}", remote_cmd]
    return argv


def install_key_command(public_key: str) -> str:
    """Remote shell that adds `public_key` to authorized_keys, idempotently.

    Written to the path dropbear reads now (`~/.ssh/authorized_keys`); on a board
    that doesn't persist it across a reboot, the self-heal simply re-runs this
    the next time key auth is refused.
    """
    key = public_key.strip().replace("'", "")  # defuse quoting; keys have no quotes
    return (
        "mkdir -p ~/.ssh && chmod 700 ~/.ssh && touch ~/.ssh/authorized_keys && "
        "chmod 600 ~/.ssh/authorized_keys && "
        f"(grep -qF '{key}' ~/.ssh/authorized_keys || echo '{key}' >> ~/.ssh/authorized_keys)"
    )


class Device:
    """A monitor: knows how to read itself over SSH, key-first with pw self-heal."""

    def __init__(self, spec: DeviceSpec, ssh: Ssh, state_dir: Path) -> None:
        self.spec = spec
        self.ssh = ssh
        self._known_hosts = state_dir / "known_hosts"
        state_dir.mkdir(parents=True, exist_ok=True)
        self._known_hosts.touch(exist_ok=True)

    @property
    def mac(self) -> str:
        return self.spec.mac

    @property
    def name(self) -> str:
        return self.spec.name or self.spec.mac

    async def gather(self) -> str:
        """Read every sensor + the latest DB row. Raises SSHError on failure."""
        return await self._run_with_heal(gather_script())

    async def backfill(self, since_unix: int) -> str:
        """Dump host_cache rows since `since_unix`. Raises SSHError on failure."""
        return await self._run_with_heal(backfill_script(since_unix))

    async def _run_with_heal(self, remote_cmd: str) -> str:
        try:
            return await self._run_key(remote_cmd)
        except _AuthError as exc:
            if not (self.ssh.key_path and self.ssh.password):
                raise SSHError(
                    f"{self.name}: key auth refused and no password to self-heal"
                ) from exc
            log.warning("Air %s: key auth refused; reinstalling key over password", self.name)
            await self._install_key()
            return await self._run_key(remote_cmd)

    async def _run_key(self, remote_cmd: str) -> str:
        argv = ssh_argv(self.spec, self.ssh, remote_cmd, self._known_hosts)
        try:
            proc = await asyncio.create_subprocess_exec(
                *argv, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
            )
        except OSError as exc:
            raise SSHError(f"{self.name}: cannot launch ssh: {exc}") from exc
        try:
            out, err = await asyncio.wait_for(proc.communicate(), timeout=self.ssh.command_timeout)
        except TimeoutError as exc:
            # Cancelling communicate() does not stop the ssh child; kill and reap
            # it so a slow board's connection cannot outlive the failed read.
            await _terminate(proc)
            raise SSHError(
                f"{self.name}: read timed out after {self.ssh.command_timeout:.0f}s"
            ) from exc
        except asyncio.CancelledError:
            await _terminate(proc)
            raise
        if proc.returncode == 0:
            return out.decode("utf-8", "replace")
        stderr = err.decode("utf-8", "replace").strip()
        if _is_auth_failure(stderr):
            raise _AuthError(stderr)
        raise SSHError(f"{self.name}: ssh exit {proc.returncode}: {stderr[:200]}")

    async def _install_key(self) -> None:
        pub = _public_key(self.ssh.key_path)
        ok = await asyncio.to_thread(
            _pty_password_run,
            self.spec.ip,
            self.ssh.user,
            self.ssh.password or "",
            install_key_command(pub),
            self.ssh.connect_timeout + 10,
            str(self._known_hosts),
        )
        if not ok:
            raise SSHError(f"{self.name}: password self-heal (key reinstall) failed")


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


class _AuthError(Exception):
    """Internal: key auth was refused, so the password self-heal should run."""


def _is_auth_failure(stderr: str) -> bool:
    s = stderr.lower()
    return "permission denied" in s or "publickey" in s or "authentication" in s


def _public_key(key_path: Path | None) -> str:
    """The public key text for a configured private key (`<key>.pub`)."""
    if not key_path:
        raise SSHError("no ssh key_path configured; cannot reinstall a key")
    pub = Path(f"{key_path}.pub")
    if not pub.is_file():
        raise SSHError(f"public key {pub} not found")
    return pub.read_text().strip()


def pty_password_argv(user: str, ip: str, remote_cmd: str, known_hosts: str) -> list[str]:
    """The `ssh` argv for the password-authenticated key-reinstall path.

    Host-key checking is on against `known_hosts` (see `_pty_password_run`).
    """
    return [
        "ssh",
        "-o",
        "StrictHostKeyChecking=yes",
        "-o",
        f"UserKnownHostsFile={known_hosts}",
        "-o",
        "PreferredAuthentications=password",
        "-o",
        "PubkeyAuthentication=no",
        "-o",
        "ConnectTimeout=10",
        "-o",
        "NumberOfPasswordPrompts=1",
        f"{user}@{ip}",
        remote_cmd,
    ]


def _pty_password_run(
    ip: str, user: str, password: str, remote_cmd: str, timeout: float, known_hosts: str
) -> bool:
    """Run one remote command over password SSH via a pty; return True on exit 0.

    dropbear only accepts a password on a tty, so this drives `ssh` under a pty
    and types the password when prompted. Blocking — the caller runs it in a
    thread. Used only for the rare key-reinstall path, never the per-minute read.

    Host-key checking stays **on** against the same `known_hosts` the key path
    recorded (the key attempt always runs first, so the host key is known): a
    LAN attacker impersonating the board must not be handed the root password.
    """
    argv = pty_password_argv(user, ip, remote_cmd, known_hosts)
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
