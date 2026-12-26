"""The local buffer: day-partitioned SQLite, written from a single thread.

**Why day files.** The requirement is a ~30-day rolling window at full 1 Hz —
roughly 4M rows a day. The hard part is not writing them, it is *expiring* them.
A single-file store makes retention a `DELETE` of a third of a billion rows, and
neither SQLite nor DuckDB gives that back as free disk without rewriting the
whole file. One file per UTC day makes retention `os.unlink`: constant time,
complete reclamation, and it still works on a file too corrupt to open, because
the expiry decision is made from the filename.

**Why SQLite.** It is a crash-safe append log with a query engine already
attached. WAL rolls back to the last commit, so the worst case is losing the
in-flight second — there is no torn-record recovery to write. It is in the
standard library, which matters for a daemon whose job is to survive. And the
columns are integers in the units the device reports, which SQLite varint-encodes:
a zero costs one byte, where a float watt would cost eight.

**Why a thread.** juice's `Store` calls DuckDB straight from the event loop, so
a slow write stalls the recorder and the web server together. Here every
database call is handed to a `ThreadPoolExecutor(max_workers=1)`. One worker
means one thread, which means one connection per file touched by exactly one
thread, which means no locking anywhere. The pollers never wait for a disk.
"""

from __future__ import annotations

import asyncio
import logging
import sqlite3
import time
import uuid
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from tap.device import Sweep
from tap.errors import EXIT_INTERNAL, FatalError
from tap.health import BufferHealth
from tap.logmod import RateLimited

log = logging.getLogger(__name__)
_overflow_log = RateLimited(log)

# ~5s of sweeps for a 12-device fleet. If the disk is stalled longer than that,
# dropping the oldest is the correct answer and the counter makes it visible.
QUEUE_MAXSIZE = 600
# Rows per read batch handed to the uplink.
DEFAULT_READ_LIMIT = 5000
# How far into the UTC day expired day files are dropped: 1 or 2 AM in Chicago,
# with the museum closed. Files still roll at midnight UTC, which is early
# evening there with the machines on, so for these hours there is one extra.
PRUNE_AT = timedelta(hours=7)

# A host with no RTC can boot before NTP syncs and stamp readings in 1970, which
# would then be faithfully uploaded and permanently poison the server's history.
# Refuse anything implausibly old. Any date before this project existed will do;
# the point is to reject an unsynced clock, not to be precise.
CLOCK_FLOOR = datetime(2025, 1, 1, tzinfo=UTC)
# And symmetrically: a clock that has jumped *forward* would otherwise write a
# day file dated years ahead. That file never expires (retention works on the
# filename) and, under any timestamp-ordered cursor, would strand everything
# written after it. A few minutes of slack absorbs ordinary clock skew.
CLOCK_CEILING_SLACK = timedelta(minutes=5)
# An outlet unseen for this long, measured from the buffer's newest observation,
# leaves the roster that is sent. Seven days matches the server's own idea of
# a stale outlet; a holiday closure is shorter, and the server never unassigns
# on absence anyway (its roster projection is additive), so nothing is lost by
# forgetting early and re-learning on the next sweep.
ROSTER_MAX_AGE = timedelta(days=7)

_SCHEMA_DAY = """
-- Plug identity, interned per day file. `(device_id, child_id)` is 82 characters
-- of hex on real hardware, and writing it on every row cost 110 bytes/row
-- measured — 456 MB/day and 13.7 GB for a 30-day buffer at 48 metered outlets.
-- Interned it is ~26. The table is per *file*, not in meta.sqlite, so a day file
-- still reads on its own: retention stays an unlink, and an archived day needs
-- nothing else to interpret it.
CREATE TABLE IF NOT EXISTS plugs (
    plug      INTEGER PRIMARY KEY,
    device_id TEXT    NOT NULL,
    child_id  TEXT    NOT NULL,      -- '' for a single-outlet device
    UNIQUE (device_id, child_id)
);
CREATE TABLE IF NOT EXISTS readings (
    seq        INTEGER PRIMARY KEY,   -- assigned globally by the writer; IS the cursor
    ts_ms      INTEGER NOT NULL,      -- epoch milliseconds, UTC
    plug       INTEGER NOT NULL REFERENCES plugs(plug),
    relay_on   INTEGER NOT NULL,
    power_mw   INTEGER,
    voltage_mv INTEGER,
    current_ma INTEGER,
    energy_wh  INTEGER
);
-- No secondary index. We only ever append, so seq is already ts order, which is
-- the only order anything reads in. An index on ts would cost disk and buy
-- nothing.
"""

_SCHEMA_META = """
CREATE TABLE IF NOT EXISTS cursor_state (
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL
);
-- The alias roster. Aliases deliberately do not ride on every reading row (the
-- server would re-upsert a plug per row), so they live here and travel in their
-- own message. Rows are never deleted; `last_seen` is what ages an outlet out
-- of the roster that is *sent* (`ROSTER_MAX_AGE`), so a replaced strip stops
-- riding in every frame and the digest can notice it has gone.
--
-- `has_emeter` and `device_alias` are device-wide, repeated per outlet rather
-- than normalised into a second table: the roster is read whole, written whole,
-- and never joined, so a table to avoid duplicating one flag and one string
-- would cost more than it saves.
CREATE TABLE IF NOT EXISTS devices (
    device_id    TEXT    NOT NULL,
    child_id     TEXT    NOT NULL,
    alias        TEXT    NOT NULL DEFAULT '',
    has_emeter   INTEGER NOT NULL DEFAULT 1,
    device_alias TEXT    NOT NULL DEFAULT '',
    last_seen    INTEGER NOT NULL,
    PRIMARY KEY (device_id, child_id)
);
-- Why a hole is a hole. Without this, a reading lost to an offline device and a
-- reading lost to a full queue are both just "fewer rows", and nobody can tell
-- a gap in the data from an absence of data.
CREATE TABLE IF NOT EXISTS gaps (
    device_id TEXT    NOT NULL,
    from_ms   INTEGER NOT NULL,
    to_ms     INTEGER,
    reason    TEXT    NOT NULL,
    PRIMARY KEY (device_id, from_ms, reason)
);
-- What a full scan of each day file found, so a start need not repeat it. A row
-- is believed only while `max_seq` is still the file's own: every write moves it.
CREATE TABLE IF NOT EXISTS day_stats (
    day       TEXT    PRIMARY KEY,
    rows      INTEGER NOT NULL,
    oldest_ms INTEGER NOT NULL,
    newest_ms INTEGER NOT NULL,
    max_seq   INTEGER NOT NULL
);
"""


# Width of the zero-padded cursor. Lexical order equals numeric order only below
# 10**18; at ~4M rows/day that is some two billion years away.
CURSOR_WIDTH = 18


# Where the sequence high-water mark lives. In meta.sqlite, which prune never
# touches, precisely so it survives the day files it describes.
_SEQ_KEY = "seq_high_water"
# Identifies this buffer's sequence space. Minted once, when meta.sqlite is
# created, and never again. Cursors are only meaningful within one of these: a
# replaced volume restarts numbering, so a server that deduplicated on sequence
# alone would silently discard the new rows. Sent in `hello` so it can tell.
_BUFFER_ID_KEY = "buffer_id"


def make_cursor(seq: int) -> str:
    """A cursor is the global sequence number, zero-padded so string order is seq order.

    Deliberately *not* scoped to a day file. An earlier design keyed the cursor
    on `YYYYMMDD:<rowid>`, which loses rows twice over: a sweep that starts at
    23:59:59.9 commits into yesterday's file after a faster device has already
    pushed the cursor into today, and a single future-dated row (an RTC glitch —
    the same failure class CLOCK_FLOOR guards) creates a file that sorts after
    everything, so every subsequent correct row is skipped forever.

    A sequence assigned at commit time by the single writer thread has neither
    problem: it is monotonic in *insertion* order, so nothing can ever be
    written behind the cursor, whatever its timestamp says.
    """
    return f"{seq:0{CURSOR_WIDTH}d}"


def parse_cursor(cursor: str) -> int:
    """Parse a cursor, or raise ValueError. Callers validate before trusting input."""
    return int(cursor)


def _day_of(ts_ms: int) -> str:
    return datetime.fromtimestamp(ts_ms / 1000, UTC).strftime("%Y%m%d")


@dataclass(frozen=True, slots=True)
class Row:
    """One buffered outlet reading, as it goes over the wire."""

    seq: int
    ts_ms: int
    device_id: str
    child_id: str
    relay_on: bool
    power_mw: int | None
    voltage_mv: int | None
    current_ma: int | None
    energy_wh: int | None

    def as_wire(self) -> list:
        """Positional, because at 5000 rows a batch the keys cost more than the data."""
        return [
            self.ts_ms,
            self.device_id,
            self.child_id,
            1 if self.relay_on else 0,
            self.power_mw,
            self.voltage_mv,
            self.current_ma,
            self.energy_wh,
        ]


class Buffer:
    """Durable local storage for readings, plus the cursor the uplink tails."""

    def __init__(
        self,
        directory: Path,
        *,
        retention_days: int = 30,
        health: BufferHealth | None = None,
        queue_maxsize: int = QUEUE_MAXSIZE,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._dir = Path(directory)
        self._clock = clock
        self._retention_days = retention_days
        self._health = health if health is not None else BufferHealth()
        self._health.retention_days = retention_days
        self._queue: asyncio.Queue[Sweep] = asyncio.Queue(maxsize=queue_maxsize)
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="tap-buffer")
        self._conns: dict[str, sqlite3.Connection] = {}
        self._meta: sqlite3.Connection | None = None
        self._closed = False
        # (device_id, child_id) -> (outlet alias, has_emeter, device alias)
        self._pending_devices: dict[tuple[str, str], tuple[str, bool, str, int]] = {}
        # (device_id, child_id) -> (label, ms) for a label tap wrote itself, until
        # a sweep taken after it is committed: one taken before it read the old
        # label, and must not write that back. Writer thread only.
        self._relabelled: dict[tuple[str, str], tuple[str, int]] = {}
        # Assigned by the single writer thread, so it is monotonic by
        # construction. Derived on open from the day files *and* a high-water
        # mark kept in meta.sqlite: the files are pruned and the meta database
        # is not, so `MAX(seq)` alone would restart at 1 after the last day file
        # expired — below a cursor the server still holds, which strands every
        # subsequent row silently.
        self._next_seq = 1
        # Row counts per day file, maintained incrementally. SQLite has no
        # stored row count, so COUNT(*) is a full scan; doing that for every day
        # file after every commit would saturate the writer thread long before
        # the buffer reached its design size.
        self._day_rows: dict[str, int] = {}
        # Highest seq per day file, so a read can skip files entirely below the
        # cursor instead of paying a LIMIT query against every one of them.
        self._day_max_seq: dict[str, int] = {}
        # Plug identity interned per day file: day -> {(device_id, child_id): plug}.
        # Loaded when the file is opened and appended to as new plugs appear, so
        # the write path never queries to resolve one. Only the writer thread
        # touches it, which is what makes an unlocked dict safe here.
        self._day_plugs: dict[str, dict[tuple[str, str], int]] = {}
        # Oldest and newest reading per day file, so that dropping one leaves the
        # range of the rest known without reading them.
        self._day_span: dict[str, tuple[int, int]] = {}

    # ---- lifecycle ----------------------------------------------------------

    async def open(self) -> None:
        await self._run(self._open_sync)
        await self.prune()
        await self._run(self._load_day_stats)
        # Published now, not after the first commit: a tap restarted with no
        # device answering would otherwise show `newest_cursor: null` on the
        # status page -- exactly when an operator rolling back needs it.
        await self.refresh_stats()

    def _open_sync(self) -> None:
        try:
            self._dir.mkdir(parents=True, exist_ok=True)
            probe = self._dir / ".writable"
            probe.write_text("")
            probe.unlink()
        except OSError as e:
            raise FatalError(
                f"buffer directory {self._dir} is not writable: {e}", EXIT_INTERNAL
            ) from None
        self._meta = self._connect(self._dir / "meta.sqlite", _SCHEMA_META)
        self._migrate_meta()
        self._ensure_buffer_id()

    def _migrate_meta(self) -> None:
        """Add roster columns an older buffer's `devices` table predates.

        `CREATE TABLE IF NOT EXISTS` leaves an existing table alone, so a buffer
        written before these columns existed keeps the old shape and every read of
        them fails. The alternative -- dropping the table -- would throw away the
        aliases, and those are what drive machine assignment on the server.

        Defaults match the schema, and are the safe error in both cases: an outlet
        assumed metered shows up in the energy charts (the server filters on it, so
        a wrong FALSE would make it vanish), and an empty device alias leaves the
        server's existing strip name untouched.
        """
        if self._meta is None:  # pragma: no cover - _open_sync always sets it
            return
        have = {r[1] for r in self._meta.execute("PRAGMA table_info(devices)")}
        if not have:  # pragma: no cover - the schema above just created it
            return
        for column, ddl in (
            ("has_emeter", "INTEGER NOT NULL DEFAULT 1"),
            ("device_alias", "TEXT NOT NULL DEFAULT ''"),
        ):
            if column not in have:
                log.info("buffer: adding devices.%s to an existing roster", column)
                try:
                    self._meta.execute(f"ALTER TABLE devices ADD COLUMN {column} {ddl}")  # noqa: S608
                except sqlite3.OperationalError as e:
                    # The check and the ALTER are not one transaction, so a second
                    # opener (`tap probe` beside a running tap, say) can win the
                    # race and this raises "duplicate column". The column is
                    # there either way; a restart sees it. Exit cleanly rather
                    # than traceback through the supervisor.
                    if "duplicate column" in str(e).lower():
                        log.info("buffer: devices.%s was added concurrently", column)
                        continue
                    raise FatalError(f"buffer roster migration failed: {e}", EXIT_INTERNAL) from e

    def _ensure_buffer_id(self) -> None:
        if self._meta is None:  # pragma: no cover - _open_sync always sets it
            return
        row = self._meta.execute(
            "SELECT v FROM cursor_state WHERE k = ?", (_BUFFER_ID_KEY,)
        ).fetchone()
        if row is None:
            self._meta.execute(
                "INSERT INTO cursor_state (k, v) VALUES (?, ?)",
                (_BUFFER_ID_KEY, uuid.uuid4().hex),
            )

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        await self._run(self._close_sync)
        self._executor.shutdown(wait=True)

    def _close_sync(self) -> None:
        self._save_day_stats()
        for conn in self._conns.values():
            conn.close()
        self._conns.clear()
        if self._meta is not None:
            self._meta.close()
            self._meta = None

    def _connect(self, path: Path, schema: str) -> sqlite3.Connection:
        conn = sqlite3.connect(path, isolation_level=None)
        conn.execute("PRAGMA journal_mode=WAL")
        # fsync at checkpoint, not per commit. A crash can lose the last second
        # of readings; a lost second is not worth an fsync every second on flash
        # that has to survive a month of this.
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA page_size=8192")
        conn.execute("PRAGMA wal_autocheckpoint=4000")  # ~32MB
        conn.executescript(schema)
        return conn

    def _day_conn(self, day: str) -> sqlite3.Connection:
        """Open (or reuse) a day file.

        A corrupt file *inside* the retention window is fatal rather than a
        traceback: the supervisor restarts and the operator gets an exit code
        and a message naming the file. Outside the window it never gets here,
        because retention is decided from the filename alone.
        """
        conn = self._conns.get(day)
        if conn is None:
            path = self._dir / f"{day}.sqlite"
            try:
                conn = self._connect(path, _SCHEMA_DAY)
            except sqlite3.DatabaseError as e:
                raise FatalError(
                    f"buffer day file {path} is unusable ({e}); move or delete it to recover",
                    EXIT_INTERNAL,
                ) from e
            self._conns[day] = conn
            self._migrate_legacy_plugs(day, conn, path)
            # Reopening mid-day must reuse the ids already on disk, or the file
            # would gain a second row for a plug it already knows.
            self._day_plugs[day] = {
                (d, c): p for p, d, c in conn.execute("SELECT plug, device_id, child_id FROM plugs")
            }
        return conn

    def _migrate_legacy_plugs(self, day: str, conn: sqlite3.Connection, path: Path) -> None:
        """Rewrite a day file that still spells plug identity out on every row.

        tap's job is to survive, and the buffer is what it survives in: a
        collector holding days of unshipped readings must not meet a crash-loop
        because the row layout changed under it. Seq is carried across
        unchanged — it is the cursor the server holds, and renumbering would
        replay or strand every row after it.

        The file is left with free pages rather than VACUUMed. Reclaiming them
        would mean rewriting up to 4M rows before the first poll of the day, and
        the pages get reused by the writes that follow anyway.
        """
        cols = {r[1] for r in conn.execute("PRAGMA table_info(readings)")}
        if not cols or "plug" in cols:
            return
        try:
            conn.execute("BEGIN")
            conn.execute(
                "INSERT INTO plugs (device_id, child_id) "
                "SELECT DISTINCT device_id, child_id FROM readings ORDER BY device_id, child_id"
            )
            conn.execute(
                "CREATE TABLE readings_interned ("
                "seq INTEGER PRIMARY KEY, ts_ms INTEGER NOT NULL, "
                "plug INTEGER NOT NULL REFERENCES plugs(plug), relay_on INTEGER NOT NULL, "
                "power_mw INTEGER, voltage_mv INTEGER, current_ma INTEGER, energy_wh INTEGER)"
            )
            conn.execute(
                "INSERT INTO readings_interned "
                "SELECT r.seq, r.ts_ms, p.plug, r.relay_on, r.power_mw, r.voltage_mv, "
                "r.current_ma, r.energy_wh FROM readings r "
                "JOIN plugs p ON p.device_id = r.device_id AND p.child_id = r.child_id"
            )
            # Before the DROP, while the source still exists. A join that
            # under-matches would otherwise destroy unshipped readings in the
            # one code path whose whole reason for existing is not to.
            before = conn.execute("SELECT COUNT(*) FROM readings").fetchone()[0]
            after = conn.execute("SELECT COUNT(*) FROM readings_interned").fetchone()[0]
            if before != after:
                raise sqlite3.IntegrityError(
                    f"interning would drop {before - after} of {before} rows"
                )
            conn.execute("DROP TABLE readings")
            conn.execute("ALTER TABLE readings_interned RENAME TO readings")
            conn.execute("COMMIT")
        except sqlite3.DatabaseError as e:
            conn.execute("ROLLBACK")
            raise FatalError(
                f"buffer day file {path} could not be migrated to the interned "
                f"row layout ({e}); move or delete it to recover",
                EXIT_INTERNAL,
            ) from e
        rows = conn.execute("SELECT COUNT(*) FROM readings").fetchone()[0]
        log.info("buffer: migrated day file %s to interned plug ids (%d rows)", day, rows)

    def _intern(self, day: str, conn: sqlite3.Connection, device_id: str, child_id: str) -> int:
        """The integer this day file uses for a plug, assigning one if it is new."""
        known = self._day_plugs.setdefault(day, {})
        plug = known.get((device_id, child_id))
        if plug is None:
            plug = len(known) + 1
            conn.execute(
                "INSERT INTO plugs (plug, device_id, child_id) VALUES (?, ?, ?)",
                (plug, device_id, child_id),
            )
            known[(device_id, child_id)] = plug
        return plug

    def _load_day_stats(self) -> None:
        """Learn the sequence high-water mark and each day file's stats, at open.

        From the saved stats where the file has not changed since, which is an
        index seek; a scan is ~2 s a day file on the museum box, and nothing is
        polled until this returns.
        """
        self._day_rows = {}
        self._day_max_seq = {}
        self._day_span = {}
        saved = {}
        if self._meta is not None:
            saved = {day: stats for day, *stats in self._meta.execute("SELECT * FROM day_stats")}
        for day in self._day_files():
            top = self._day_conn(day).execute("SELECT MAX(seq) FROM readings").fetchone()[0]
            stats = saved.get(day)
            if stats is None or stats[3] != top:
                stats = self._scan_day(day)
            count, oldest_ms, newest_ms, max_seq = stats
            self._day_rows[day] = count
            if count:
                self._day_max_seq[day] = max_seq
                self._day_span[day] = (oldest_ms, newest_ms)
        # The day files can all have been pruned away; the high-water mark in
        # meta outlives them, and a sequence must never be handed out twice.
        high = max(self._day_max_seq.values(), default=0)
        self._next_seq = max(high, self._read_high_water()) + 1
        self._save_day_stats()

    def _scan_day(self, day: str) -> tuple[int, int, int, int]:
        """One day file's row count, oldest and newest ms, and last sequence."""
        return (
            self._day_conn(day)
            .execute("SELECT COUNT(*), MIN(ts_ms), MAX(ts_ms), MAX(seq) FROM readings")
            .fetchone()
        )

    def _save_day_stats(self) -> None:
        """Save what is known of each day file, for the next start.

        Today's is out of date with the next commit, and is scanned then unless
        tap closed cleanly. Failing to save costs only that scan.
        """
        if self._meta is None:
            return
        try:
            self._meta.executemany(
                "INSERT OR REPLACE INTO day_stats (day, rows, oldest_ms, newest_ms, max_seq) "
                "VALUES (?, ?, ?, ?, ?)",
                [
                    (day, self._day_rows[day], *span, self._day_max_seq[day])
                    for day, span in self._day_span.items()
                ],
            )
        except sqlite3.Error as e:
            log.warning("buffer: could not save the day files' stats: %s", e)

    def _read_high_water(self) -> int:
        if self._meta is None:  # pragma: no cover - open() always runs first
            return 0
        row = self._meta.execute("SELECT v FROM cursor_state WHERE k = ?", (_SEQ_KEY,)).fetchone()
        try:
            return int(row[0]) if row else 0
        except TypeError, ValueError:  # pragma: no cover - corrupt marker
            return 0

    def _write_high_water(self, seq: int) -> None:
        if self._meta is None:  # pragma: no cover - open() always runs first
            return
        self._meta.execute(
            "INSERT INTO cursor_state (k, v) VALUES (?, ?) "
            "ON CONFLICT (k) DO UPDATE SET v = excluded.v",
            (_SEQ_KEY, str(seq)),
        )

    async def _run(self, fn, *args):
        """Run a database call on the single writer thread."""
        return await asyncio.get_running_loop().run_in_executor(self._executor, fn, *args)

    # ---- the write path -----------------------------------------------------

    def submit(self, sweep: Sweep) -> None:
        """Hand a sweep to the writer. Never blocks, never raises.

        On overflow, drop the oldest and count it — the drain-and-count
        discipline juice uses for SSE subscribers. Silent loss is the one
        outcome worth ruling out; a poll task stalling on a disk is the other.
        """
        now = self._clock()
        if sweep.ts < CLOCK_FLOOR or sweep.ts > now + CLOCK_CEILING_SLACK:
            _overflow_log.warning(
                "refusing a reading stamped %s — the clock is implausible; is NTP synced?",
                sweep.ts.isoformat(),
            )
            self._health.rows_dropped += len(sweep.outlets)
            return
        try:
            self._queue.put_nowait(sweep)
        except asyncio.QueueFull:
            try:
                dropped = self._queue.get_nowait()
                self._health.rows_dropped += len(dropped.outlets)
            except asyncio.QueueEmpty:  # pragma: no cover - raced with the writer
                pass
            _overflow_log.warning(
                "buffer queue full; dropping oldest sweeps (%d rows dropped so far)",
                self._health.rows_dropped,
            )
            try:
                self._queue.put_nowait(sweep)
            except asyncio.QueueFull:  # pragma: no cover - raced with a producer
                self._health.rows_dropped += len(sweep.outlets)
        self._health.queue_depth = self._queue.qsize()

    async def run(self) -> None:
        """The writer loop. Drains greedily so a burst becomes one transaction."""
        last_day = self._clock().date()
        last_prune = (self._clock() - PRUNE_AT).date()
        while True:
            sweep = await self._queue.get()
            batch = [sweep]
            while True:
                try:
                    batch.append(self._queue.get_nowait())
                except asyncio.QueueEmpty:
                    break
            self._health.queue_depth = self._queue.qsize()
            # Shielded: cancelling this task must not discard a batch that is
            # already out of the queue. Without it, SIGTERM drops whatever the
            # writer had just dequeued and flush() cannot see it, which is
            # exactly the loss flush() exists to prevent.
            await asyncio.shield(self._run(self._commit, batch))

            now = self._clock()
            if now.date() != last_day:
                last_day = now.date()
                log.info("buffer: rolled to day file %s", last_day.strftime("%Y%m%d"))
            if (now - PRUNE_AT).date() != last_prune:
                last_prune = (now - PRUNE_AT).date()
                await self.prune()
                await self._run(self._save_day_stats)
            await self.refresh_stats()

    async def flush(self) -> None:
        """Commit everything queued. Used on clean shutdown — SIGTERM must not lose data."""
        batch: list[Sweep] = []
        while True:
            try:
                batch.append(self._queue.get_nowait())
            except asyncio.QueueEmpty:
                break
        if batch:
            await self._run(self._commit, batch)
            await self.refresh_stats()

    def _commit(self, sweeps: list[Sweep]) -> None:
        started = time.monotonic()
        by_day: dict[str, list[tuple]] = {}
        for sweep in sweeps:
            ts_ms = int(sweep.ts.timestamp() * 1000)
            day = _day_of(ts_ms)
            rows = by_day.setdefault(day, [])
            for outlet in sweep.outlets:
                rows.append(
                    (
                        ts_ms,
                        sweep.device_id,
                        outlet.child_id,
                        1 if outlet.relay_on else 0,
                        outlet.power_mw,
                        outlet.voltage_mv,
                        outlet.current_ma,
                        outlet.energy_wh,
                    )
                )
                # Each outlet keeps its *own* newest observation. One commit
                # drains several queued sweeps, and stamping them all with the
                # batch's newest would let a stale device ride on a current
                # one -- `_aliases` ages on this column.
                key = (sweep.device_id, outlet.child_id)
                alias, device_alias = outlet.alias, sweep.device_alias
                relabelled = self._relabelled.get(key)
                if relabelled is not None:
                    # A sweep sharing the write's millisecond may have begun
                    # before it; one begun after reads the new label anyway.
                    if ts_ms <= relabelled[1]:
                        alias = relabelled[0]
                        if not outlet.child_id:
                            device_alias = relabelled[0]
                    else:
                        del self._relabelled[key]
                pending = self._pending_devices.get(key)
                if pending is None or pending[3] <= ts_ms:
                    self._pending_devices[key] = (
                        alias,
                        sweep.has_emeter,
                        device_alias,
                        ts_ms,
                    )

        written = 0
        for day, rows in by_day.items():
            conn = self._day_conn(day)
            try:
                conn.execute("BEGIN")
                # Sequences are handed out here, by the one thread that writes,
                # so they are globally monotonic in commit order regardless of
                # what the timestamps say. Plug ids are assigned in the same
                # transaction, so the file can never commit a reading whose
                # plug row is missing.
                numbered = [
                    (
                        self._next_seq + i,
                        ts_ms,
                        self._intern(day, conn, device_id, child_id),
                        *rest,
                    )
                    for i, (ts_ms, device_id, child_id, *rest) in enumerate(rows)
                ]
                conn.executemany(
                    "INSERT INTO readings "
                    "(seq, ts_ms, plug, relay_on, power_mw, voltage_mv, "
                    "current_ma, energy_wh) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    numbered,
                )
                conn.execute("COMMIT")
            except sqlite3.DatabaseError as e:
                conn.execute("ROLLBACK")
                # The rollback leaves _day_plugs holding ids this file no longer
                # has. Not worth repairing: FatalError takes the process down and
                # the cache is rebuilt from disk by the supervisor's restart.
                raise FatalError(f"buffer write failed on {day}: {e}", EXIT_INTERNAL) from e
            if numbered:
                self._day_max_seq[day] = numbered[-1][0]
                stamps = [row[0] for row in rows]
                span = self._day_span.get(day, (stamps[0], stamps[0]))
                self._day_span[day] = (min(span[0], *stamps), max(span[1], *stamps))
            self._next_seq += len(rows)
            self._day_rows[day] = self._day_rows.get(day, 0) + len(rows)
            written += len(rows)

        if written:
            self._write_high_water(self._next_seq - 1)
        self._flush_devices()
        self._health.rows_written += written
        self._health.batches_committed += 1
        self._health.last_write = datetime.now(UTC)
        self._health.last_commit_ms = round((time.monotonic() - started) * 1000, 2)

    def _flush_devices(self) -> None:
        if not self._pending_devices or self._meta is None:
            return
        rows = [
            (device_id, child_id, alias, int(has_emeter), device_alias, seen_ms)
            for (device_id, child_id), (
                alias,
                has_emeter,
                device_alias,
                seen_ms,
            ) in self._pending_devices.items()
        ]
        self._pending_devices.clear()
        # `last_seen` never moves backwards: a sweep committed late (a replay,
        # a queue drained out of order) must not make an outlet look older.
        self._meta.executemany(
            "INSERT INTO devices "
            "(device_id, child_id, alias, has_emeter, device_alias, last_seen) "
            "VALUES (?, ?, ?, ?, ?, ?) "
            "ON CONFLICT (device_id, child_id) DO UPDATE SET alias = excluded.alias, "
            "has_emeter = excluded.has_emeter, device_alias = excluded.device_alias, "
            "last_seen = MAX(devices.last_seen, excluded.last_seen)",
            rows,
        )

    async def set_alias(self, device_id: str, child_id: str, alias: str, at: datetime) -> None:
        """Put a label tap wrote, at `at`, in the roster now.

        The uplink re-sends the roster when it changes, so the label reaches the
        server at once rather than with the next sweep's commit. A single plug's
        one outlet (`child_id` empty) carries the device's own label, which
        changes with it.
        """
        await self._run(self._set_alias, device_id, child_id, alias, int(at.timestamp() * 1000))

    def _set_alias(self, device_id: str, child_id: str, alias: str, at_ms: int) -> None:
        if self._meta is None:  # pragma: no cover - open() always runs first
            return
        self._relabelled[(device_id, child_id)] = (alias, at_ms)
        if child_id:
            self._meta.execute(
                "UPDATE devices SET alias = ? WHERE device_id = ? AND child_id = ?",
                (alias, device_id, child_id),
            )
        else:
            self._meta.execute(
                "UPDATE devices SET alias = ?, device_alias = ? "
                "WHERE device_id = ? AND child_id = ''",
                (alias, alias, device_id),
            )

    # ---- gaps ---------------------------------------------------------------

    async def record_gap(self, device_id: str, reason: str, from_ts: datetime) -> None:
        await self._run(self._record_gap, device_id, reason, int(from_ts.timestamp() * 1000))

    def _record_gap(self, device_id: str, reason: str, from_ms: int) -> None:
        if self._meta is None:  # pragma: no cover - open() always runs first
            return
        self._meta.execute(
            "INSERT INTO gaps (device_id, from_ms, to_ms, reason) VALUES (?, ?, NULL, ?) "
            "ON CONFLICT (device_id, from_ms, reason) DO NOTHING",
            (device_id, from_ms, reason),
        )

    async def close_gap(self, device_id: str, reason: str, to_ts: datetime) -> None:
        await self._run(self._close_gap, device_id, reason, int(to_ts.timestamp() * 1000))

    def _close_gap(self, device_id: str, reason: str, to_ms: int) -> None:
        if self._meta is None:  # pragma: no cover - open() always runs first
            return
        self._meta.execute(
            "UPDATE gaps SET to_ms = ? WHERE device_id = ? AND reason = ? AND to_ms IS NULL",
            (to_ms, device_id, reason),
        )

    # ---- reading ------------------------------------------------------------

    def _day_files(self) -> list[str]:
        days = []
        for path in self._dir.glob("[0-9]" * 8 + ".sqlite"):
            days.append(path.stem)
        return sorted(days)

    async def read_after(self, cursor: str | None, limit: int = DEFAULT_READ_LIMIT) -> list[Row]:
        """Rows strictly after `cursor`, in cursor order, across day boundaries."""
        return await self._run(self._read_after, cursor, limit)

    def _read_after(self, cursor: str | None, limit: int) -> list[Row]:
        floor = parse_cursor(cursor) if cursor else 0
        candidates: list[Row] = []
        for day in self._day_files():
            if self._skip(day, floor):
                continue
            # LEFT JOIN, deliberately. An INNER JOIN drops a reading whose
            # plug row is missing, and `lag_after` counts rows without joining
            # at all — so the uplink would see a backlog it could never read
            # past, stalled forever with nothing logged. The invariant is
            # enforced by writing both in one transaction; if it is ever
            # violated, say so instead of silently losing data.
            cur = self._day_conn(day).execute(
                "SELECT r.seq, r.ts_ms, p.device_id, p.child_id, r.relay_on, r.power_mw, "
                "r.voltage_mv, r.current_ma, r.energy_wh, r.plug "
                "FROM readings r LEFT JOIN plugs p ON p.plug = r.plug "
                "WHERE r.seq > ? ORDER BY r.seq LIMIT ?",
                (floor, limit),
            )
            for r in cur:
                if r[2] is None:
                    raise FatalError(
                        f"buffer day file {day}.sqlite has reading seq {r[0]} "
                        f"referencing unknown plug {r[9]}; move or delete the file "
                        f"to recover",
                        EXIT_INTERNAL,
                    )
                candidates.append(
                    Row(
                        seq=r[0],
                        ts_ms=r[1],
                        device_id=r[2],
                        child_id=r[3],
                        relay_on=bool(r[4]),
                        power_mw=r[5],
                        voltage_mv=r[6],
                        current_ma=r[7],
                        energy_wh=r[8],
                    )
                )
        candidates.sort(key=lambda row: row.seq)
        return candidates[:limit]

    async def lag_after(self, cursor: str | None) -> tuple[int, int | None]:
        """How far behind `cursor` is: (rows remaining, oldest remaining ts_ms).

        A COUNT and a MIN rather than reading the rows. The uplink asks this
        once per idle poll, and materialising a backlog of a hundred thousand
        rows four times a second purely to measure it would make being behind
        the reason to stay behind.
        """
        return await self._run(self._lag_after, cursor)

    def _lag_after(self, cursor: str | None) -> tuple[int, int | None]:
        floor = parse_cursor(cursor) if cursor else 0
        rows = 0
        oldest: int | None = None
        for day in self._day_files():
            if self._skip(day, floor):
                continue
            row = (
                self._day_conn(day)
                .execute("SELECT COUNT(*), MIN(ts_ms) FROM readings WHERE seq > ?", (floor,))
                .fetchone()
            )
            if not row or not row[0]:
                continue
            rows += row[0]
            if row[1] is not None:
                oldest = row[1] if oldest is None else min(oldest, row[1])
        return rows, oldest

    def _skip(self, day: str, floor: int) -> bool:
        """True when a day file cannot contain anything after `floor`.

        Without this, a read during deep backfill runs a LIMIT query against
        every one of ~30 day files and merges 30x more rows than it returns —
        on the single writer thread, so it also delays the commits.
        """
        if not self._day_rows.get(day, 1):
            return True  # known-empty file
        top = self._day_max_seq.get(day)
        return top is not None and top <= floor

    def cursor_of(self, row: Row) -> str:
        return make_cursor(row.seq)

    async def extent(self) -> tuple[str | None, str | None]:
        """(oldest, newest) cursors, or (None, None) when the buffer is empty."""
        return await self._run(self._extent)

    def _extent(self) -> tuple[str | None, str | None]:
        """(oldest, newest) cursors.

        Two single-aggregate statements per file: SQLite optimises a lone
        `MIN(seq)` or `MAX(seq)` into an index seek, but selecting both in one
        statement degrades to a full table scan.
        """
        low: int | None = None
        high: int | None = None
        for day in self._day_files():
            if not self._day_rows.get(day, 1):
                continue
            conn = self._day_conn(day)
            first = conn.execute("SELECT MIN(seq) FROM readings").fetchone()[0]
            last = conn.execute("SELECT MAX(seq) FROM readings").fetchone()[0]
            if first is None:
                continue
            low = first if low is None else min(low, first)
            high = last if high is None else max(high, last)
        if low is None or high is None:
            return None, None
        return make_cursor(low), make_cursor(high)

    async def buffer_id(self) -> str:
        """This buffer's sequence-space identity. See `_BUFFER_ID_KEY`."""
        return await self._run(self._get_state, _BUFFER_ID_KEY) or ""

    async def high_water(self) -> str:
        """The highest cursor this buffer could ever have issued.

        Not the same as the newest row: a pruned or empty buffer still knows how
        far its sequence has got, because the high-water mark lives in meta. The
        uplink needs this rather than `extent()` to tell "the server is ahead of
        our data" (fine, we are caught up) from "the server is ahead of our
        whole sequence space" (our storage was replaced, and adopting its cursor
        would strand every future row below it).
        """
        return await self._run(lambda: make_cursor(max(0, self._next_seq - 1)))

    async def aliases(self) -> list[dict]:
        """The alias roster, for the uplink's `devices` message."""
        return await self._run(self._aliases)

    def _aliases(self) -> list[dict]:
        if self._meta is None:  # pragma: no cover - open() always runs first
            return []
        # Aged against the newest observation rather than the clock: a tap that
        # was down for a month must come back with the roster it had, not an
        # empty one, and everything is equally old until it has swept again.
        # Capped at the clock, though: rows are never deleted, so one row
        # stamped by a forward clock excursion would otherwise be the reference
        # forever and empty the roster until wall time caught up with it.
        now_ms = int(datetime.now(UTC).timestamp() * 1000)
        cur = self._meta.execute(
            "SELECT device_id, child_id, alias, has_emeter, device_alias "
            "FROM devices "
            "WHERE last_seen >= MIN((SELECT MAX(last_seen) FROM devices), ?) - ? "
            "ORDER BY device_id, child_id",
            (now_ms, int(ROSTER_MAX_AGE.total_seconds() * 1000)),
        )
        return [
            {
                "device_id": r[0],
                "child_id": r[1],
                "alias": r[2],
                "has_emeter": bool(r[3]),
                "device_alias": r[4],
            }
            for r in cur
        ]

    # ---- cursor state -------------------------------------------------------

    async def get_state(self, key: str) -> str | None:
        return await self._run(self._get_state, key)

    def _get_state(self, key: str) -> str | None:
        if self._meta is None:  # pragma: no cover - open() always runs first
            return None
        row = self._meta.execute("SELECT v FROM cursor_state WHERE k = ?", (key,)).fetchone()
        return None if row is None else row[0]

    async def set_state(self, key: str, value: str) -> None:
        await self._run(self._set_state, key, value)

    def _set_state(self, key: str, value: str) -> None:
        if self._meta is None:  # pragma: no cover - open() always runs first
            return
        self._meta.execute(
            "INSERT INTO cursor_state (k, v) VALUES (?, ?) "
            "ON CONFLICT (k) DO UPDATE SET v = excluded.v",
            (key, value),
        )

    # ---- retention and stats ------------------------------------------------

    async def prune(self) -> list[str]:
        """Drop day files older than the retention window. Returns the days dropped."""
        return await self._run(self._prune)

    def _prune(self) -> list[str]:
        # retention_days counts the days kept, today included, so the oldest day
        # to keep is today - (N - 1). Using today - N would keep N+1 files. Today
        # begins at PRUNE_AT, so a restart before then drops nothing early.
        today = (self._clock() - PRUNE_AT).date()
        cutoff = (today - timedelta(days=max(0, self._retention_days - 1))).strftime("%Y%m%d")
        dropped = []
        for day in self._day_files():
            if day >= cutoff:
                continue
            conn = self._conns.pop(day, None)
            if conn is not None:
                conn.close()
            try:
                for suffix in ("", "-wal", "-shm"):
                    path = self._dir / f"{day}.sqlite{suffix}"
                    path.unlink(missing_ok=True)
            except OSError as e:
                log.warning("buffer: could not unlink %s: %s", path, e)
                if (self._dir / f"{day}.sqlite").exists():
                    continue  # still here, so still counted; tried again tomorrow
            dropped.append(day)
            self._day_rows.pop(day, None)
            self._day_max_seq.pop(day, None)
            self._day_span.pop(day, None)
            self._day_plugs.pop(day, None)
            log.info("buffer: pruned day file %s (keeping %d days)", day, self._retention_days)
        if dropped and self._meta is not None:
            cutoff_ms = int(
                datetime.strptime(cutoff, "%Y%m%d").replace(tzinfo=UTC).timestamp() * 1000
            )
            self._meta.execute("DELETE FROM gaps WHERE from_ms < ?", (cutoff_ms,))
            self._meta.execute("DELETE FROM day_stats WHERE day < ?", (cutoff,))
        return dropped

    async def refresh_stats(self) -> None:
        await self._run(self._refresh_stats)

    def _refresh_stats(self) -> None:
        """Publish buffer stats to Health from cached counts plus a stat(2) each.

        Deliberately does not query. `SELECT COUNT(*)` has no index to use (the
        schema declines one on purpose), so counting every day file after every
        commit is a full scan of the whole buffer roughly once a second — at the
        30-day design size that saturates the single writer thread, overflows
        the queue, and starts dropping the rows this all exists to keep. Counts
        are maintained incrementally in `_commit`, from what `_load_day_stats`
        learned at open.
        """
        days: list[dict] = []
        total = 0
        for day in self._day_files():
            size = 0
            for suffix in ("", "-wal", "-shm"):
                path = self._dir / f"{day}.sqlite{suffix}"
                try:
                    size += path.stat().st_size
                except OSError:  # pragma: no cover - file vanished between glob and stat
                    pass
            days.append({"day": day, "rows": self._day_rows.get(day, 0), "bytes": size})
            total += size
        self._health.days = days
        self._health.total_bytes = total
        spans = self._day_span.values()
        oldest_ms = min((first for first, _ in spans), default=None)
        newest_ms = max((last for _, last in spans), default=None)
        self._health.oldest_ts = (
            None if oldest_ms is None else datetime.fromtimestamp(oldest_ms / 1000, UTC)
        )
        self._health.newest_ts = (
            None if newest_ms is None else datetime.fromtimestamp(newest_ms / 1000, UTC)
        )
        self._health.newest_cursor = make_cursor(max(0, self._next_seq - 1))


def rows_to_wire(rows: Iterable[Row]) -> list[list]:
    return [r.as_wire() for r in rows]


__all__ = [
    "CLOCK_CEILING_SLACK",
    "CLOCK_FLOOR",
    "DEFAULT_READ_LIMIT",
    "QUEUE_MAXSIZE",
    "Buffer",
    "Row",
    "make_cursor",
    "parse_cursor",
    "rows_to_wire",
]
