"""How fast juice is, measured by juice, and the limits it is held to.

Every slowdown so far was found by somebody looking at a log after the fact.
The code that does the timed work calls `record`; once a minute `perf_loop`
writes the totals to `perf_hourly`; and `juice perf-report` compares a day of
them with `LIMITS`. alfred runs that each morning on the night's archive and
emails what broke a limit (the `juice-ops` skill).

A measurement is added to a bucket and not kept, so a day of them is a few
hundred rows. Every limit is the edge of a bucket, which makes "95% within 1 s"
exact, and hours and server starts can be added together.
"""

from __future__ import annotations

import asyncio
import logging
import threading
import time
from bisect import bisect_left
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Literal
from zoneinfo import ZoneInfo

import duckdb
from aiohttp import web

if TYPE_CHECKING:  # pragma: no cover - typing only
    from juice.rollups import RollupWorker
    from juice.store import Store

log = logging.getLogger(__name__)

# The most a value in each bucket can be; one more bucket holds the rest.
# Seconds, except `cpu` (CPUs) and `pinned` (MB). Stored rows are lists in this
# order: changing it makes the old ones unreadable.
EDGES = (0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 1.5, 2.0, 5.0, 10.0, 30.0, 50.0, 100.0)

WRITE_INTERVAL_S = 60.0
KEEP_DAYS = 90
# Hours held in memory while the table cannot be written.
MAX_HELD_HOURS = 48


@dataclass(frozen=True)
class Limit:
    measure: str
    what: str
    kind: Literal["any", "mean", "p95"]
    most: float
    unit: str = "s"
    # Judge each `detail` (a route) alone, once it has this many.
    at_least: int = 0
    # There is always some while the server runs, so none means it isn't measured.
    always: bool = True


LIMITS = (
    Limit("freeze", "Freeze of the whole server", "any", 2.0),
    Limit("request", "Page and API requests", "p95", 1.0, at_least=20, always=False),
    Limit("command", "Power command", "p95", 1.5, always=False),
    Limit("live_gap", "Gap in live readings", "any", 5.0),
    Limit("commit", "Saving readings", "mean", 0.25),
    Limit("rollup", "Every-minute update", "any", 30.0),
    Limit("first_rollup", "First update after a start", "any", 100.0, always=False),
    Limit("cpu", "CPU", "mean", 3.0, unit=" CPUs"),
    Limit("pinned", "Memory held by unfinished transactions", "any", 50.0, unit=" MB"),
)


@dataclass
class Tally:
    n: int = 0
    total: float = 0.0
    peak: float = 0.0
    buckets: list[int] = field(default_factory=lambda: [0] * (len(EDGES) + 1))

    def add(self, value: float, times: int = 1) -> None:
        self.n += times
        self.total += value * times
        self.peak = max(self.peak, value)
        self.buckets[bisect_left(EDGES, value)] += times

    def merge(self, other: Tally) -> None:
        self.n += other.n
        self.total += other.total
        self.peak = max(self.peak, other.peak)
        self.buckets = [a + b for a, b in zip(self.buckets, other.buckets, strict=True)]

    def within(self, edge: float) -> int:
        return sum(self.buckets[: EDGES.index(edge) + 1])


# (hour, server start, measure, detail, n, total, peak, buckets): a table row.
Row = tuple[datetime, datetime, str, str, int, float, float, list[int]]


class Recorder:
    """The hours not yet known to be in the table. Called from any thread."""

    def __init__(self, clock: Callable[[], datetime] = lambda: datetime.now(UTC)) -> None:
        self._clock = clock
        self._lock = threading.Lock()
        self._started = clock().replace(tzinfo=None)
        self._hours: dict[datetime, dict[tuple[str, str], Tally]] = {}

    def _hour(self) -> datetime:
        return self._clock().replace(minute=0, second=0, microsecond=0, tzinfo=None)

    def record(self, measure: str, value: float, detail: str = "", times: int = 1) -> None:
        with self._lock:
            hour = self._hours.setdefault(self._hour(), {})
            hour.setdefault((measure, detail), Tally()).add(value, times)
            if len(self._hours) > MAX_HELD_HOURS:
                del self._hours[min(self._hours)]

    def rows(self) -> list[Row]:
        """Everything held. Each row replaces the one written before it."""
        with self._lock:
            return [
                (hour, self._started, measure, detail, t.n, t.total, t.peak, list(t.buckets))
                for hour, tallies in self._hours.items()
                for (measure, detail), t in tallies.items()
            ]

    def written(self, rows: Iterable[Row]) -> None:
        """Forget the hours that are over and wholly in `rows`.

        The hour may have ended while `rows` was being written, with more
        measured after they were read: such an hour waits for the next write.
        """
        counts = {(r[0], r[2], r[3]): r[4] for r in rows}
        with self._lock:
            now = self._hour()
            for hour, tallies in list(self._hours.items()):
                if hour < now and all(
                    counts.get((hour, *key)) == t.n for key, t in tallies.items()
                ):
                    del self._hours[hour]


recorder = Recorder()  # the process's own, like a logger


def record(measure: str, value: float, detail: str = "", times: int = 1) -> None:
    """`times` counts one value as that many: the CPU weights each sample by
    the milliseconds it covered, so its mean is over time, not samples."""
    recorder.record(measure, value, detail, times)


# Open for as long as the client likes, or as long as a copy of the database.
_NOT_TIMED = {"/api/v2/stream", "/api/events", "/api/v2/ingest", "/api/backup"}


@web.middleware
async def timing_middleware(
    request: web.Request, handler: Callable[[web.Request], Awaitable[web.StreamResponse]]
) -> web.StreamResponse:
    """Time each request under its route's pattern, so there are only so many."""
    started = time.perf_counter()
    try:
        return await handler(request)
    finally:
        resource = request.match_info.route.resource
        route = resource.canonical if resource is not None else "(no such page)"
        if route not in _NOT_TIMED:
            record("request", time.perf_counter() - started, f"{request.method} {route}")


async def perf_loop(
    store: Store, worker: RollupWorker, *, interval: float = WRITE_INTERVAL_S
) -> None:
    """Sample the CPU and the pinned memory, and write the totals, forever.

    A CPU sample counts once for each millisecond it covered, so the day's
    average is over time even when a freeze holds a sample back. The write runs
    beside the sampling, never in it, so the pinned memory is sampled on time
    too; a write still under way when the next is due is not doubled.
    """

    async def save() -> None:
        try:
            rows = recorder.rows()
            await worker.save_perf(rows, datetime.now(UTC) - timedelta(days=KEEP_DAYS))
            recorder.written(rows)
        except Exception:  # noqa: BLE001 - measuring must never stop the server
            log.warning("could not save the performance measurements", exc_info=True)

    saving: asyncio.Task[None] | None = None
    wall, cpu = time.monotonic(), time.process_time()
    try:
        while True:
            await asyncio.sleep(interval)
            now, used = time.monotonic(), time.process_time()
            if (ms := round((now - wall) * 1000)) > 0:
                record("cpu", (used - cpu) / (now - wall), times=ms)
                wall, cpu = now, used
            try:
                record("pinned", store.pinned_transaction_bytes() / 1e6)
            except Exception:  # noqa: BLE001 - as above
                log.warning("could not measure the pinned memory", exc_info=True)
            if saving is None or saving.done():
                saving = asyncio.create_task(save())
    finally:
        if saving is not None:
            saving.cancel()


# --- the report ------------------------------------------------------------

LOCAL = ZoneInfo("America/Chicago")
STALE_AFTER = timedelta(hours=3)


@dataclass
class Report:
    lines: list[str]  # everything
    broken: list[str]
    missing: list[str]
    why: list[str]  # the lines about each of `broken`, in its order
    within: list[str]  # a line for each limit that held
    starts: str = ""

    @property
    def exit_code(self) -> int:
        return 1 if self.broken else 2 if self.missing else 0

    def __str__(self) -> str:
        """What to read each morning: detail only for what broke."""
        out = []
        for broken, why in zip(self.broken, self.why, strict=True):
            out += [f"OVER THE LIMIT: {broken}", why]
        out += [f"NOT MEASURED: {m}" for m in self.missing]
        out = out or ["Everything is within its limits."]
        if self.within:
            out += ["", "Within their limits:", *self.within]
        return "\n".join([*out, "", self.starts])

    def full(self) -> str:
        head = [f"OVER THE LIMIT: {b}" for b in self.broken]
        head += [f"NOT MEASURED: {m}" for m in self.missing]
        head = head or ["Everything is within its limits."]
        return "\n".join([*head, "", *self.lines, self.starts])


def _broken(limit: Limit, t: Tally) -> bool:
    if limit.kind == "mean":
        return t.total / t.n > limit.most
    over = t.n - t.within(limit.most)
    return over > 0 if limit.kind == "any" else over > 0.05 * t.n


def _badness(limit: Limit, t: Tally) -> float:
    """What the limit is about, for finding the worst hour or route."""
    if limit.kind == "mean":
        return t.total / t.n
    if limit.kind == "any":
        return t.peak
    return 1 - t.within(limit.most) / t.n


def _result(limit: Limit, t: Tally | None) -> str:
    if t is None:
        return "none"
    if limit.kind == "mean":
        return f"average {t.total / t.n:.2f}{limit.unit}"
    if limit.kind == "any":
        over = t.n - t.within(limit.most)
        return f"longest {t.peak:.2f}{limit.unit}" + (f", {over} over" if over else "")
    share = 100 * t.within(limit.most) / t.n
    return f"{share:.1f}% of {t.n} within it, longest {t.peak:.2f}{limit.unit}"


_ALLOWED = {"any": "none over {}", "mean": "average under {}", "p95": "95% within {}"}


def report(rows: list[Row], now: datetime, hours: int = 24) -> Report:
    """Judge the last `hours` of `perf_hourly` rows as of `now` (naive UTC)."""
    start = now.replace(minute=0, second=0, microsecond=0) - timedelta(hours=hours)
    recent = [r for r in rows if r[0] >= start]
    week = [r for r in rows if start - timedelta(days=7) <= r[0] < start]
    out = Report([], [], [], [], [])
    # A row's time is its hour's start; measurements go on to the hour's end.
    newest = max((r[0] + timedelta(hours=1) for r in rows), default=None)
    if newest is None or now - newest > STALE_AFTER or not recent:
        when = "ever" if newest is None else f"since {_local(newest)}"
        out.missing.append(f"nothing recorded {when}")
    if not recent:
        return out

    # Measured every second, so an hour without it is an hour juice was down or
    # not recording. From the first hour there is, for the day this ships.
    seen = {r[0] for r in rows if r[2] == "freeze"}
    first = max(start, min(seen, default=start))
    last = max(r[0] for r in recent)
    hour = first
    while hour <= last:
        if hour not in seen:
            out.missing.append(f"the hour from {_local(hour)}")
        hour += timedelta(hours=1)

    for limit in LIMITS:
        allowed = _ALLOWED[limit.kind].format(f"{limit.most:g}{limit.unit}")
        out.lines.append(f"{limit.what} ({allowed})")
        mine = [r for r in recent if r[2] == limit.measure]
        before = [r for r in week if r[2] == limit.measure]
        if not mine:
            out.lines.append("    none")
            if limit.always:
                out.missing.append(limit.what)
            continue
        details = _by(mine, 3)
        groups = {d: t for d, t in details.items() if t.n >= limit.at_least}
        ranked = sorted(groups, key=lambda d: (-_badness(limit, groups[d]), -groups[d].peak))
        if not ranked:
            out.lines.append(f"    no route had {limit.at_least} requests")
        over = [d for d in ranked if _broken(limit, groups[d])]
        if ranked and not over:
            worst_one = f"{ranked[0]}: " if ranked[0] else ""
            result = _result(limit, groups[ranked[0]])
            out.within.append(f"    {limit.what}: {worst_one}{result} ({allowed})")
        for d in [*over, *[d for d in ranked if d not in over][:5]]:
            hourly = _by([r for r in mine if r[3] == d], 0)
            worst = max(hourly, key=lambda h: (_badness(limit, hourly[h]), hourly[h].peak))
            earlier = _by([r for r in before if r[3] == d], 3).get(d)
            mark = "  OVER" if d in over else ""
            if d:
                out.lines.append(f"    {d}{mark}")
            out.lines.append(f"    {_result(limit, groups[d])}{mark if not d else ''}")
            why = [
                f"        worst hour: {_local(worst)}",
                f"        the 7 days before: {_result(limit, earlier)}",
            ]
            out.lines += why
            if d in over:
                out.why.append("\n".join(why))
                out.broken.append(f"{d or limit.what}: {_result(limit, groups[d])} ({allowed})")
    starts = sorted({r[1] for r in recent if r[1] >= start})
    out.starts = f"Server starts: {', '.join(_local(s) for s in starts) or 'none'}"
    return out


def _by(rows: Iterable[Row], column: int) -> dict:
    """Rows added together by the hour (column 0) or the detail (column 3)."""
    found: dict = {}
    for r in rows:
        found.setdefault(r[column], Tally()).merge(Tally(r[4], r[5], r[6], list(r[7])))
    return found


def _local(ts: datetime) -> str:
    return f"{ts.replace(tzinfo=UTC).astimezone(LOCAL):%a %b %-d %-I:%M %p}"


def read_rows(source: str, *, parquet: bool) -> list[Row]:
    """`perf_hourly` from a database file, or from an archive's Parquet file."""
    with duckdb.connect() as conn:
        if parquet:
            return conn.execute("SELECT * FROM read_parquet(?)", [source]).fetchall()
        escaped = source.replace("'", "''")
        conn.execute(f"ATTACH '{escaped}' AS db (READ_ONLY)")
        return conn.execute("SELECT * FROM db.perf_hourly").fetchall()
