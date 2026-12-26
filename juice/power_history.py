"""A game's or an outlet's power over any stretch, in buckets of a chosen size.

What the power graphs draw (`docs/app-v2/power_graphs.md`). Each bucket has
the average watts, the peak and, for a game, the status most of it had. Where
it comes from depends on the bucket:

* **under a minute**: raw `readings`, which go back 90 days. A game's status
  is classified from them, as the floor does.
* **a minute or more**: `minute_power`, which is kept for good, and raw for
  the minute or two it has not reached yet.
* **an hour or more, before `minute_power` begins**: `hourly_usage`, which has
  no status.

Runs on `ChartWorker`'s thread, on its connection, never the event loop's.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import duckdb

from juice.minutes import WARMUP, minute_rows, reading_status
from juice.state import Calibration, classify
from juice.status import Status
from juice.store import Store

# Bucket sizes, in seconds. Each divides a day, so a bucket never straddles
# midnight.
STEPS = (1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200, 10800, 21600, 43200, 86400)
DAY = 86400
# The most buckets one answer may have: a phone's width at one a pixel, a few
# times over, or a desktop's twice. The graph asks for a bit either side.
MAX_POINTS = 6000
# Juice's readings before July 2026 can't be trusted.
FIRST = datetime(2026, 7, 1, 5)  # midnight in Chicago, naive UTC
# Buckets are counted from midnight Chicago standard time, so a day is a day at
# the museum. In summer that is 1 AM, when it is shut.
_ALIGN = 6 * 3600
# The old collector wrote an outlet drawing nothing once a minute or so: a
# reading stands for the next 90 s when the next one hasn't come.
HOLD = timedelta(seconds=90)
# For a bucket of half a day or more, the status is what most of the time the
# game was on was. A day of attract and fifteen hours off is attract.
_ON_FROM = 43200
_NOT_ON = ("off", "no_draw")


@dataclass
class Span:
    """An outlet, and when the history being drawn was on it."""

    plug_id: int
    since: datetime = datetime.min
    until: datetime = datetime.max


@dataclass
class Series:
    avg: list[float | None]
    peak: list[float | None]
    status: list[Status | None] | None


@dataclass(frozen=True)
class Buckets:
    start: datetime  # naive UTC
    step: int
    n: int
    now: datetime
    # Where `minute_power` begins and ends; None before its first pass.
    minutes: tuple[datetime, datetime] | None

    def at(self, i: int) -> datetime:
        return self.start + timedelta(seconds=i * self.step)

    def index(self, ts: datetime) -> int:
        return (ts - self.start) // timedelta(seconds=self.step)

    @property
    def end(self) -> datetime:
        return self.at(self.n)


_EPOCH = datetime(1970, 1, 1)
_US = timedelta(microseconds=1)


def align(start: datetime, step: int) -> datetime:
    """The start of the bucket `start` is in, on the grid from Chicago's
    standard midnight, to the whole second."""
    seconds = (start - _EPOCH) // _US // 1_000_000
    return _EPOCH + timedelta(seconds=seconds - (seconds - _ALIGN) % step)


def count(start: datetime, end: datetime, step: int) -> int:
    """How many buckets reach from `start`'s to `end`: a part of one counts."""
    return max(0, -(-((end - align(max(start, FIRST), step)) // _US) // (step * 1_000_000)))


def buckets(store: Store, conn, start: datetime, end: datetime, step: int, now: datetime):
    """The buckets an answer has: from `start`'s, to `end` or now."""
    n = count(start, min(end, now), step)
    return Buckets(align(max(start, FIRST), step), step, n, now, store.minutes_covered(conn))


class _Sums:
    """What has been found for each bucket, from however many sources."""

    def __init__(self, b: Buckets, *, status: bool) -> None:
        self.b = b
        self.total = [0.0] * b.n
        self.count = [0] * b.n
        self.peak: list[float | None] = [None] * b.n
        self.votes: list[Counter[Status]] | None = (
            [Counter() for _ in range(b.n)] if status else None
        )

    def add(self, i: int, total: float, count: int, peak: float | None) -> None:
        if 0 <= i < self.b.n and count:
            self.total[i] += total
            self.count[i] += count
            if peak is not None:
                held = self.peak[i]
                self.peak[i] = peak if held is None else max(peak, held)

    def vote(self, i: int, status: Status, n: int) -> None:
        if self.votes is not None and 0 <= i < self.b.n:
            on = self.b.step >= _ON_FROM and status not in _NOT_ON
            self.votes[i][status] += n * (1_000_000 if on else 1)

    def series(self) -> Series:
        avg = [round(t / c, 1) if c else None for t, c in zip(self.total, self.count, strict=True)]
        peak = [None if p is None else round(p, 1) for p in self.peak]
        status: list[Status | None] | None = None
        if self.votes is not None:
            status = [v.most_common(1)[0][0] if v else None for v in self.votes]
        return Series(avg, peak, status)


def history(
    conn: duckdb.DuckDBPyConnection,
    b: Buckets,
    spans: Sequence[Span],
    calibration: Calibration | None,
    *,
    status: bool,
) -> Series:
    """One series from the outlets in `spans` (a game's, across moves)."""
    sums = _Sums(b, status=status)
    # Where there is no reading, and there should be one.
    missing: list[tuple[datetime, datetime]] = []
    for span in spans:
        # A bucket can begin before July (days start at 6 AM UTC); its readings can't.
        floor = max(span.since, FIRST)
        lo, hi = max(b.start, floor), min(b.end, span.until)
        if lo >= hi:
            continue
        if b.step < 60:
            _seconds(conn, b, span.plug_id, lo, hi, floor, sums, calibration)
            missing.append((lo, hi))
            continue
        begins, ends = b.minutes or (b.now, b.now)
        if b.step >= 3600:
            # The hours the minutes don't reach, and the one they begin in:
            # `hourly_usage` until the minutes' first whole hour.
            first_hour = begins.replace(minute=0, second=0, microsecond=0)
            if first_hour < begins:
                first_hour += timedelta(hours=1)
            hours_until = min(hi, first_hour)
            if lo < hours_until:
                _hours(conn, b, span.plug_id, lo, hours_until, sums)
                lo = hours_until
        if lo < min(hi, ends):
            _minutes(conn, b, span.plug_id, lo, min(hi, ends), sums)
        if max(lo, ends) < hi:
            _latest(conn, b, span.plug_id, max(lo, ends), hi, sums, calibration)
        missing.append((max(lo, begins), hi))
    out = sums.series()
    if out.status is not None:
        for lo, hi in missing:
            _unreachable(b, out, lo, hi)
    return out


def _index_sql(b: Buckets, column: str) -> str:
    epoch = int(b.start.replace(tzinfo=UTC).timestamp())
    # floor: `//` on a DOUBLE divides, and the cast rounds to nearest.
    return f"floor((epoch({column}) - {epoch}) / {b.step})::BIGINT"


# A rolled-up row is the game's whose time its middle falls in: a move
# mid-minute gives that minute to whichever game had most of it, and to one.
_HALF_HOUR, _HALF_MINUTE = timedelta(minutes=30), timedelta(seconds=30)


def _hours(conn, b: Buckets, plug_id: int, lo: datetime, hi: datetime, sums: _Sums) -> None:
    # A whole hour's kWh, in Wh, is its average in watts. Counted as sixty
    # minutes, so an hour weighs what the minutes beside it in a bucket do.
    for i, total, count, peak in conn.execute(
        f"SELECT {_index_sql(b, 'hour_ts')}, sum(kwh) * 1000, count(*), max(peak_watts) "  # noqa: S608 - numbers
        "FROM hourly_usage WHERE plug_id = ? AND hour_ts >= ? AND hour_ts < ? GROUP BY 1",
        [plug_id, lo - _HALF_HOUR, hi - _HALF_HOUR],
    ).fetchall():
        sums.add(i, total * 60, count * 60, peak)


def _minutes(conn, b: Buckets, plug_id: int, lo: datetime, hi: datetime, sums: _Sums) -> None:
    for i, chosen, total, count, peak, n in conn.execute(
        f"SELECT {_index_sql(b, 'minute')}, status, sum(avg_watts), count(avg_watts), "  # noqa: S608 - numbers
        "max(peak_watts), count(*) FROM minute_power "
        "WHERE plug_id = ? AND minute >= ? AND minute < ? GROUP BY 1, 2",
        [plug_id, lo - _HALF_MINUTE, hi - _HALF_MINUTE],
    ).fetchall():
        sums.add(i, total or 0.0, count, peak)
        sums.vote(i, chosen, n)


def _read(conn, plug_id: int, lo: datetime, hi: datetime) -> list[tuple]:
    return conn.execute(
        "SELECT ts, watts, relay_on FROM readings WHERE plug_id = ? AND ts >= ? AND ts < ? "
        "ORDER BY ts",
        [plug_id, lo, hi],
    ).fetchall()


def _classified(rows: list[tuple], calibration: Calibration | None) -> list[Status]:
    watts = [r[1] for r in rows]
    activities = classify(watts, calibration) if calibration else [None] * len(rows)
    return [reading_status(r[1], r[2], a) for r, a in zip(rows, activities, strict=True)]


def _latest(conn, b, plug_id, lo, hi, sums: _Sums, calibration) -> None:
    """The minutes `minute_power` hasn't reached yet, made the way it makes them."""
    rows = _read(conn, plug_id, max(lo - WARMUP, FIRST), hi)
    if not rows:
        return
    times, watts, relays = (list(c) for c in zip(*rows, strict=True))
    for _plug, minute, avg, peak, chosen, *_amps in minute_rows(
        plug_id, times, watts, relays, calibration, lo, hi
    ):
        sums.add(b.index(minute), avg or 0.0, avg is not None, peak)
        sums.vote(b.index(minute), chosen, 1)


def _seconds(conn, b, plug_id, lo, hi, floor, sums: _Sums, calibration) -> None:
    """From raw readings, each standing for up to `HOLD` until the next.

    Only the game's: a reading from before `floor` (another game's, or before
    July) is read to classify from, and a reading stands no later than `hi`.
    """
    # Not even to classify from: nothing before July can be trusted.
    back = WARMUP if sums.votes is not None else HOLD
    rows = _read(conn, plug_id, max(lo - back, FIRST), hi)
    statuses = _classified(rows, calibration) if sums.votes is not None else None
    found: dict[int, list[int]] = defaultdict(list)
    for k, (ts, _w, _r) in enumerate(rows):
        if ts >= max(lo - HOLD, floor):
            found[b.index(ts)].append(k)
    newest: tuple[int, int] | None = None  # (bucket, row)
    for i in [*sorted(found), b.n]:
        if newest is not None:
            held_i, k = newest
            j = max(held_i + 1, 0)
            while j < min(i, b.n) and b.at(j) < min(rows[k][0] + HOLD, hi):
                _one(sums, j, [k], rows, statuses)
                j += 1
        if i < b.n:
            _one(sums, i, found[i], rows, statuses)
            newest = (i, found[i][-1])


def _one(sums: _Sums, i: int, ks: list[int], rows, statuses) -> None:
    measured = [w for k in ks if (w := rows[k][1]) is not None]
    sums.add(i, sum(measured), len(measured), max(measured, default=None))
    if statuses is not None:
        for k in ks:
            sums.vote(i, statuses[k], 1)


def _unreachable(b: Buckets, out: Series, lo: datetime, hi: datetime) -> None:
    """A bucket with no reading, that ended a while ago, while the history was
    on an outlet: juice couldn't reach it."""
    assert out.status is not None
    for i in range(max(0, b.index(lo)), min(b.n, b.index(hi) + 1)):
        ended = b.at(i + 1) < b.now - HOLD
        if out.status[i] is None and out.avg[i] is None and lo <= b.at(i) < hi and ended:
            out.status[i] = "unreachable"


def machine_spans(conn, asset_id: str) -> list[Span]:
    """Where a game has been, from the assignments: its history follows it."""
    return [
        Span(plug_id, since, until or datetime.max)
        for plug_id, since, until in conn.execute(
            "SELECT a.plug_id, a.assigned_from, a.assigned_until FROM assignments a "
            "JOIN machines m USING (machine_id) WHERE m.asset_id = ? ORDER BY a.assigned_from",
            [asset_id],
        ).fetchall()
    ]


def machine_calibration(conn, asset_id: str) -> Calibration | None:
    rows = conn.execute(
        "SELECT c.idle_max_rsd, c.play_min_rsd FROM calibrations c "
        "JOIN machines m USING (machine_id) WHERE m.asset_id = ?",
        [asset_id],
    ).fetchall()
    return Calibration(idle_max_rsd=rows[0][0], play_min_rsd=rows[0][1]) if rows else None


def machine_history(
    store: Store, conn, asset_id: str, start: datetime, end: datetime, step: int, now: datetime
) -> tuple[Buckets, Series]:
    b = buckets(store, conn, start, end, step, now)
    spans = machine_spans(conn, asset_id)
    return b, history(conn, b, spans, machine_calibration(conn, asset_id), status=True)


def outlets_history(
    store: Store, conn, plug_ids: Sequence[int], start, end, step: int, now: datetime
) -> tuple[Buckets, list[Series]]:
    """Each outlet's, whatever game it had: no statuses."""
    b = buckets(store, conn, start, end, step, now)
    if step < 60:
        return b, _strip_seconds(conn, b, plug_ids)
    return b, [history(conn, b, [Span(p)], None, status=False) for p in plug_ids]


def _strip_seconds(conn, b: Buckets, plug_ids: Sequence[int]) -> list[Series]:
    """Every outlet in one read: a query an outlet reads the whole floor's
    readings for the stretch each time (1.2 s for 50 hours of a strip)."""
    sums = {p: _Sums(b, status=False) for p in plug_ids}
    newest: dict[int, tuple[int, float | None, datetime]] = {}
    marks = ", ".join("?" * len(plug_ids))
    rows = conn.execute(
        f"SELECT plug_id, {_index_sql(b, 'ts')} AS i, sum(watts), count(watts), max(watts), "  # noqa: S608 - numbers and markers
        # The newest reading's watts, null if it was unmeasured: plain
        # `arg_max` would pass over it to an older reading's.
        f"max(ts), arg_max_null(watts, ts) FROM readings WHERE plug_id IN ({marks}) "
        "AND ts >= ? AND ts < ? GROUP BY 1, 2 ORDER BY 1, 2",
        [*plug_ids, max(b.start - HOLD, FIRST), b.end],
    ).fetchall()
    for plug_id, i, total, count, peak, last_ts, last_watts in rows:
        if (held := newest.get(plug_id)) is not None:
            _hold_sums(b, sums[plug_id], held, i)
        sums[plug_id].add(i, total or 0.0, count, peak)
        newest[plug_id] = (i, last_watts, last_ts)
    for plug_id, held in newest.items():
        _hold_sums(b, sums[plug_id], held, b.n)
    return [sums[p].series() for p in plug_ids]


def _hold_sums(
    b: Buckets, sums: _Sums, held: tuple[int, float | None, datetime], until: int
) -> None:
    i, watts, ts = held
    j = max(i + 1, 0)
    while j < min(until, b.n) and b.at(j) < ts + HOLD:
        if watts is not None:
            sums.add(j, watts, 1, watts)
        j += 1
