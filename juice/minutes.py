"""One row a minute for every outlet: what it drew, and what it was doing.

A power graph of more than an hour or two can't be drawn from `readings`: a
month of one strip is 15M rows, and raw is pruned after 90 days. `minute_power`
is small enough to keep for good (~30M rows a year).

It covers one unbroken stretch, `[from_minute, to_minute)` in
`minute_power_span`, growing at both ends:

* `refresh`, with the other rollups every minute, adds the minutes that have
  finished, and does again those that readings arrived late for.
* `backfill` reaches back towards the oldest reading, a few hours at a time
  while the museum is closed. Pruning waits for it (`Store.prunable_before`).

The status is `juice.status`'s, from the classifier the floor uses, under the
calibration of the game the outlet held then. It stays as it was worked out: a
later calibration doesn't rewrite it, unlike play hours. No row means no
reading: juice could not reach the outlet.
"""

from __future__ import annotations

import json
from collections import Counter, defaultdict
from collections.abc import Sequence
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import duckdb

from juice.state import OFF_WATTS, Activity, Calibration, classify
from juice.status import Status
from juice.store import MINUTES_DESPIKE, MINUTES_HORIZON, MINUTES_WARMUP, Store

MINUTE = timedelta(minutes=1)
# Classified from the hour before, as the floor is, and read from a little
# further back for the readings that smooth a dip (`store.MINUTES_WARMUP`).
HORIZON = MINUTES_HORIZON
WARMUP = MINUTES_WARMUP
# What a database without any gets at once; `backfill` does the rest.
FIRST_PASS = timedelta(hours=2)
# Read and written at a time. An hour of the floor is ~200k readings, and half
# a second of classifying.
SLICE = timedelta(hours=6)

_CLOSED_FROM, _CLOSED_UNTIL = 23, 8  # hours of the museum's day
_LOCAL_TZ = ZoneInfo("America/Chicago")

_READ = """
SELECT plug_id, list(ts ORDER BY ts), list(watts ORDER BY ts), list(relay_on ORDER BY ts),
       list(amps ORDER BY ts)
FROM readings
WHERE ts >= ?::TIMESTAMP AND ts < ?::TIMESTAMP
GROUP BY plug_id
"""

# One JSON parameter: DuckDB's client takes 0.2 ms over every value of a list.
_WRITE = """
INSERT INTO minute_power (plug_id, minute, avg_watts, peak_watts, status, avg_amps, peak_amps)
SELECT * FROM (
    SELECT unnest((j->0)::SMALLINT[]) AS plug_id, unnest((j->1)::TIMESTAMP[]) AS minute,
           unnest((j->2)::FLOAT[]), unnest((j->3)::FLOAT[]), unnest((j->4)::VARCHAR[]),
           unnest((j->5)::FLOAT[]), unnest((j->6)::FLOAT[])
    FROM (SELECT ?::JSON AS j)
)
ORDER BY minute, plug_id
"""

# The game's calibration, and when the outlet held it.
_Period = tuple[datetime, datetime, Calibration]


def rewrite_from(late: datetime) -> datetime:
    """The first minute a reading arriving late can change: a dip is smoothed
    by the readings after it too (`MINUTES_DESPIKE`)."""
    return _minute(late) - MINUTES_DESPIKE


def museum_closed(now: datetime) -> bool:
    hour = now.astimezone(_LOCAL_TZ).hour
    return hour >= _CLOSED_FROM or hour < _CLOSED_UNTIL


def refresh(store: Store, conn: duckdb.DuckDBPyConnection | None = None) -> int:
    """Add the minutes that have finished. Returns the rows written."""
    c = store._require_conn(conn)
    latest = c.execute("SELECT MAX(ts) FROM readings").fetchall()[0][0]
    if latest is None:
        return 0
    # A minute waits for the whole of the next one: the classifier smooths a
    # dip by looking at the readings after it.
    end = _minute(latest) - MINUTE
    span = store.minutes_covered(c)
    first = store.first_whole_minute(c)
    if span is None:
        start = max(first, end - FIRST_PASS)
    else:
        start = span[1]
        late = store.pending_backfill_start(c)
        if late is not None:
            start = min(start, rewrite_from(late))
        start = max(start, span[0], first)
    written = 0
    while start < end:
        stop = min(start + SLICE, end)
        written += _write(store, c, start, stop)
        start = stop
    return written


def backfill(
    store: Store, conn: duckdb.DuckDBPyConnection | None = None, reach: timedelta = SLICE
) -> bool:
    """Reach `reach` further back. False when there was nothing left to do."""
    c = store._require_conn(conn)
    span = store.minutes_covered(c)
    if span is None:
        return False
    start = max(store.first_whole_minute(c), span[0] - reach)
    if start >= span[0]:
        return False
    _write(store, c, start, span[0])
    return True


def _write(store: Store, c: duckdb.DuckDBPyConnection, start: datetime, end: datetime) -> int:
    rows = _rows(c, start, end)
    with store._tx(c):
        c.execute("DELETE FROM minute_power WHERE minute >= ? AND minute < ?", [start, end])
        if rows:
            c.execute(_WRITE, [json.dumps(list(zip(*rows, strict=True)), default=str)])
        c.execute(
            "INSERT INTO minute_power_span VALUES (1, ?, ?) ON CONFLICT (id) DO UPDATE SET "
            "from_minute = least(from_minute, excluded.from_minute), "
            "to_minute = greatest(to_minute, excluded.to_minute)",
            [start, end],
        )
    return len(rows)


_Row = tuple[int, datetime, float | None, float | None, Status, float | None, float | None]


def _rows(c: duckdb.DuckDBPyConnection, start: datetime, end: datetime) -> list[_Row]:
    calibrations = _calibrations(c)
    found: list[_Row] = []
    result = c.execute(_READ, [start - WARMUP, end + MINUTE])
    # An outlet at a time: turning the lot into Python lists at once holds the
    # interpreter lock long enough to stall the event loop (0.4 s for 6 hours).
    while row := result.fetchone():
        plug_id, times, watts, relays, amps = row
        # Nearly always one; two when the outlet changed games in the slice.
        for since, until, calibration in _periods(calibrations[plug_id], start, end):
            found += minute_rows(
                plug_id, times, watts, relays, calibration, since, until, amps=amps
            )
    return found


def minute_rows(
    plug_id: int,
    times: Sequence[datetime],
    watts: Sequence[float | None],
    relays: Sequence[bool | None],
    calibration: Calibration | None,
    start: datetime,
    end: datetime,
    *,
    amps: Sequence[float | None] | None = None,
) -> list[_Row]:
    activities = (
        classify(watts, calibration, times=times, horizon=HORIZON)
        if calibration
        else [None] * len(watts)
    )
    minutes: dict[datetime, list[int]] = defaultdict(list)
    for i, ts in enumerate(times):
        if start <= ts < end:
            minutes[_minute(ts)].append(i)
    rows: list[_Row] = []
    for minute, samples in minutes.items():
        votes = Counter(reading_status(watts[i], relays[i], activities[i]) for i in samples)
        rows.append(
            (
                plug_id,
                minute,
                *_average_and_peak(watts, samples),
                votes.most_common(1)[0][0],
                *(_average_and_peak(amps, samples) if amps is not None else (None, None)),
            )
        )
    return rows


def _average_and_peak(
    values: Sequence[float | None], samples: Sequence[int]
) -> tuple[float | None, float | None]:
    measured = [v for i in samples if (v := values[i]) is not None]
    return (sum(measured) / len(measured) if measured else None, max(measured, default=None))


def reading_status(watts: float | None, relay: bool | None, activity: Activity | None) -> Status:
    """`juice.status`'s answer for one stored reading, cheap enough for millions.

    The cloud collector, until September 2026, stored no relay, and wrote 0 W
    for an outlet that was off.
    """
    on = relay if relay is not None else watts != 0
    if not on:
        return "off"
    if watts is not None and watts < OFF_WATTS:
        return "no_draw"
    match activity:
        case None:
            return "powered"
        case Activity.ATTRACT:
            return "attract"
        case Activity.PLAYING:
            return "playing"
        case Activity.ABANDONED:
            return "abandoned"


def _calibrations(c: duckdb.DuckDBPyConnection) -> dict[int, list[_Period]]:
    periods: dict[int, list[_Period]] = defaultdict(list)
    for plug_id, since, until, idle_max, play_min in c.execute(
        "SELECT plug_id, assigned_from, assigned_until, idle_max_rsd, play_min_rsd "
        "FROM assignments JOIN calibrations USING (machine_id) ORDER BY assigned_from"
    ).fetchall():
        calibration = Calibration(idle_max_rsd=idle_max, play_min_rsd=play_min)
        periods[plug_id].append((since, until or datetime.max, calibration))
    return periods


def _periods(
    periods: Sequence[_Period], start: datetime, end: datetime
) -> list[tuple[datetime, datetime, Calibration | None]]:
    """`start` to `end`, cut where the calibration changes, at whole minutes."""
    out: list[tuple[datetime, datetime, Calibration | None]] = []
    at = start
    for since, until, calibration in periods:
        a, b = max(at, _minute(since)), min(end, _minute(until))
        if a >= b:
            continue
        if at < a:
            out.append((at, a, None))
        out.append((a, b, calibration))
        at = b
    if at < end:
        out.append((at, end, None))
    return out


def _minute(ts: datetime) -> datetime:
    return ts.replace(second=0, microsecond=0)
