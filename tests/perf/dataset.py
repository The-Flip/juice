"""A database the size and shape of production's, generated inside DuckDB.

The e2e fixture supplies the floor (strips, games, calibrations, air, events);
this adds the readings, which is where the size is. Two shapes:

* `SPREAD`: 90 days, sampled thinly, and the last hour at 1 Hz. A query
  for recent data should read the same *share* of it as of production's
  hundreds of millions of rows, at a size the normal test run can afford.
* `dense(rows)`: 1 Hz throughout, as tap sends it, for the timed tests.
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from juice import minutes
from juice.calibration_labels import COPY_GIVE_UP
from juice.rollups import RETRO_PLAY_HOURS_MIGRATION
from juice.store import Store
from tests.e2e import seed

LIVE = timedelta(hours=1)
OUTLETS = 55  # production's, for sizing; the fixture's floor decides the real number


@dataclass(frozen=True)
class Shape:
    days: float
    step_s: int


SPREAD = Shape(days=90, step_s=90)


def dense(rows: int) -> Shape:
    return Shape(days=rows / OUTLETS / 86_400, step_s=1)


# Off overnight; otherwise a steady draw with the flicker the classifier looks
# for in one minute out of five. Ordered by time, as tap writes them, or the
# per-block min/max that lets DuckDB skip old rows would be worthless.
_READINGS = """
INSERT INTO readings
SELECT ts, plug_id, w, 120, w / 120, 0, w > 0
FROM (
    SELECT ts, plug_id,
           CASE WHEN hour(ts) BETWEEN 6 AND 15 AND ts < ?::TIMESTAMP THEN 0
                ELSE 80 + plug_id + (hash(ts, plug_id) % 100) / 100.0
                     * CASE WHEN (minute(ts) + plug_id) % 5 = 0 THEN 60 ELSE 2 END
           END::FLOAT AS w
    FROM range(?::TIMESTAMP, ?::TIMESTAMP, to_seconds(?)) t(ts), plugs
    WHERE has_emeter
)
ORDER BY ts, plug_id
"""

_AIR = """
INSERT INTO air_readings
SELECT ts, mac, 22, 50, 800, 10, 12, 90, 45, 100
FROM range(?::TIMESTAMP, ?::TIMESTAMP, INTERVAL 15 MINUTE) t(ts), air_sensors
"""

_PLAY = """
INSERT INTO hourly_play_seconds
SELECT machine_id, ts, 600, 3600
FROM range(date_trunc('hour', ?::TIMESTAMP), ?::TIMESTAMP, INTERVAL 1 HOUR) t(ts), calibrations
"""


# Production has done its backfill, and classifying 90 days here would take minutes.
_MINUTES = """
INSERT INTO minute_power (plug_id, minute, avg_watts, peak_watts, status, avg_amps, peak_amps)
SELECT plug_id, date_trunc('minute', ts) AS minute, avg(watts), max(watts),
       CASE WHEN max(watts) = 0 THEN 'off' ELSE 'attract' END, avg(amps), max(amps)
FROM readings WHERE ts < ?::TIMESTAMP
GROUP BY ALL ORDER BY minute, plug_id
"""


def build(path: str, shape: Shape, now: datetime | None = None) -> None:
    """Write the database to `path`, which must not exist."""
    now = (now or datetime.now(UTC)).replace(microsecond=0)
    rng = random.Random(seed.SEED)
    live = now - LIVE
    with Store(path) as store:
        strips, _singles = seed._seed_topology(store, rng, now)
        conn = store._conn
        conn.execute("UPDATE assignments SET assigned_from = ?", [_naive(now - timedelta(days=90))])
        start = start_of_all = now - timedelta(days=shape.days)
        while start < now:
            # A day at a time keeps the sort in memory. The live hour gets a
            # chunk of its own because its step differs.
            end = min(start + timedelta(days=1), live if start < live else now)
            step = shape.step_s if start < live else 1
            conn.execute(_READINGS, [_naive(live), _naive(start), _naive(end), step])
            start = end
        for mac, name in seed.AIR_SENSORS:
            store.ensure_air_sensor(mac, name, online=True, seen_ts=now)
        conn.execute(_AIR, [_naive(now - timedelta(days=90)), _naive(now)])
        seed._seed_power_events(store, rng, strips, now)
        seed._seed_calibration(store, strips, now)
        store.copy_labelled_samples(now=now, give_up=COPY_GIVE_UP)
        store.refresh_hourly_usage()
        store.refresh_hourly_strip_peak()
        store.refresh_hourly_circuit_peak()
        # Up to the last two days, which a refresh recomputes. Classifying all 90
        # takes minutes and is something production never does.
        if shape.days > 2:
            conn.execute(_PLAY, [_naive(start_of_all), _naive(now - timedelta(days=2))])
        store.refresh_hourly_play_seconds()
        store.refresh_power_baselines()
        if shape.days > 2:
            upto = _naive((now - timedelta(days=2)).replace(second=0))
            conn.execute(_MINUTES, [upto])
            conn.execute(
                "INSERT INTO minute_power_span SELECT 1, date_trunc('minute', min(ts)), ? "
                "FROM readings",
                [upto],
            )
        minutes.refresh(store)
        # Long done in production; left unset, startup would rebuild everything.
        store.mark_migration(RETRO_PLAY_HOURS_MIGRATION)
        conn.execute("CHECKPOINT")


def _naive(ts: datetime) -> datetime:
    return ts.astimezone(UTC).replace(tzinfo=None)
