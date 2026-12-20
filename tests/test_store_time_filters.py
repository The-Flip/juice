"""Queries that filter readings by time must let DuckDB skip the old ones.

Compare the naive `readings.ts` with a timezone-aware value and DuckDB casts the
column, which turns off the per-block min/max and reads the whole table. The
answer is the same, so only the plan shows it. In December 2026, at 425M rows,
it held the event loop for 20 s at every start and cost a minute of every
rollup pass.
"""

from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta, timezone

import pytest

from juice.state import Calibration
from juice.store import Store


class Spy:
    """The store's connection, noting the plan of everything that reads `readings`."""

    def __init__(self, conn) -> None:
        self._conn = conn
        self.plans: list[str] = []

    def execute(self, sql, params=None):
        if re.search(r"(FROM|JOIN) readings", sql):
            self.plans.append(
                self._conn.execute(f"EXPLAIN (FORMAT json) {sql}", params).fetchall()[0][1]
            )
        return self._conn.execute(sql, params)

    def __getattr__(self, name):
        return getattr(self._conn, name)


@pytest.fixture
def store():
    with Store(":memory:") as s:
        plug = s.ensure_plug("STRIP", "STRIP00", "Godzilla - M0001")
        machine = s.ensure_machine("M0001", "Godzilla")
        now = datetime.now(UTC)
        s.update_assignment(plug, machine, now - timedelta(days=3))
        s.set_calibration(machine, Calibration(idle_max_rsd=0.05, play_min_rsd=0.15))
        s._conn.execute(
            "INSERT INTO readings SELECT ts, ?, 100, 120, 1, 1, true "
            "FROM range(?::TIMESTAMP, ?::TIMESTAMP, INTERVAL 1 MINUTE) g(ts)",
            [plug, (now - timedelta(days=3)).replace(tzinfo=None), now.replace(tzinfo=None)],
        )
        # A finished stay on an earlier outlet, for the other half of the rebuild.
        old = s.ensure_plug("STRIP", "STRIP01", "")
        s._conn.execute(
            "INSERT INTO assignments VALUES (?, ?, ?, ?)",
            [old, machine, datetime(2026, 8, 1), datetime(2026, 8, 2)],
        )
        yield s


SINCE = datetime.now(UTC) - timedelta(hours=1)


@pytest.mark.parametrize(
    "query",
    [
        lambda s: s.get_recent_watts(1),
        lambda s: s.get_readings_since(1, SINCE),
        lambda s: s.list_unassigned_outlets(),
        lambda s: s.refresh_power_baselines(),
        lambda s: s.refresh_hourly_usage(),
        lambda s: s.refresh_hourly_strip_peak(),
        lambda s: s.refresh_hourly_circuit_peak(),
        lambda s: s.refresh_hourly_play_seconds(),
        lambda s: s.rebuild_play_hours(1),
    ],
    ids=[
        "recent_watts",
        "readings_since",
        "unassigned_outlets",
        "baselines",
        "usage",
        "strip_peak",
        "circuit_peak",
        "play_seconds",
        "rebuild_play_hours",
    ],
)
def test_the_time_filter_does_not_cast_the_column(store: Store, query) -> None:
    for refresh in ("usage", "strip_peak", "play_seconds"):
        getattr(store, f"refresh_hourly_{refresh}")()  # so each refresh has a window
    real, store._conn = store._conn, Spy(store._conn)
    try:
        query(store)
        plans = store._conn.plans
    finally:
        store._conn = real
    assert plans
    for plan in plans:
        assert not re.search(r"CAST\((\w+\.)?ts AS TIMESTAMP WITH TIME ZONE\)", plan), plan


def test_the_window_is_the_same_instant_in_any_zone(store: Store) -> None:
    since = datetime.now(UTC) - timedelta(minutes=30, seconds=30)
    naive = store.get_readings_since(1, since.replace(tzinfo=None))
    assert len(naive) == 30
    assert store.get_readings_since(1, since) == naive
    central = timezone(timedelta(hours=-6))  # not the host's zone, which is UTC in CI
    assert store.get_readings_since(1, since.astimezone(central)) == naive
    assert len(store.get_recent_watts(1, seconds=1830)) in (30, 31)
