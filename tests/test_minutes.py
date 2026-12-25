"""`minute_power`: one row a minute per outlet, for graphs of more than an hour."""

from __future__ import annotations

import math
from datetime import UTC, datetime, timedelta

import duckdb
import pytest

from juice import minutes, rollups
from juice.readings import PlugReading
from juice.state import Activity, Calibration, classify
from juice.status import derive_status, read_axes
from juice.store import Store

T0 = datetime(2026, 12, 1, 18, 0)  # naive UTC, as stored
CALIBRATION = Calibration(idle_max_rsd=None, play_min_rsd=10.0)
SECOND, MINUTE, HOUR = timedelta(seconds=1), timedelta(minutes=1), timedelta(hours=1)


@pytest.fixture
def store():
    with Store(":memory:") as s:
        yield s


@pytest.fixture
def plug(store: Store) -> int:
    return store.ensure_plug("STRIP", "00", "Game - M0001", has_emeter=True)


def _assign(store: Store, plug: int, asset: str, at: datetime, calibration=CALIBRATION) -> int:
    game = store.ensure_machine(asset, asset)
    store.update_assignment(plug, game, at.replace(tzinfo=UTC))
    store.set_calibration(game, calibration)
    return game


def _read(store, plug, start, watts, *, amps=None, relay=True, every=SECOND) -> None:
    # In one statement: a row at a time is a few hundred a second.
    store._conn.execute(
        "INSERT INTO readings (ts, plug_id, watts, amps, relay_on) "
        "SELECT unnest(?::TIMESTAMP[]), ?, unnest(?::FLOAT[]), unnest(?::FLOAT[]), ?",
        [
            [start + i * every for i in range(len(watts))],
            plug,
            watts,
            amps or [None] * len(watts),
            relay,
        ],
    )


def _steady(seconds: int, watts: float = 100.0) -> list[float]:
    return [watts + (i % 2) * 0.5 for i in range(seconds)]


def _busy(seconds: int) -> list[float]:
    return [150 + 60 * math.sin(i / 3) for i in range(seconds)]


def _late(store: Store, oldest: datetime) -> None:
    store._conn.execute(
        "INSERT INTO ingest_backfill SELECT coalesce(max(id), 0) + 1, ? FROM ingest_backfill",
        [oldest],
    )


def _minute(at: datetime) -> datetime:
    return at.replace(second=0, microsecond=0)


def _rows(store: Store) -> list[tuple]:
    return store._conn.execute(
        "SELECT plug_id, minute, avg_watts, peak_watts, status FROM minute_power ORDER BY ALL"
    ).fetchall()


def _amps(store: Store) -> dict[datetime, tuple[float | None, float | None]]:
    rows = store._conn.execute("SELECT minute, avg_amps, peak_amps FROM minute_power").fetchall()
    return {minute: (avg, peak) for minute, avg, peak in rows}


def _statuses(store: Store) -> dict[datetime, str]:
    return {r[1]: r[4] for r in _rows(store)}


class TestAMinute:
    def test_has_the_average_the_peak_and_the_status(self, store: Store, plug: int) -> None:
        _read(store, plug, T0, [100.0] * 59 + [400.0] + [100.0] * 120)
        minutes.refresh(store)
        assert _rows(store)[0] == (plug, T0, pytest.approx(105), 400, "powered")

    def test_has_the_average_and_the_peak_current(self, store: Store, plug: int) -> None:
        amps = [1.0] * 58 + [4.0, None] + [1.0] * 120
        _read(store, plug, T0, [100.0] * 180, amps=amps)
        minutes.refresh(store)
        # The unmeasured second counts for nothing, rather than as zero.
        assert _amps(store)[T0] == (pytest.approx(62 / 59), 4.0)

    def test_without_a_current_measured_has_none(self, store: Store, plug: int) -> None:
        _read(store, plug, T0, [100.0] * 180)
        minutes.refresh(store)
        assert _amps(store)[T0] == (None, None)

    def test_waits_until_the_next_one_is_over(self, store: Store, plug: int) -> None:
        _read(store, plug, T0, _steady(119))
        minutes.refresh(store)
        assert _rows(store) == []
        _read(store, plug, T0 + 2 * MINUTE, _steady(1))
        minutes.refresh(store)
        assert list(_statuses(store)) == [T0]

    @pytest.mark.parametrize(
        ("watts", "relay", "status"),
        [
            (0.0, False, "off"),
            (0.0, True, "no_draw"),
            (None, True, "powered"),
            # The cloud collector stored no relay, and 0 W for off.
            (0.0, None, "off"),
            (0.5, None, "no_draw"),
        ],
    )
    def test_names_what_is_not_an_activity(
        self, store: Store, plug: int, watts, relay, status
    ) -> None:
        _assign(store, plug, "M0001", T0)
        _read(store, plug, T0, [watts] * 180, relay=relay)
        minutes.refresh(store)
        assert set(_statuses(store).values()) == {status}

    def test_without_a_reading_has_no_row(self, store: Store, plug: int) -> None:
        _read(store, plug, T0, _steady(60))
        _read(store, plug, T0 + 5 * MINUTE, _steady(180))
        minutes.refresh(store)
        assert list(_statuses(store)) == [T0, T0 + 5 * MINUTE]

    def test_of_an_outlet_that_changed_games_uses_the_game_it_held(
        self, store: Store, plug: int
    ) -> None:
        never = Calibration(idle_max_rsd=None, play_min_rsd=10_000.0)
        _assign(store, plug, "M0001", T0, never)
        _assign(store, plug, "M0002", T0 + 10 * MINUTE)
        _read(store, plug, T0, _busy(20 * 60))
        minutes.refresh(store)
        got = _statuses(store)
        assert got[T0 + 5 * MINUTE] == "attract"
        assert got[T0 + 15 * MINUTE] == "playing"


@pytest.mark.parametrize("relay", [True, False])
@pytest.mark.parametrize("watts", [None, 0.0, 0.5, 80.0])
@pytest.mark.parametrize("activity", [None, *Activity])
def test_the_status_is_the_one_the_floor_shows(relay, watts, activity) -> None:
    """`reading_status` repeats `juice.status` to be fast, so it must agree."""
    reading = PlugReading(
        child_id="00", is_on=relay, watts=watts, voltage=120, amps=0, total_kwh=0, alias=""
    )
    # The classifier gives no activity to a reading that measured nothing.
    activity = activity if watts is not None else None
    axes = read_axes(reading, has_emeter=True, offline=False, activity=activity)
    assert minutes.reading_status(watts, relay, activity) == derive_status(axes)


class TestWhatItCovers:
    def test_passes_join_up_and_agree_with_classifying_it_all_at_once(
        self, store: Store, plug: int
    ) -> None:
        _assign(store, plug, "M0001", T0)
        watts = (_steady(300) + _busy(240) + _steady(60)) * 18  # three hours
        _read(store, plug, T0, watts)
        minutes.refresh(store)
        assert min(_statuses(store)) > T0, "the first pass starts recent"
        while minutes.backfill(store, reach=20 * MINUTE):
            pass

        activities = classify(watts, CALIBRATION)
        got = _statuses(store)
        assert list(got) == [T0 + i * MINUTE for i in range(178)]
        for i, status in enumerate(got.values()):
            said = [a.value for a in activities[i * 60 : i * 60 + 60] if a]
            assert status == max(set(said), key=said.count)

    def test_a_pass_remembers_what_the_classifier_does(self, store: Store, plug: int) -> None:
        # The classifier keeps its last 30 drawing samples across any stretch
        # of zeros, so a pass must look back as far as the floor's own hour.
        _assign(store, plug, "M0001", T0)
        every = 2 * SECOND  # the old collector's pace
        before = [100.0] * 30 + [0.0] * 390  # a minute drawing, 13 minutes not
        _read(store, plug, T0, before, every=every)
        minutes.refresh(store)
        after = [200.0] * 90  # from 14:00, steady
        _read(store, plug, T0 + len(before) * every, after, every=every)
        minutes.refresh(store)

        activities = classify(before + after, CALIBRATION)
        said = [a.value for a in activities[420:450] if a]  # the minute from 14:00
        assert _statuses(store)[T0 + 14 * MINUTE] == max(set(said), key=said.count)

    def test_a_minute_is_the_same_whichever_pass_wrote_it(self, store: Store, plug: int) -> None:
        # Past an hour the floor has forgotten, so a long pass must forget too.
        every = 2 * SECOND
        before = [100.0] * 30 + [0.0] * 2100  # a minute drawing, 70 minutes not
        after = [200.0] * 90
        resumed = T0 + len(before) * every

        _assign(store, plug, "M0001", T0)
        _read(store, plug, T0, before + after, every=every)
        minutes.refresh(store)  # one pass over the lot
        in_one = _statuses(store)[_minute(resumed)]

        with Store(":memory:") as other:
            again = other.ensure_plug("STRIP", "00", "Game - M0001", has_emeter=True)
            _assign(other, again, "M0001", T0)
            _read(other, again, T0, before, every=every)
            minutes.refresh(other)
            _read(other, again, resumed, after, every=every)
            minutes.refresh(other)  # a pass that starts near the resumed readings
            assert _statuses(other)[_minute(resumed)] == in_one

    def test_a_pass_reads_what_its_first_readings_are_despiked_from(
        self, store: Store, plug: int
    ) -> None:
        # A dip is smoothed by the readings either side of it, so the readings
        # at the start of a pass's warm-up need the ones before it too.
        _assign(store, plug, "M0001", T0)
        every = 15 * SECOND  # an outlet reporting slowly
        at = T0 + 2 * HOUR  # the minute in question
        edge = at - minutes.HORIZON
        _read(store, plug, edge - 5 * every, [100.0] * 5 + [20.0], every=every)
        _read(store, plug, edge + every, [0.0] * 239, every=every)  # an hour of nothing
        _read(store, plug, at, [100.0])
        _read(store, plug, at + MINUTE, [0.0] * 3, every=MINUTE)

        def status(start: datetime) -> str:
            rows = minutes._rows(store._conn, start, at + MINUTE)
            return next(r[4] for r in rows if r[1] == at)

        assert status(at) == status(at - HOUR)

    def test_energy_matches_the_readings(self, store: Store, plug: int) -> None:
        watts = _busy(3600)
        _read(store, plug, T0, watts)
        minutes.refresh(store)
        assert sum(r[2] for r in _rows(store)) == pytest.approx(sum(watts[:-120]) / 60, rel=1e-4)

    def test_readings_that_arrive_late_are_put_in(self, store: Store, plug: int) -> None:
        _read(store, plug, T0, _steady(600))
        _read(store, plug, T0 + HOUR, _steady(600))
        minutes.refresh(store)
        gap = T0 + 10 * MINUTE
        assert gap not in _statuses(store)

        _read(store, plug, gap, _steady(50 * 60))
        _late(store, gap)
        minutes.refresh(store)
        got = [r[1] for r in _rows(store)]
        assert got == [T0 + i * MINUTE for i in range(68)], "each once, and none missing"

    def test_late_readings_rewrite_the_minutes_they_smooth(self, store: Store, plug: int) -> None:
        # A dip is smoothed by the five readings after it too, so a late
        # reading can change readings before it: their minutes are redone.
        _read(store, plug, T0, _steady(600))
        _read(store, plug, T0 + HOUR, _steady(600))
        minutes.refresh(store)
        gap = T0 + 10 * MINUTE
        store._conn.execute("DELETE FROM minute_power WHERE minute >= ?", [T0 + 5 * MINUTE])

        _read(store, plug, gap, _steady(50 * 60))
        _late(store, gap)
        minutes.refresh(store)
        assert T0 + 5 * MINUTE in _statuses(store)

    def test_late_readings_rewrite_the_current_too(self, store: Store, plug: int) -> None:
        half = timedelta(milliseconds=500)
        _read(store, plug, T0, _steady(600), amps=[1.0] * 600)
        minutes.refresh(store)
        _read(store, plug, T0 + half, _steady(600), amps=[3.0] * 600)
        _late(store, T0)
        minutes.refresh(store)
        assert _amps(store)[T0 + MINUTE] == (pytest.approx(2.0), 3.0)

    def test_readings_older_than_all_of_it_are_left_to_the_backfill(
        self, store: Store, plug: int
    ) -> None:
        _read(store, plug, T0, _steady(600))
        minutes.refresh(store)
        _read(store, plug, T0 - HOUR, _steady(600))
        _late(store, T0 - HOUR)
        minutes.refresh(store)
        assert min(_statuses(store)) == T0
        assert minutes.backfill(store)
        assert min(_statuses(store)) == T0 - HOUR
        assert not minutes.backfill(store), "there is nothing further back"

    def test_minutes_whose_readings_were_pruned_are_kept(self, store: Store, plug: int) -> None:
        _read(store, plug, T0, _steady(600))
        minutes.refresh(store)
        before = _rows(store)
        store.prune_readings(T0 + 5 * MINUTE + 30 * SECOND)
        _late(store, T0)
        minutes.refresh(store)
        assert not minutes.backfill(store)
        assert _rows(store) == before

    def test_the_backfill_waits_for_the_first_pass(self, store: Store) -> None:
        assert not minutes.backfill(store)
        assert minutes.refresh(store) == 0


@pytest.mark.parametrize(("hour", "closed"), [(22, False), (23, True), (3, True), (8, False)])
def test_the_museum_is_closed_at_night(hour: int, closed: bool) -> None:
    local = datetime(2026, 12, 1, hour, 30, tzinfo=minutes._LOCAL_TZ)
    assert minutes.museum_closed(local.astimezone(UTC)) is closed


@pytest.mark.parametrize("closed", [True, False])
async def test_the_loop_reaches_back_only_while_closed(
    store: Store, plug: int, monkeypatch, closed: bool
) -> None:
    import asyncio

    _read(store, plug, T0, [100.0] * 240, every=MINUTE)
    monkeypatch.setattr(minutes, "museum_closed", lambda _now: closed)
    worker = rollups.RollupWorker(store)
    passes = asyncio.Event()
    real = worker.refresh_baselines

    async def baselines() -> None:
        await real()
        passes.set()

    monkeypatch.setattr(worker, "refresh_baselines", baselines)
    task = asyncio.create_task(rollups.rollup_loop(store, worker))
    try:
        await asyncio.wait_for(passes.wait(), 10)
    finally:
        task.cancel()
        worker.close()
    assert (min(_statuses(store)) == T0) is closed


def test_a_database_from_before_the_current_keeps_its_minutes(tmp_path) -> None:
    path = str(tmp_path / "old.duckdb")
    with duckdb.connect(path) as old:
        old.execute(
            "CREATE TABLE minute_power (plug_id SMALLINT NOT NULL, minute TIMESTAMP NOT NULL, "
            "avg_watts FLOAT, peak_watts FLOAT, status VARCHAR NOT NULL)"
        )
        old.execute("INSERT INTO minute_power VALUES (1, ?, 100, 120, 'attract')", [T0])
    for _ in range(2):  # opening it again changes nothing
        with Store(path) as store:
            assert _rows(store) == [(1, T0, 100, 120, "attract")]
            assert _amps(store) == {T0: (None, None)}
    with Store(path) as store:
        plug = store.ensure_plug("STRIP", "00", "Game - M0001", has_emeter=True)
        _read(store, plug, T0 + HOUR, _steady(180), amps=[1.5] * 180)
        minutes.refresh(store)
        assert _amps(store)[T0 + HOUR] == (1.5, 1.5)
