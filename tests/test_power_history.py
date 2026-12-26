"""The power graphs' history: `juice.power_history` and the two routes over it."""

from __future__ import annotations

import math
from datetime import UTC, datetime, timedelta

import msgspec
import pytest
from aiohttp.test_utils import TestClient, TestServer

from juice import minutes
from juice.api.v2.wire import RESPONSES
from juice.chart import ChartWorker
from juice.floor_state import FloorState
from juice.power_history import FIRST, MAX_POINTS, align
from juice.server import create_app
from juice.state import Calibration
from juice.store import Store

DEV = "STRIP"
T0 = datetime(2026, 12, 1, 18, 0)  # naive UTC, as stored; noon in Chicago
SECOND, MINUTE, HOUR = timedelta(seconds=1), timedelta(minutes=1), timedelta(hours=1)
PLAYS = Calibration(idle_max_rsd=None, play_min_rsd=10.0)


@pytest.fixture
def store():
    with Store(":memory:") as s:
        yield s


def _plug(store: Store, n: int, alias: str = "") -> int:
    return store.ensure_plug(DEV, f"{DEV}{n:02d}", alias, has_emeter=True)


def _game(store: Store, plug: int, asset: str, since: datetime, until: datetime | None = None):
    game = store.ensure_machine(asset, f"Game {asset}")
    store.update_assignment(plug, game, since.replace(tzinfo=UTC))
    if until is not None:
        store._conn.execute(
            "UPDATE assignments SET assigned_until = ? WHERE plug_id = ? AND machine_id = ?",
            [until, plug, game],
        )
    store.set_calibration(game, PLAYS)
    return game


def _read(store, plug, start, watts, *, relay=True, every=SECOND) -> None:
    store._conn.execute(
        "INSERT INTO readings (ts, plug_id, watts, relay_on) "
        "SELECT unnest(?::TIMESTAMP[]), ?, unnest(?::FLOAT[]), ?",
        [[start + i * every for i in range(len(watts))], plug, watts, relay],
    )


def _busy(seconds: int) -> list[float]:
    return [150 + 60 * math.sin(i / 3) for i in range(seconds)]


def _z(ts: datetime) -> str:
    return ts.replace(tzinfo=UTC).isoformat().replace("+00:00", "Z")


def _state(store: Store) -> FloorState:
    state = FloorState()
    for plug_id, device_id, child_id, alias in store._conn.execute(
        "SELECT plug_id, device_id, child_id, alias FROM plugs"
    ).fetchall():
        state.plugs[plug_id] = (device_id, child_id, alias)
    for plug_id, asset, name in store._conn.execute(
        "SELECT a.plug_id, m.asset_id, m.name FROM assignments a JOIN machines m "
        "USING (machine_id) WHERE a.assigned_until IS NULL"
    ).fetchall():
        state.assignments[plug_id] = (name, asset, None)
    return state


async def _get(store: Store, path: str, *, login: bool = True, now: datetime | None = None):
    """The route's status and body, decoded strictly into its wire type."""
    app = create_app(_state(store), store, dev_auth=True)
    if now is not None:
        _clock(app, now)
    async with TestClient(TestServer(app)) as client:
        if login:
            await client.get("/login")
        resp = await client.get(path)
        body = await resp.read()
    if resp.status != 200:
        return resp.status, msgspec.json.decode(body)
    route = "GET /api/v2/" + (
        "machines/{asset_id}/power" if "/machines/" in path else "strips/{device_id}/power"
    )
    return 200, msgspec.json.decode(body, type=RESPONSES[route], strict=True)


def _clock(app, now: datetime) -> None:
    """Pretend it is `now`: the routes stop at now, and say so."""
    worker: ChartWorker = app["chart_worker"]
    real = worker.call

    async def call(fn, *args):
        return await real(fn, *args[:-1], now)

    worker.call = call  # type: ignore[method-assign]


def _power(asset="M0001", start=T0, end=T0 + HOUR, step=60) -> str:
    return f"/api/v2/machines/{asset}/power?start={_z(start)}&end={_z(end)}&step={step}"


class TestAGame:
    async def test_by_the_second_from_its_readings(self, store: Store) -> None:
        plug = _plug(store, 0)
        _game(store, plug, "M0001", T0 - HOUR)
        _read(store, plug, T0, [100.0, 200.0, 300.0, 400.0], every=2 * SECOND)
        status, got = await _get(store, _power(end=T0 + 10 * SECOND, step=2), now=T0 + HOUR)
        assert status == 200
        assert got.start == "2026-12-01T18:00:00+00:00" and got.step == 2
        assert got.avg_watts == [100, 200, 300, 400, 400]
        assert None not in got.status, "each has the status its readings had"

    async def test_a_reading_stands_until_the_next_for_a_while(self, store: Store) -> None:
        """The old collector wrote an outlet drawing nothing about once a minute."""
        plug = _plug(store, 0)
        _game(store, plug, "M0001", T0 - HOUR)
        _read(store, plug, T0, [0.0, 0.0], relay=False, every=60 * SECOND)
        _, got = await _get(store, _power(end=T0 + 5 * MINUTE, step=30), now=T0 + HOUR)
        assert got.avg_watts[:6] == [0, 0, 0, 0, 0, None]
        assert got.status[:6] == ["off"] * 5 + ["unreachable"]
        assert set(got.status[6:]) == {"unreachable"}

    async def test_by_the_minute_matches_by_the_second(self, store: Store) -> None:
        plug = _plug(store, 0)
        _game(store, plug, "M0001", T0 - HOUR)
        _read(store, plug, T0, _busy(3 * 3600))
        minutes.refresh(store)
        while minutes.backfill(store):
            pass
        now = T0 + 3 * HOUR
        _, fine = await _get(store, _power(end=now, step=30), now=now)
        _, minute = await _get(store, _power(end=now, step=60), now=now)
        _, hour = await _get(store, _power(end=now, step=3600), now=now)
        pairs = [(fine.avg_watts[2 * i] + fine.avg_watts[2 * i + 1]) / 2 for i in range(180)]
        assert minute.avg_watts == pytest.approx(pairs, abs=0.1)
        assert hour.avg_watts == pytest.approx(
            [sum(pairs[i * 60 : i * 60 + 60]) / 60 for i in range(3)], abs=0.1
        )
        assert set(minute.status) == {"playing"} and set(hour.status) == {"playing"}
        assert max(hour.peak_watts) == pytest.approx(210, abs=0.5)

    async def test_the_newest_minutes_come_from_its_readings(self, store: Store) -> None:
        """`minute_power` is a minute or two behind, and the graph is live."""
        plug = _plug(store, 0)
        _game(store, plug, "M0001", T0 - HOUR)
        _read(store, plug, T0, [100.0] * 600)
        minutes.refresh(store)
        assert store.minutes_covered()[1] == T0 + 8 * MINUTE
        _, got = await _get(store, _power(end=T0 + HOUR, step=300), now=T0 + 10 * MINUTE)
        assert got.avg_watts == [100, 100]
        _, got = await _get(store, _power(end=T0 + HOUR, step=60), now=T0 + 10 * MINUTE)
        assert got.avg_watts == [100] * 10

    async def test_before_the_minutes_begin_there_are_hours_without_a_status(
        self, store: Store
    ) -> None:
        plug = _plug(store, 0)
        _game(store, plug, "M0001", T0 - 30 * HOUR)
        _read(store, plug, T0 - 25 * HOUR, [120.0] * (25 * 60 + 30), every=MINUTE)
        store.refresh_hourly_usage()
        minutes.refresh(store)  # the last two hours, and no backfill yet
        start = T0 - 24 * HOUR
        _, got = await _get(store, _power(start=start, end=T0, step=3600), now=T0 + 30 * MINUTE)
        assert got.detailed_from == _z(T0 - 2 * HOUR + 28 * MINUTE).replace("Z", "+00:00")
        assert got.avg_watts == pytest.approx([120] * 24, abs=0.5)
        assert got.status[:21] == [None] * 21
        assert got.status[-1] == "attract"
        _, minute = await _get(store, _power(start=start, end=T0, step=60), now=T0 + HOUR)
        assert set(minute.avg_watts[: 20 * 60]) == {None}
        assert set(minute.status[: 20 * 60]) == {None}, "not unreachable: just not kept"

    async def test_follows_the_game_between_outlets(self, store: Store) -> None:
        a, b = _plug(store, 0), _plug(store, 1)
        _game(store, a, "M0001", T0 - HOUR, until=T0 + 2 * MINUTE)
        _game(store, b, "M0001", T0 + 2 * MINUTE)
        _game(store, a, "M0002", T0 + 2 * MINUTE)
        _read(store, a, T0, [100.0] * 300)
        _read(store, b, T0, [200.0] * 300)
        minutes.refresh(store)
        _, got = await _get(store, _power(end=T0 + 4 * MINUTE, step=60), now=T0 + HOUR)
        assert got.avg_watts == [100, 100, 200, 200]

    async def test_a_day_is_what_most_of_its_time_on_was(self, store: Store) -> None:
        plug = _plug(store, 0)
        _game(store, plug, "M0001", T0 - 30 * HOUR)
        midnight = align(T0, 86400)
        _read(store, plug, midnight, [0.0] * (20 * 60), relay=False, every=MINUTE)
        _read(store, plug, midnight + 20 * HOUR, [100.0] * (4 * 60), every=MINUTE)
        minutes.refresh(store)
        while minutes.backfill(store):
            pass
        _, got = await _get(
            store, _power(start=midnight, end=midnight + 24 * HOUR, step=86400), now=T0 + 48 * HOUR
        )
        assert got.status == ["attract"]

    async def test_days_begin_at_midnight_in_chicago(self, store: Store) -> None:
        _plug(store, 0)
        store.ensure_machine("M0001", "Game")
        _, got = await _get(store, _power(start=T0, end=T0 + HOUR, step=86400), now=T0 + HOUR)
        assert got.start == "2026-12-01T06:00:00+00:00"

    async def test_nothing_before_july(self, store: Store) -> None:
        store.ensure_machine("M0001", "Game")
        status, got = await _get(
            store, _power(start=FIRST - 48 * HOUR, end=FIRST + HOUR, step=3600), now=T0
        )
        assert got.start == _z(FIRST).replace("Z", "+00:00")
        assert len(got.avg_watts) == 1

    async def test_stops_at_now(self, store: Store) -> None:
        store.ensure_machine("M0001", "Game")
        _, got = await _get(store, _power(end=T0 + HOUR, step=60), now=T0 + 90 * SECOND)
        assert len(got.avg_watts) == 2
        assert got.now == "2026-12-01T18:01:30+00:00"

    async def test_visitors_may_see_it(self, store: Store) -> None:
        store.ensure_machine("M0001", "Game")
        status, _ = await _get(store, _power(), login=False, now=T0 + HOUR)
        assert status == 200

    @pytest.mark.parametrize(
        ("query", "says"),
        [
            ("step=60", "'start' is required"),
            (f"start=2026-12-01T18:00:00&end={_z(T0 + HOUR)}&step=60", "offset"),
            (f"start={_z(T0)}&end={_z(T0 + HOUR)}&step=7", "'step' must be one of"),
            (f"start={_z(T0)}&end={_z(T0)}&step=60", "after"),
            (f"start={_z(T0)}&end={_z(T0 + (MAX_POINTS + 1) * SECOND)}&step=1", "widen"),
            (f"start=0001-01-01T00:00:00%2B01:00&end={_z(T0)}&step=60", "'start'"),
            (f"start={_z(T0)}&end=9999-12-31T23:30:00-01:00&step=60", "'end'"),
            # Counted once aligned: back to 18:00:00, that is one more.
            (
                f"start={_z(T0 + SECOND)}&end={_z(T0 + SECOND + MAX_POINTS * MINUTE)}&step=60",
                "widen",
            ),
        ],
    )
    async def test_a_bad_question_is_a_400(self, store: Store, query: str, says: str) -> None:
        store.ensure_machine("M0001", "Game")
        status, body = await _get(store, f"/api/v2/machines/M0001/power?{query}")
        assert status == 400
        assert says in body["error"]["message"]

    async def test_as_many_steps_as_allowed_once_aligned(self, store: Store) -> None:
        store.ensure_machine("M0001", "Game")
        end = T0 + MAX_POINTS * MINUTE
        status, got = await _get(store, _power(end=end, step=60), now=end)
        assert status == 200 and len(got.avg_watts) == MAX_POINTS

    async def test_part_seconds_at_either_end(self, store: Store) -> None:
        plug = _plug(store, 0)
        _game(store, plug, "M0001", T0 - HOUR)
        _read(store, plug, T0, [100.0] * 180)
        minutes.refresh(store)
        half = timedelta(milliseconds=500)
        path = f"/api/v2/machines/M0001/power?start={_z(T0 + half)}&end={_z(T0 + MINUTE + half)}&step=60"
        _, got = await _get(store, path, now=T0 + HOUR)
        assert got.start == "2026-12-01T18:00:00+00:00", "on the grid, without the half second"
        assert got.avg_watts == [100, 100], "and the minute the half second reaches into"

    async def test_nothing_before_july_when_a_day_begins_before_it(self, store: Store) -> None:
        plug = _plug(store, 0)
        _game(store, plug, "M0001", FIRST - 48 * HOUR)
        _read(store, plug, FIRST - 5 * HOUR, [900.0] * 5 * 60, every=MINUTE)  # not to be trusted
        _read(store, plug, FIRST, [100.0] * 20 * 60, every=MINUTE)
        store.refresh_hourly_usage(lookback_hours=30)
        _, got = await _get(
            store, _power(start=FIRST, end=FIRST + 20 * HOUR, step=86400), now=FIRST + 20 * HOUR
        )
        # Days from 6 AM UTC: the first began on June 30, and has July's first hour.
        assert got.avg_watts == pytest.approx([100, 100], abs=0.5)
        assert got.peak_watts == pytest.approx([100, 100], abs=0.5)

    async def test_readings_before_july_do_not_colour_a_status_after_it(self, store: Store) -> None:
        plug = _plug(store, 0)
        _game(store, plug, "M0001", FIRST - 48 * HOUR)
        _read(store, plug, FIRST - 10 * MINUTE, _busy(600))  # would read as play
        _read(store, plug, FIRST, [100.0] * 60)  # steady: attract
        _, got = await _get(
            store, _power(start=FIRST, end=FIRST + 30 * SECOND, step=10), now=FIRST + HOUR
        )
        assert got.status == ["attract"] * 3

    async def test_a_day_the_minutes_begin_in_counts_its_hours_by_time(self, store: Store) -> None:
        plug = _plug(store, 0)
        _game(store, plug, "M0001", T0 - 48 * HOUR)
        day = align(T0 - 24 * HOUR, 86400)
        begins = day + 6 * HOUR
        store._conn.execute(
            "INSERT INTO hourly_usage SELECT ?, ? + to_hours(h), 0.1, 60, "
            "CASE h WHEN 2 THEN 900 ELSE 150 END, 150 FROM range(6) t(h)",
            [plug, day],
        )
        store._conn.execute(
            "INSERT INTO minute_power (plug_id, minute, avg_watts, peak_watts, status) SELECT ?, ? + to_minutes(m), 200, 200, 'attract' "
            "FROM range(1080) t(m)",
            [plug, begins],
        )
        store._conn.execute(
            "INSERT INTO minute_power_span VALUES (1, ?, ?)", [begins, day + 24 * HOUR]
        )
        _, got = await _get(
            store, _power(start=day, end=day + 24 * HOUR, step=86400), now=day + 30 * HOUR
        )
        assert got.avg_watts == pytest.approx([175], abs=0.1), "6 hours at 100, 18 at 200"
        assert got.peak_watts == [900], "a surge in those hours is kept"

    async def test_a_move_mid_minute_gives_the_minute_to_who_had_most_of_it(
        self, store: Store
    ) -> None:
        plug = _plug(store, 0)
        moved = T0 + 20 * SECOND
        _game(store, plug, "M0001", T0 - HOUR, until=moved)
        _game(store, plug, "M0002", moved)
        store._conn.execute(
            "INSERT INTO minute_power (plug_id, minute, avg_watts, peak_watts, status) VALUES (?, ?, 100, 100, 'attract'), "
            "(?, ?, 200, 200, 'attract'), (?, ?, 300, 300, 'attract')",
            [plug, T0 - MINUTE, plug, T0, plug, T0 + MINUTE],
        )
        store._conn.execute(
            "INSERT INTO minute_power_span VALUES (1, ?, ?)", [T0 - HOUR, T0 + HOUR]
        )
        start, end = T0 - MINUTE, T0 + 2 * MINUTE
        _, first = await _get(store, _power("M0001", start, end, 60), now=T0 + 2 * HOUR)
        _, second = await _get(store, _power("M0002", start, end, 60), now=T0 + 2 * HOUR)
        assert first.avg_watts == [100, None, None]
        assert second.avg_watts == [None, 200, 300]

    async def test_a_reading_stands_only_while_the_game_was_there(self, store: Store) -> None:
        plug = _plug(store, 0)
        _game(store, plug, "M0002", T0 - HOUR, until=T0 + MINUTE)
        _game(store, plug, "M0001", T0 + MINUTE, until=T0 + 2 * MINUTE)
        _read(store, plug, T0, [300.0] * 60)  # M0002's
        _read(store, plug, T0 + MINUTE, [100.0] * 60)
        _, got = await _get(store, _power(end=T0 + 3 * MINUTE, step=10), now=T0 + HOUR)
        assert got.avg_watts[:6] == [None] * 6, "not the game before it"
        assert got.avg_watts[6:12] == [100] * 6
        assert got.avg_watts[12:] == [None] * 6, "not held past its leaving"

    async def test_an_unknown_game_is_a_404(self, store: Store) -> None:
        status, body = await _get(store, _power(asset="M0999"))
        assert (status, body["error"]["code"]) == (404, "unknown_machine")


class TestAStrip:
    def _path(self, step=60, end=T0 + 3 * MINUTE) -> str:
        return f"/api/v2/strips/{DEV}/power?start={_z(T0)}&end={_z(end)}&step={step}"

    async def test_has_each_outlet_whatever_game_it_had(self, store: Store) -> None:
        a, b = _plug(store, 0, "Game - M0001"), _plug(store, 1, "Neon sign")
        _game(store, a, "M0001", T0 - HOUR)
        _read(store, a, T0, [100.0] * 240)
        _read(store, b, T0, [20.0] * 240)
        minutes.refresh(store)
        status, got = await _get(store, self._path(), now=T0 + HOUR)
        assert status == 200
        first, second = got.outlets
        assert (first.outlet, first.machine.asset_id, first.avg_watts) == (1, "M0001", [100] * 3)
        assert (second.outlet, second.machine, second.alias) == (2, None, "Neon sign")
        assert second.avg_watts == [20] * 3

    async def test_by_the_second_matches_a_game_s(self, store: Store) -> None:
        """Read in one query for the whole strip, not through a game's path."""
        a, b = _plug(store, 0, "Game - M0001"), _plug(store, 1)
        _game(store, a, "M0001", T0 - HOUR)
        _read(store, a, T0, _busy(300))
        _read(store, b, T0, [0.0, 50.0], every=60 * SECOND)  # held, then gone
        path = self._path(step=10, end=T0 + 5 * MINUTE)
        _, strip = await _get(store, path, now=T0 + HOUR)
        _, game = await _get(store, _power(end=T0 + 5 * MINUTE, step=10), now=T0 + HOUR)
        assert strip.outlets[0].avg_watts == game.avg_watts
        assert strip.outlets[0].peak_watts == game.peak_watts
        assert strip.outlets[1].avg_watts == [0] * 6 + [50] * 9 + [None] * 15

    async def test_an_unmeasured_reading_is_not_held_as_the_one_before(self, store: Store) -> None:
        plug = _plug(store, 0, "Game - M0001")
        _read(store, plug, T0, [100.0, None])  # the meter failed on the second
        _, got = await _get(store, self._path(step=2, end=T0 + 8 * SECOND), now=T0 + HOUR)
        assert got.outlets[0].avg_watts == [100, None, None, None]

    async def test_is_for_people_signed_in(self, store: Store) -> None:
        _plug(store, 0)
        status, _ = await _get(store, self._path(), login=False)
        assert status == 401

    async def test_an_unknown_strip_is_a_404(self, store: Store) -> None:
        status, body = await _get(store, "/api/v2/strips/NOPE/power?start=x&end=y&step=60")
        assert status == 400
        status, body = await _get(
            store, f"/api/v2/strips/NOPE/power?start={_z(T0)}&end={_z(T0 + HOUR)}&step=60"
        )
        assert (status, body["error"]["code"]) == (404, "unknown_strip")


async def test_a_busy_worker_says_so(store: Store, monkeypatch) -> None:
    from juice import chart

    store.ensure_machine("M0001", "Game")
    monkeypatch.setattr(chart, "MAX_QUEUED", 0)
    status, body = await _get(store, _power())
    assert (status, body["error"]["code"]) == (503, "busy")


async def test_power_events_can_be_asked_for_a_stretch_of_time(store: Store) -> None:
    plug = _plug(store, 0)
    _game(store, plug, "M0001", T0 - HOUR)
    for minute in range(5):
        at = (T0 + minute * MINUTE).replace(tzinfo=UTC)
        store.record_power_event(at, plug, "turn_on", "individual", "dana@example.org", "ok")
    app = create_app(_state(store), store, dev_auth=True)
    async with TestClient(TestServer(app)) as client:
        await client.get("/login")
        resp = await client.get(
            "/api/v2/power-events",
            params={"asset_id": "M0001", "since": _z(T0 + MINUTE), "until": _z(T0 + 3 * MINUTE)},
        )
        got = msgspec.json.decode(await resp.read(), type=RESPONSES["GET /api/v2/power-events"])
        bad = await client.get("/api/v2/power-events", params={"since": "2026-12-01T18:00:00"})
        far = await client.get(
            "/api/v2/power-events", params={"since": "0001-01-01T00:00:00+01:00"}
        )
    assert far.status == 400, "a time past the calendar's edge is a bad question too"
    assert [e.ts for e in got.events] == [
        "2026-12-01T18:02:00+00:00",
        "2026-12-01T18:01:00+00:00",
    ]
    assert bad.status == 400
