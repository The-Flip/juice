"""juice's measurements of its own speed, and the report that judges them."""

from __future__ import annotations

import asyncio
import contextlib
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from aiohttp.test_utils import TestClient, TestServer
from click.testing import CliRunner

from juice import perf
from juice.cli import cli
from juice.collector_tap import GapMeter, TapControl
from juice.control import actuate
from juice.floor_state import FloorState
from juice.loopwatch import stall_monitor
from juice.rollups import RollupWorker
from juice.server import create_app
from juice.store import Store

NOW = datetime(2026, 12, 21, 11, 0)  # 5 AM Central, when alfred asks
PAGE = "GET /api/v2/floor"


class Clock:
    def __init__(self, at: datetime) -> None:
        self.at = at

    def __call__(self) -> datetime:
        return self.at.replace(tzinfo=UTC)


@pytest.fixture
def recorder(monkeypatch) -> perf.Recorder:
    """The process's recorder, empty and to itself."""
    fresh = perf.Recorder()
    monkeypatch.setattr(perf, "recorder", fresh)
    return fresh


def _measured(recorder: perf.Recorder) -> dict[tuple[str, str], perf.Row]:
    return {(r[2], r[3]): r for r in recorder.rows()}


HEALTHY = {
    "freeze": 0.01,
    "live_gap": 1.4,
    "commit": 0.07,
    "rollup": 8.0,
    "cpu": 1.4,
    "pinned": 2.0,
    "command": 0.15,
}


def _days(
    days: float = 1, until: datetime = NOW, skip: tuple[datetime, ...] = (), **changed: float
) -> list[perf.Row]:
    """Healthy rows up to `until`, 100 of each measure an hour. `changed`
    replaces one value, once, two hours before the end."""
    clock = Clock(until - timedelta(days=days))
    recorder = perf.Recorder(clock)
    while clock.at < until:
        if clock.at not in skip:
            for measure, value in HEALTHY.items():
                for _ in range(100):
                    recorder.record(measure, value)
            for _ in range(100):
                recorder.record("request", 0.01, PAGE)
            if clock.at == until - timedelta(hours=2):
                for measure, value in changed.items():
                    recorder.record(measure, value)
        clock.at += timedelta(hours=1)
    return recorder.rows()


class TestTheRecorder:
    def test_a_value_on_a_limit_is_within_it(self) -> None:
        t = perf.Tally()
        for value in (1.0, 1.0001, 500.0):
            t.add(value)
        assert t.within(1.0) == 1
        assert (t.n, t.peak, sum(t.buckets)) == (3, 500.0, 3)

    def test_every_limit_is_the_edge_of_a_bucket(self) -> None:
        for limit in perf.LIMITS:
            assert limit.kind == "mean" or limit.most in perf.EDGES, limit.measure

    def test_a_finished_hour_is_forgotten_once_written_and_not_before(self) -> None:
        clock = Clock(NOW + timedelta(minutes=59))
        recorder = perf.Recorder(clock)
        recorder.record("freeze", 0.1)
        rows = recorder.rows()
        recorder.written(rows)
        assert len(recorder.rows()) == 1, "the hour isn't over"
        clock.at += timedelta(minutes=2)
        recorder.record("freeze", 0.1)
        assert len(recorder.rows()) == 2
        recorder.written(rows)
        assert [r[0] for r in recorder.rows()] == [NOW + timedelta(hours=1)]

    def test_what_comes_in_during_a_write_over_the_hour_is_kept(self) -> None:
        clock = Clock(NOW + timedelta(minutes=59))
        recorder = perf.Recorder(clock)
        recorder.record("freeze", 0.1)
        rows = recorder.rows()
        recorder.record("freeze", 9.0)
        recorder.record("command", 0.2)
        clock.at += timedelta(minutes=2)
        recorder.written(rows)
        assert {r[2]: r[6] for r in recorder.rows()} == {"freeze": 9.0, "command": 0.2}
        recorder.written(recorder.rows())
        assert recorder.rows() == []

    def test_hours_that_cannot_be_written_do_not_pile_up(self) -> None:
        clock = Clock(NOW)
        recorder = perf.Recorder(clock)
        for _ in range(100):
            recorder.record("freeze", 0.1)
            clock.at += timedelta(hours=1)
        assert len(recorder.rows()) == perf.MAX_HELD_HOURS


class TestTheTable:
    async def test_each_write_replaces_the_last_and_old_rows_go(self) -> None:
        clock = Clock(NOW)
        recorder = perf.Recorder(clock)
        with Store(":memory:") as store:
            worker = RollupWorker(store)
            try:
                for _ in range(3):
                    recorder.record("freeze", 0.1)
                    await worker.save_perf(recorder.rows(), NOW - timedelta(days=1))
                query = "SELECT * FROM perf_hourly"
                assert store._conn.execute(query).fetchall() == recorder.rows()
                assert recorder.rows()[0][4] == 3
                await worker.save_perf(recorder.rows(), NOW + timedelta(days=1))
                assert store._conn.execute(query).fetchall() == []
            finally:
                worker.close()

    async def test_a_failed_write_is_logged_and_the_loop_goes_on(self, recorder, caplog) -> None:
        class Broken:
            calls = 0

            async def save_perf(self, rows, forget_before) -> None:
                self.calls += 1
                raise RuntimeError("disk full")

        worker = Broken()
        with Store(":memory:") as store:
            task = asyncio.create_task(perf.perf_loop(store, worker, interval=0.01))  # type: ignore[arg-type]
            async with asyncio.timeout(5):
                while worker.calls < 2:
                    await asyncio.sleep(0.01)
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        assert "could not save the performance measurements" in caplog.text
        assert {"cpu", "pinned"} <= {m for m, _ in _measured(recorder)}

    async def test_cpu_is_averaged_over_time(self, recorder, monkeypatch) -> None:
        # (wall, cpu) seconds: 2 CPUs for 60 s, then 4 CPUs for 89 s.
        clock = iter([(0.0, 0.0), (60.0, 120.0), (149.0, 476.0)])
        now = next(clock)

        class Time:
            @staticmethod
            def monotonic() -> float:
                return now[0]

            @staticmethod
            def process_time() -> float:
                return now[1]

        class Quick:
            async def save_perf(self, rows, forget_before) -> None: ...

        monkeypatch.setattr(perf, "time", Time)
        with Store(":memory:") as store:
            task = asyncio.create_task(perf.perf_loop(store, Quick(), interval=0.01))  # type: ignore[arg-type]
            await asyncio.sleep(0)  # its first reading, at 0
            for now in clock:  # noqa: B007 - read by Time
                await asyncio.sleep(0.015)
            await asyncio.sleep(0.005)
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        n, total = _measured(recorder)["cpu", ""][4:6]
        assert total / n == pytest.approx(476 / 149, rel=1e-3)

    async def test_a_slow_save_does_not_stretch_the_cpu_sample(self, recorder) -> None:
        class Slow:
            async def save_perf(self, rows, forget_before) -> None:
                await asyncio.sleep(0.3)

        with Store(":memory:") as store:
            task = asyncio.create_task(perf.perf_loop(store, Slow(), interval=0.02))  # type: ignore[arg-type]
            await asyncio.sleep(0.35)
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        assert _measured(recorder)["pinned", ""][4] >= 8, "a sample every interval, save or no save"


class TestWhatIsMeasured:
    async def test_requests_by_route_but_not_streams(self, recorder) -> None:
        with Store(":memory:") as store:
            app = create_app(FloorState(), store, dev_auth=True)
            async with TestClient(TestServer(app)) as client:
                for path in ("/api/v2/floor", "/api/v2/machines/M0001", "/api/v2/machines/M0002"):
                    (await client.get(path)).release()
                (await client.get("/api/v2/stream")).close()
                (await client.post("/nothing/here")).release()
        found = {d: r[4] for (_, d), r in _measured(recorder).items()}
        assert found[PAGE] == 1
        assert found["GET /api/v2/machines/{asset_id}"] == 2, "one row per route, not per game"
        assert not any("stream" in d for d in found)
        assert not any("nothing" in d for d in found), "a made-up address adds no row of its own"

    async def test_a_freeze(self, recorder) -> None:
        task = asyncio.create_task(stall_monitor(tick_s=0.02))
        await asyncio.sleep(0.05)
        time.sleep(0.3)  # noqa: ASYNC251 - the freeze
        await asyncio.sleep(0.05)
        task.cancel()
        assert _measured(recorder)["freeze", ""][6] > 0.2

    def test_the_longest_gap_of_a_live_frame(self, recorder) -> None:
        meter = GapMeter()
        rows = [[0, "DEV", "00", 1, 0, 0, 0, 0], [0, "DEV", "01", 1, 0, 0, 0, 0]]
        at = NOW.replace(tzinfo=UTC)
        meter.observe(rows, at)
        assert _measured(recorder) == {}, "the first frame has no gap"
        meter.observe(rows, at + timedelta(seconds=6))
        assert _measured(recorder)["live_gap", ""][4:7] == (1, 6.0, 6.0)

    def test_a_silence_still_going_on(self, recorder) -> None:
        meter = GapMeter()
        rows = [[0, "DEV", "00", 1, 0, 0, 0, 0]]
        at = NOW.replace(tzinfo=UTC)
        meter.observe(rows, at)
        meter.silence(at + timedelta(seconds=1))
        assert _measured(recorder) == {}, "a second between frames is no silence"
        meter.silence(at + timedelta(seconds=7))
        assert _measured(recorder)["live_gap", ""][4:7] == (1, 7.0, 7.0)
        meter.silence(at + timedelta(seconds=8))
        assert _measured(recorder)["live_gap", ""][4] == 1, "not once a second"
        meter.silence(at + timedelta(minutes=10))
        assert _measured(recorder)["live_gap", ""][6] == 600.0

    def test_a_silence_is_recorded_as_it_grows(self, recorder) -> None:
        meter = GapMeter()
        at = NOW.replace(tzinfo=UTC)
        meter.observe([[0, "DEV", "00", 1, 0, 0, 0, 0]], at)
        meter.silence(at + timedelta(seconds=3))
        meter.silence(at + timedelta(seconds=6))
        assert _measured(recorder)["live_gap", ""][4:7:2] == (2, 6.0), "past the limit at once"

    def test_a_silence_ended_by_a_frame_of_other_outlets(self, recorder) -> None:
        meter = GapMeter()
        at = NOW.replace(tzinfo=UTC)
        meter.observe([[0, "DEV", "00", 1, 0, 0, 0, 0]], at)
        meter.silence(at + timedelta(seconds=3))
        meter.observe([[0, "OTHER", "00", 1, 0, 0, 0, 0]], at + timedelta(seconds=5.5))
        assert _measured(recorder)["live_gap", ""][6] == 5.5

    def test_no_silence_before_the_first_frame(self, recorder) -> None:
        GapMeter().silence(NOW.replace(tzinfo=UTC))
        assert _measured(recorder) == {}

    async def test_a_command_is_timed_once_with_its_retries(self, recorder) -> None:
        tries = 0

        async def turn_on() -> None:
            nonlocal tries
            tries += 1
            if tries == 1:
                raise TimeoutError("tap gave no answer")

        await actuate(turn_on)
        assert tries == 2
        n, _, peak = _measured(recorder)["command", ""][4:7]
        assert n == 1, "one intent, one measurement"
        assert peak >= 0.5, "the wait between tries is the operator's too"

    async def test_a_command_that_is_never_answered(self, recorder) -> None:
        async def send(_frame) -> None: ...

        control = TapControl(result_timeout=0.05)
        control.connect("tap", send)
        with pytest.raises(TimeoutError):
            await actuate(lambda: control.command("turn_on", "DEV", "DEV00"), max_attempts=1)
        assert _measured(recorder)["command", ""][6] >= 0.05

    async def test_writing_a_label_is_not_a_power_command(self, recorder) -> None:
        async def send(_frame) -> None: ...

        control = TapControl(result_timeout=0.01)
        control.connect("tap", send)
        with pytest.raises(TimeoutError):
            await control.command("set_alias", "DEV", "DEV00", alias="Comet M0001")
        assert _measured(recorder) == {}

    async def test_a_rollup_pass(self, recorder) -> None:
        with Store(":memory:") as store:
            worker = RollupWorker(store)
            try:
                await worker.refresh()
                await worker.refresh()
                await worker.refresh()
            finally:
                worker.close()
        measured = _measured(recorder)
        assert measured["first_rollup", ""][4] == 1, "it reads a cold database, and is slower"
        assert measured["rollup", ""][4] == 2


class TestTheReport:
    def test_a_good_day(self) -> None:
        result = perf.report(_days(8), NOW)
        assert (result.exit_code, result.broken, result.missing) == (0, [], [])
        assert str(result).startswith("Everything is within its limits.")
        assert "    CPU: average 1.40 CPUs (average under 3 CPUs)" in str(result)
        assert "the 7 days before" not in str(result), "that is for what broke"
        assert "the 7 days before: average 1.40 CPUs" in result.full()

    def test_a_bad_day_explains_only_what_broke(self) -> None:
        text = str(perf.report(_days(8, freeze=2.5), NOW))
        broken, within = text.split("Within their limits:")
        assert broken.splitlines()[0].startswith("OVER THE LIMIT: Freeze of the whole server")
        assert broken.count("worst hour:") == broken.count("the 7 days before:") == 1
        assert "worst hour" not in within
        assert "Freeze" not in within
        assert "    CPU: " in within

    def test_a_slow_route_is_told_apart_from_the_rest(self) -> None:
        recorder = perf.Recorder(Clock(NOW - timedelta(hours=2)))
        for _ in range(100):
            recorder.record("request", 1.2, "GET /slow")
        broken, within = str(perf.report([*_days(), *recorder.rows()], NOW)).split("Within")
        assert "GET /slow" in broken
        assert PAGE not in broken
        assert "GET /slow" not in within

    def test_the_first_update_after_a_start_has_its_own_limit(self) -> None:
        assert perf.report(_days(first_rollup=47), NOW).exit_code == 0
        assert perf.report(_days(first_rollup=101), NOW).exit_code == 1

    @pytest.mark.parametrize(
        ("measure", "value"), [("freeze", 2.5), ("live_gap", 5.5), ("rollup", 31), ("pinned", 51)]
    )
    def test_one_is_enough(self, measure: str, value: float) -> None:
        result = perf.report(_days(**{measure: value}), NOW)
        assert result.exit_code == 1
        assert len(result.broken) == 1
        assert f"longest {value:.2f}" in result.broken[0]
        assert "worst hour: Mon Dec 21 3:00 AM" in str(result)

    @pytest.mark.parametrize(("measure", "most"), [("commit", 0.25), ("cpu", 3.0)])
    def test_an_average(self, measure: str, most: float, monkeypatch) -> None:
        assert perf.report(_days(**{measure: 20 * most}), NOW).exit_code == 0, "one is not enough"
        monkeypatch.setitem(HEALTHY, measure, most * 1.1)
        result = perf.report(_days(), NOW)
        assert result.exit_code == 1
        assert len(result.broken) == 1

    @pytest.mark.parametrize(("slow", "code"), [(5, 0), (6, 1)])
    def test_one_in_twenty_may_be_slow(self, slow: int, code: int) -> None:
        recorder = perf.Recorder(Clock(NOW - timedelta(hours=2)))
        for i in range(100):
            recorder.record("request", 1.2 if i < slow else 0.01, "GET /slow")
        result = perf.report([*_days(), *recorder.rows()], NOW)
        assert result.exit_code == code
        assert all("GET /slow" in b for b in result.broken)

    def test_a_route_hardly_used_is_not_judged(self) -> None:
        recorder = perf.Recorder(Clock(NOW - timedelta(hours=2)))
        for _ in range(19):
            recorder.record("request", 9, "GET /rare")
        assert perf.report([*_days(), *recorder.rows()], NOW).exit_code == 0

    def test_a_restart_within_the_hour_loses_nothing(self) -> None:
        restarted = perf.Recorder(Clock(NOW - timedelta(hours=2, minutes=-30)))
        restarted.record("freeze", 7)
        result = perf.report([*_days(), *restarted.rows()], NOW)
        assert result.broken == ["Freeze of the whole server: longest 7.00s, 1 over (none over 2s)"]
        assert "Server starts: Sun Dec 20 5:00 AM, Mon Dec 21 3:30 AM" in str(result)

    def test_an_hour_without_measurements(self) -> None:
        result = perf.report(_days(2, skip=(NOW - timedelta(hours=5),)), NOW)
        assert result.exit_code == 2
        assert result.missing == ["the hour from Mon Dec 21 12:00 AM"]

    def test_the_first_day_is_not_short_of_the_hours_before_it(self) -> None:
        assert perf.report(_days(0.25), NOW).exit_code == 0

    @pytest.mark.parametrize("measure", [m.measure for m in perf.LIMITS if m.always])
    def test_something_no_longer_measured(self, measure: str) -> None:
        rows = [r for r in _days() if r[2] != measure]
        assert perf.report(rows, NOW).exit_code == 2

    def test_a_quiet_day_has_no_commands(self) -> None:
        rows = [r for r in _days() if r[2] not in {"command", "request"}]
        assert perf.report(rows, NOW).exit_code == 0

    def test_old_or_no_measurements_are_not_health(self) -> None:
        assert perf.report([], NOW).exit_code == 2
        assert perf.report(_days(until=NOW - timedelta(hours=4)), NOW).exit_code == 2
        assert perf.report(_days(until=NOW - timedelta(days=9)), NOW).exit_code == 2

    def test_nothing_in_the_hours_asked_for_is_not_health(self) -> None:
        result = perf.report(_days(until=NOW - timedelta(hours=1)), NOW, hours=1)
        assert result.exit_code == 2
        assert result.missing == ["nothing recorded since Mon Dec 21 4:00 AM"]

    def test_fresh_is_counted_from_the_end_of_the_newest_hour(self) -> None:
        rows = _days(until=NOW - timedelta(hours=2))  # the last hour began at 8:00
        assert perf.report(rows, NOW + timedelta(minutes=30)).missing == []


class TestTheCommand:
    def _database(self, path: Path, rows: list[perf.Row]) -> None:
        with Store(str(path)) as store:
            store.save_perf(rows, NOW - timedelta(days=999), store._conn)
            table = store._conn.table("perf_hourly")
            table.write_parquet(str(path.parent / "perf_hourly.parquet"))

    @pytest.mark.parametrize("source", ["db", "tables"])
    @pytest.mark.parametrize(("changed", "code"), [({}, 0), ({"freeze": 9.0}, 1)])
    def test_from_a_database_and_from_an_archive(
        self, tmp_path: Path, source: str, changed: dict, code: int
    ) -> None:
        now = datetime.now(UTC).replace(tzinfo=None, minute=0, second=0, microsecond=0)
        self._database(tmp_path / "j.duckdb", _days(until=now, **changed))
        args = (
            ["--db", str(tmp_path / "j.duckdb")] if source == "db" else ["--tables", str(tmp_path)]
        )
        result = CliRunner().invoke(cli, ["perf-report", *args])
        assert result.exit_code == code, result.output
        assert ("OVER THE LIMIT: Freeze" in result.output) == bool(code)

    def test_everything_on_request(self, tmp_path: Path) -> None:
        now = datetime.now(UTC).replace(tzinfo=None, minute=0, second=0, microsecond=0)
        self._database(tmp_path / "j.duckdb", _days(until=now))
        args = ["perf-report", "--db", str(tmp_path / "j.duckdb")]
        assert "worst hour" not in CliRunner().invoke(cli, args).output
        assert "worst hour" in CliRunner().invoke(cli, [*args, "--full"]).output

    def test_an_archive_from_before_this_table(self, tmp_path: Path) -> None:
        result = CliRunner().invoke(cli, ["perf-report", "--tables", str(tmp_path)])
        assert result.exit_code == 2
        assert result.output.startswith("NOT MEASURED")
