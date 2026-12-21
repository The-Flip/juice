"""How long the heavy work takes, and what it does to everything else, on a big
database. Run by `make perf`, not by plain `pytest`.

The budgets are several times what a desktop takes, because CI's machines are
slower and vary. They catch work that has become several times slower or that
now grows with the table, not a 20% drift: production's own measurements are
for that.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from aiohttp.test_utils import TestClient, TestServer

from juice.api.v2.ingest import IngestWriter
from juice.collector_tap import TapControl, tap_collector_startup
from juice.floor_state import FloorState
from juice.rollups import RollupWorker
from juice.server import create_app
from juice.store import Store

pytestmark = [pytest.mark.perf, pytest.mark.timeout(1800)]

PAUSE_S = 1.0  # the longest the event loop may be held; production logs 2 s
COMMIT_S = 2.0  # the slowest ingest commit beside a backup or a prune


@pytest.fixture
def store(dense_db: Path) -> Iterator[Store]:
    with Store(str(dense_db)) as s:
        yield s


@asynccontextmanager
async def _longest_pause() -> AsyncIterator[list[float]]:
    """The longest the event loop was late for a 10 ms timer, in [0]."""
    longest = [0.0]

    async def tick() -> None:
        while True:
            before = time.perf_counter()
            await asyncio.sleep(0.01)
            longest[0] = max(longest[0], time.perf_counter() - before - 0.01)

    task = asyncio.create_task(tick())
    await asyncio.sleep(0.05)
    try:
        yield longest
        await asyncio.sleep(0.05)  # so a pause that ended just now is counted
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


@asynccontextmanager
async def _ingesting(store: Store) -> AsyncIterator[list[float]]:
    """tap's batch a second, through the real writer. Yields commit times."""
    outlets = store._conn.execute(
        "SELECT device_id, child_id FROM plugs WHERE has_emeter"
    ).fetchall()
    writer, commits, stop = IngestWriter(store), [], asyncio.Event()

    async def send() -> None:
        while not stop.is_set():
            now = datetime.now(UTC)
            ts = int(now.timestamp() * 1000)
            rows = [[ts, d, c, 1, 42_000, 119_000, 350, 12_345] for d, c in outlets]
            frame = {"type": "readings", "batch": "b", "cursor": f"{ts:018d}", "rows": rows}
            started = time.perf_counter()
            result = await writer.commit("tap", "buffer", frame["cursor"], json.dumps(frame))
            commits.append(time.perf_counter() - started)
            assert result.verdict == "ok", result
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), max(0.0, 1 - commits[-1]))

    task = asyncio.create_task(send())
    try:
        while not commits and not task.done():
            await asyncio.sleep(0.01)
        yield commits
    finally:
        # Let the commit under way finish: it may be the slowest. This also
        # raises whatever stopped the writer early.
        stop.set()
        try:
            await task
        finally:
            writer.close()


async def test_startup_and_the_rollups(store: Store, budget) -> None:
    rollups = RollupWorker(store)
    try:
        async with _longest_pause() as pause:
            started = time.perf_counter()
            await tap_collector_startup(
                FloorState(),
                store,
                rollups,
                flipfix_url=None,
                flipfix_key=None,
                public_url=None,
                control=TapControl(),
            )
            budget.check("startup", time.perf_counter() - started, 90)
        budget.check("startup: longest pause", pause[0], PAUSE_S)

        async with _longest_pause() as pause:
            started = time.perf_counter()
            assert await rollups.refresh()
            budget.check("rollup pass", time.perf_counter() - started, 45)
            # Back to where production starts: weeks of readings and no minutes.
            store._conn.execute("DELETE FROM minute_power")
            store._conn.execute("DELETE FROM minute_power_span")
            assert await rollups.refresh()
            # A small dataset (`make perf ROWS=100000`) is all covered by then.
            span = store.minutes_covered()
            older = span is not None and span[0] > store.first_whole_minute()
            started = time.perf_counter()
            assert await rollups.backfill_minutes() == older
            if older:
                budget.check("minutes, 6 hours back", time.perf_counter() - started, 60)
            started = time.perf_counter()
            await rollups.refresh_baselines()
            budget.check("baselines", time.perf_counter() - started, 15)
        budget.check("rollups: longest pause", pause[0], PAUSE_S)
    finally:
        rollups.close()


async def test_the_chart(store: Store, budget) -> None:
    state = FloorState()
    app = create_app(state, store, dev_auth=True)
    plug_id = store.list_open_assignments()[0][0]
    async with TestClient(TestServer(app)) as client, _longest_pause() as pause:
        for hours, most in ((24, 5), (168, 20)):
            started = time.perf_counter()
            async with client.get(f"/api/machines/{plug_id}/readings?hours={hours}") as response:
                assert response.status == 200
                await response.read()
            budget.check(f"chart, {hours} hours", time.perf_counter() - started, most)
    budget.check("chart: longest pause", pause[0], PAUSE_S)


async def test_a_two_day_backup(store: Store, budget) -> None:
    app = create_app(FloorState(), store, dev_auth=True, backup_token="t")  # noqa: S106
    auth = {"Authorization": "Bearer t"}
    async with (
        TestClient(TestServer(app)) as client,
        _ingesting(store) as commits,
        _longest_pause() as pause,
    ):
        started = time.perf_counter()
        async with client.get("/api/backup?readings_days=2", headers=auth) as response:
            assert response.status == 200
            async for _ in response.content.iter_chunked(1 << 20):
                pass
        budget.check("backup, 2 days", time.perf_counter() - started, 60)
    budget.check("backup: longest pause", pause[0], PAUSE_S)
    budget.check("backup: slowest commit", max(commits), COMMIT_S)


async def test_a_prune(store: Store, budget) -> None:
    """Six hours of the oldest readings, as each of the day's four prunes does."""
    oldest = store._conn.execute("SELECT min(ts) FROM readings").fetchall()[0][0]
    before = oldest + timedelta(hours=6)

    def prune() -> int:
        conn = store.new_connection()
        try:
            return store.prune_readings(before, conn=conn)
        finally:
            conn.close()

    async with _ingesting(store) as commits, _longest_pause() as pause:
        started = time.perf_counter()
        assert await asyncio.to_thread(prune) > 0
        budget.check("prune, 6 hours", time.perf_counter() - started, 30)
    budget.check("prune: longest pause", pause[0], PAUSE_S)
    budget.check("prune: slowest commit", max(commits), COMMIT_S)
