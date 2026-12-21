"""A query for recent data reads recent data, and the event loop's thread never
reads much at all.

Every slow query juice has shipped gave the right answer on a small database.
These count the readings each statement reads (see `spy`), so they fail the same
way on any machine, and on a few million rows rather than production's hundreds
of millions.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from juice.collector_tap import (
    TapControl,
    housekeeping_pass,
    hydrate_assignments,
    tap_collector_startup,
)
from juice.floor_state import FloorState
from juice.rollups import RollupWorker
from juice.server import create_app, seed_buffers
from juice.store import Store
from tests.perf.spy import Ledger, Statement, watch

# Shares of the readings table. A day's query reads a few percent of 90 days,
# in whole blocks, plus the dense last hour; one that forgets its time filter,
# or defeats it, reads 100%.
ON_THE_LOOP = 0.10
ON_A_WORKER = 0.20

# What has to read more, and why that is all right. All of it runs on a worker.
WIDE = {
    "WITH minute_avg AS": "overload baselines: 30 days by design, hourly",
}

BACKUP_TOKEN = "backup"  # noqa: S105


class Watched:
    def __init__(self, store: Store, ledger: Ledger) -> None:
        self.store = store
        self.ledger = ledger
        self._total = store._conn.execute("SELECT count(*) FROM readings").fetchall()[0][0]

    def too_wide(self) -> list[str]:
        """Statements over their limit since the last call."""
        loop = self.ledger.on_this_thread()
        found = []
        for s in self.ledger.statements():
            limit = ON_THE_LOOP if s in loop else ON_A_WORKER
            if s.rows_read > limit * self._total and not (s not in loop and _is_wide(s)):
                where = "event loop" if s in loop else "worker"
                found.append(f"[{where}, {s.rows_read / self._total:.0%} of readings] {s}")
        self.ledger.clear()
        return found


def _is_wide(s: Statement) -> bool:
    return any(s.sql.strip().startswith(prefix) for prefix in WIDE)


@contextmanager
def _watched(path: Path, tmp_path: Path) -> Iterator[Watched]:
    with Store(str(path)) as store, watch(store, tmp_path) as ledger:
        yield Watched(store, ledger)


@pytest.fixture
def watched(spread_db: Path, tmp_path: Path) -> Iterator[Watched]:
    with _watched(spread_db, tmp_path) as w:
        yield w


class TestTheSpy:
    """The measurement itself: if it goes blind, everything below passes."""

    def test_it_sees_a_filter_that_works_and_one_that_does_not(self, watched: Watched) -> None:
        now = datetime.now(UTC)
        sql = "SELECT count(*) FROM readings WHERE ts >= ?::{} - INTERVAL 1 HOUR"
        watched.store._conn.execute(sql.format("TIMESTAMP"), [now.replace(tzinfo=None)]).fetchall()
        assert watched.ledger.on_this_thread()
        assert watched.too_wide() == []
        watched.store._conn.execute(sql.format("TIMESTAMPTZ"), [now]).fetchall()
        assert "100% of readings" in watched.too_wide()[0]

    async def test_it_sees_a_worker_s_connection(self, watched: Watched) -> None:
        rollups = RollupWorker(watched.store)
        try:
            await rollups.refresh_baselines()
            assert watched.ledger.statements()
            assert not watched.ledger.on_this_thread()
        finally:
            rollups.close()


async def test_startup_and_the_periodic_work(watched: Watched) -> None:
    state, control = FloorState(), TapControl()
    rollups = RollupWorker(watched.store)
    no_flipfix = {"flipfix_url": None, "flipfix_key": None}
    try:
        await tap_collector_startup(
            state, watched.store, rollups, public_url=None, control=control, **no_flipfix
        )
        assert state.watt_buffers, "the sparklines were seeded"
        assert watched.too_wide() == []
        await rollups.refresh()
        assert watched.too_wide() == []
        await housekeeping_pass(state, watched.store, control=control, **no_flipfix)
        assert watched.too_wide() == []
    finally:
        rollups.close()


# Not pages: the ones that never end, the session, and the backup (below).
NOT_PAGES = {"/api/v2/ingest", "/api/v2/stream", "/api/events", "/login", "/logout", "/api/backup"}

# What a route can't be asked without. Bare, it would answer 400 and read nothing.
_DAY = "?start=2026-12-01T06:00:00Z&end=2026-12-02T06:00:00Z"
NEEDS = {
    "/api/v2/operations/preview": "?kind=all_off",
    "/api/v2/machines/{asset_id}/power": _DAY + "&step=60",
    "/api/v2/strips/{device_id}/power": _DAY + "&step=60",
}

# The widest a route will serve, where the default is narrower.
WIDEST = [
    # The graphs' widest by the second, the last day by the minute, and all of
    # it by the day.
    "/api/v2/machines/{asset_id}/power?start={recent}&end={now}&step=30",
    "/api/v2/strips/{device_id}/power?start={recent}&end={now}&step=30",
    "/api/v2/machines/{asset_id}/power?start={day}&end={now}&step=60",
    "/api/v2/strips/{device_id}/power?start=2026-07-01T05:00:00Z&end={now}&step=86400",
    "/api/machines/{plug_id}/readings?hours=168",
    "/api/v2/metrics/energy?window=365d",
    "/api/v2/metrics/play-hours?window=365d",
    "/api/v2/metrics/utilization?window=365d",
    "/api/v2/metrics/cost?window=365d",
    "/api/v2/metrics/peaks?window=365d",
]


def _z(ts: datetime) -> str:
    return ts.strftime("%Y-%m-%dT%H:%M:%SZ")


def _pages(app: web.Application) -> list[str]:
    """Every GET route, from the router, so that a new one is covered."""
    paths = {r.resource.canonical for r in app.router.routes() if r.method == "GET" and r.resource}
    return [*(p + NEEDS.get(p, "") for p in sorted(paths - NOT_PAGES)), *WIDEST]


async def test_every_page(watched: Watched) -> None:
    store, state = watched.store, FloorState()
    hydrate_assignments(state, store)
    seed_buffers(state, store)
    plug_id, (_, asset_id, _) = next(iter(state.assignments.items()))
    # A route with a new kind of parameter fails here with a KeyError: add it.
    params = {
        "plug_id": plug_id,
        "asset_id": asset_id,
        "device_id": state.plugs[plug_id][0],
        "id": next(iter(state.circuits)),
        "mac": store.list_air_sensors()[0]["mac"],
        "tail": "anything",
        "now": _z(datetime.now(UTC)),
        "day": _z(datetime.now(UTC) - timedelta(days=1)),
        # The most a graph asks for at 30 s, once its first bucket is aligned.
        "recent": _z(datetime.now(UTC) - timedelta(hours=49)),
    }
    app = create_app(state, store, dev_auth=True, tap_control=TapControl())
    wide: dict[str, list[str]] = {}
    async with TestClient(TestServer(app)) as client:
        (await client.get("/login")).release()
        watched.ledger.clear()
        for page in _pages(app):
            async with client.get(page.format(**params), allow_redirects=False) as response:
                await response.read()
            # 409 is a preview with no collector connected. A 400 is a route to
            # add to NEEDS.
            assert response.status in {200, 302, 409}, f"{page}: {response.status}"
            if found := watched.too_wide():
                wide[page] = found
    assert wide == {}


async def test_a_backup_reads_nothing_on_the_event_loop(watched: Watched) -> None:
    app = create_app(FloorState(), watched.store, dev_auth=True, backup_token=BACKUP_TOKEN)
    auth = {"Authorization": f"Bearer {BACKUP_TOKEN}"}
    async with TestClient(TestServer(app)) as client:
        for path in ("/api/backup", "/api/backup?readings_days=2"):
            async with client.get(path, headers=auth) as response:
                assert response.status == 200
                await response.read()
            assert watched.ledger.statements(), "the copy was seen"
            assert watched.ledger.on_this_thread() == []
            watched.ledger.clear()
