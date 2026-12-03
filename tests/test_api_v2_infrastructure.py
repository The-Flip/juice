"""Unreachable strips on the live stream.

`/api/v2/floor` has always listed them, but the web app never reads `/floor`:
its floor is kept by the stream. So the stream carries them too. `hello` has
the list as it stands, and an `infrastructure` frame goes out whenever it
changes, with the whole list. Both are for signed-in subscribers only, as
`/floor`'s list is.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime

import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from juice.api.v2.infrastructure import InfrastructureWatch, infrastructure
from juice.api.v2.stream import project
from juice.floor_state import FloorState
from juice.server import create_app
from juice.store import Store

DEV = "DEVICE_B"
T0 = datetime(2026, 12, 2, 12, 0, 0, tzinfo=UTC)


@pytest.fixture
def store():
    with Store(":memory:") as s:
        yield s


def _floor_with_a_strip() -> FloorState:
    state = FloorState()
    for plug_id, asset in ((5, "M0005"), (6, "M0006")):
        state.plugs[plug_id] = (DEV, f"{DEV}{plug_id:02d}", f"X - {asset}")
        state.assignments[plug_id] = (f"Machine {asset}", asset, 1980)
    return state


def _subscribe(state: FloorState) -> asyncio.Queue:
    queue: asyncio.Queue = asyncio.Queue()
    state.event_subscribers.add(queue)
    return queue


class TestTheList:
    def test_an_unreachable_strip_names_the_games_it_darkens(self) -> None:
        state = _floor_with_a_strip()
        state.offline_since[DEV] = T0

        [entry] = infrastructure(web.Application(), state)

        assert entry["kind"] == "unreachable_device"
        assert entry["device_id"] == DEV
        assert entry["affects"] == ["M0005", "M0006"]
        assert entry["since"] == T0.isoformat()

    def test_a_strip_with_no_name_is_called_by_its_device_id(self) -> None:
        """One known only from the database (offline since boot) has no alias
        yet: an empty name would read "Strip " on the hub."""
        state = _floor_with_a_strip()
        state.offline_since[DEV] = T0

        [entry] = infrastructure(web.Application(), state)

        assert entry["name"] == DEV

    def test_a_healthy_floor_has_none(self) -> None:
        assert infrastructure(web.Application(), _floor_with_a_strip()) == []


class TestTheWatch:
    def test_says_nothing_while_the_list_stands(self) -> None:
        state = _floor_with_a_strip()
        watch = InfrastructureWatch(web.Application(), state)
        queue = _subscribe(state)

        watch.check()

        assert queue.empty()

    def test_sends_the_whole_list_when_a_strip_goes_quiet_and_when_it_comes_back(self) -> None:
        state = _floor_with_a_strip()
        watch = InfrastructureWatch(web.Application(), state)
        queue = _subscribe(state)

        state.offline_since[DEV] = T0
        watch.check()
        watch.check()  # unchanged: once only
        del state.offline_since[DEV]
        watch.check()

        gone = queue.get_nowait()
        assert gone["type"] == "infrastructure"
        assert [e["affects"] for e in gone["infrastructure"]] == [["M0005", "M0006"]]
        back = queue.get_nowait()
        assert back == {"type": "infrastructure", "infrastructure": []}
        assert queue.empty()

    @pytest.mark.asyncio
    async def test_runs_on_its_own_while_the_app_serves(self, store: Store) -> None:
        """The collector going silent is time passing, not an event: so the
        watch looks every second rather than waiting to be told."""
        state = _floor_with_a_strip()
        app = create_app(state, store, infrastructure_interval=0.01)
        async with TestClient(TestServer(app)):
            queue = _subscribe(state)
            state.offline_since[DEV] = T0
            frame = await asyncio.wait_for(queue.get(), timeout=2)

        assert frame["type"] == "infrastructure"


class TestOnTheStream:
    def test_hello_carries_the_list_for_someone_signed_in(self) -> None:
        state = _floor_with_a_strip()
        state.offline_since[DEV] = T0

        out = project(
            {"type": "hello", "epoch": "e"}, public=False, state=state, app=web.Application()
        )

        assert out is not None
        assert [e["device_id"] for e in out["infrastructure"]] == [DEV]

    def test_a_visitor_hello_has_none(self) -> None:
        """Device ids and strip names are operational detail."""
        state = _floor_with_a_strip()
        state.offline_since[DEV] = T0

        out = project(
            {"type": "hello", "epoch": "e"}, public=True, state=state, app=web.Application()
        )

        assert out is not None
        assert out["infrastructure"] == []

    def test_the_frame_reaches_operators_and_not_visitors(self) -> None:
        frame = {"type": "infrastructure", "infrastructure": []}
        assert project(frame, public=False) == frame
        assert project(frame, public=True) is None


class TestTheRead:
    """`GET /api/v2/infrastructure`: the same list, for a client that missed a
    frame (a `seq` gap, `resync_required`) and has to read it again."""

    @pytest.mark.asyncio
    async def test_someone_signed_in_reads_the_list(self, store: Store) -> None:
        state = _floor_with_a_strip()
        state.offline_since[DEV] = T0
        app = create_app(state, store, dev_auth=True)
        async with TestClient(TestServer(app)) as client:
            await client.get("/login")
            body = await (await client.get("/api/v2/infrastructure")).json()

        assert [e["device_id"] for e in body["infrastructure"]] == [DEV]

    @pytest.mark.asyncio
    async def test_a_visitor_reads_none(self, store: Store) -> None:
        state = _floor_with_a_strip()
        state.offline_since[DEV] = T0
        app = create_app(state, store, dev_auth=True)
        async with TestClient(TestServer(app)) as client:
            body = await (await client.get("/api/v2/infrastructure")).json()

        assert body == {"infrastructure": []}
