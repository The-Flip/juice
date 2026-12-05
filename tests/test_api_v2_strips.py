"""Strips for the app's Strips screen: typed, with their Kasa name, renamable.

`GET /api/v2/strips` and `/outlets` were the first v2 reads, and plain dicts.
The web app may use only what `api_v2.schema.json` types, so they are typed
here; a strip also says what the Kasa app calls it, since that is the name
someone holding the Kasa app sees; and `PUT /api/v2/strips/{device_id}/name`
renames it in juice (docs/app-v2/outlet_assignment.md, "The build plan" 1).

Two stream frames come with it, both hints to read again: `strip` when a strip
is renamed, and `assignments` when an outlet's game changes, which until now
reached the app only on its next resync.
"""

from __future__ import annotations

import asyncio
import json

import msgspec
import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from juice.api.v2.wire import ErrorBody, StreamFrame, Strip
from juice.floor_state import FloorState
from juice.readings import PlugReading
from juice.server import create_app
from juice.store import Store

DEV = "DEVICE_A"
NAME = f"/api/v2/strips/{DEV}/name"


@pytest.fixture
def store():
    with Store(":memory:") as s:
        yield s


def _state() -> FloorState:
    """One strip of two outlets: Godzilla on the first, the second spare."""
    state = FloorState()
    for plug_id, alias in ((1, "Godzilla - M0001"), (2, "Unused")):
        child = f"{DEV}{plug_id - 1:02d}"
        state.plugs[plug_id] = (DEV, child, alias)
        state.plug_has_emeter[plug_id] = True
        state.plug_readings[plug_id] = PlugReading(
            child_id=child,
            alias=alias,
            is_on=plug_id == 1,
            watts=210.0 if plug_id == 1 else 0.0,
            voltage=120.0,
            amps=1.8,
            total_kwh=5.0,
        )
    state.assignments[1] = ("Godzilla", "M0001", 2021)
    return state


def _client(state: FloorState, store: Store) -> TestClient:
    return TestClient(TestServer(create_app(state, store, dev_auth=True)))


async def _strip(resp) -> Strip:
    assert resp.status == 200, await resp.text()
    return msgspec.json.decode(await resp.read(), type=Strip, strict=True)


async def _error(resp) -> ErrorBody:
    return msgspec.json.decode(await resp.read(), type=ErrorBody, strict=True)


class TestTheKasaName:
    @pytest.mark.asyncio
    async def test_a_strip_says_what_the_kasa_app_calls_it(self, store: Store) -> None:
        state = _state()
        state.strip_aliases[DEV] = "Power Strip_98E1"
        state.strip_names[DEV] = "Double row, back half"
        async with _client(state, store) as client:
            await client.get("/login")
            strip = await _strip(await client.get(f"/api/v2/strips/{DEV}"))

        assert strip.name == "Double row, back half"
        assert strip.kasa_name == "Power Strip_98E1"

    @pytest.mark.asyncio
    async def test_no_kasa_name_until_tap_has_sent_one(self, store: Store) -> None:
        async with _client(_state(), store) as client:
            await client.get("/login")
            strip = await _strip(await client.get(f"/api/v2/strips/{DEV}"))

        assert strip.kasa_name is None


class TestRename:
    @pytest.mark.asyncio
    async def test_renames_a_strip_and_keeps_it(self, store: Store) -> None:
        state = _state()
        async with _client(state, store) as client:
            await client.get("/login")
            strip = await _strip(await client.put(NAME, json={"name": "  Art row \n"}))

        assert strip.name == "Art row"
        assert state.strip_names == {DEV: "Art row"}
        assert store.get_strip_names() == {DEV: "Art row"}

    @pytest.mark.asyncio
    async def test_an_empty_name_gives_the_kasa_name_back(self, store: Store) -> None:
        state = _state()
        state.strip_aliases[DEV] = "Power Strip_98E1"
        state.strip_names[DEV] = "Art row"
        store.set_strip_name(DEV, "Art row")
        async with _client(state, store) as client:
            await client.get("/login")
            strip = await _strip(await client.put(NAME, json={"name": " "}))

        assert strip.name == "Power Strip_98E1"
        assert state.strip_names == {}
        assert store.get_strip_names() == {}

    @pytest.mark.asyncio
    async def test_a_name_of_exactly_the_limit_is_kept(self, store: Store) -> None:
        async with _client(_state(), store) as client:
            await client.get("/login")
            strip = await _strip(await client.put(NAME, json={"name": "x" * 100}))
        assert strip.name == "x" * 100

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "body", [{}, {"name": 7}, {"name": None}, {"name": "x" * 101}], ids=repr
    )
    async def test_a_malformed_body_is_a_400(self, store: Store, body: dict) -> None:
        state = _state()
        async with _client(state, store) as client:
            await client.get("/login")
            resp = await client.put(NAME, json=body)
            assert resp.status == 400
            assert (await _error(resp)).error.code == "bad_request"
        assert state.strip_names == {}

    @pytest.mark.asyncio
    async def test_an_unknown_strip_is_a_coded_404(self, store: Store) -> None:
        async with _client(_state(), store) as client:
            await client.get("/login")
            resp = await client.put("/api/v2/strips/NOPE/name", json={"name": "Art row"})
            assert resp.status == 404
            assert (await _error(resp)).error.code == "unknown_strip"
        assert store.get_strip_names() == {}

    @pytest.mark.asyncio
    async def test_a_visitor_is_told_to_sign_in(self, store: Store) -> None:
        state = _state()
        async with _client(state, store) as client:
            resp = await client.put(NAME, json={"name": "Art row"})
            assert resp.status == 401
        assert state.strip_names == {}

    @pytest.mark.asyncio
    async def test_signed_in_without_control_power_is_forbidden(
        self, store: Store, monkeypatch
    ) -> None:
        from aiohttp_session import get_session

        async def login_without_control(request):
            session = await get_session(request)
            session["user"] = {"sub": "v", "name": "Viewer", "email": "v@localhost"}
            session["capabilities"] = []
            raise web.HTTPFound("/")

        monkeypatch.setattr("juice.auth.handle_dev_login", login_without_control)
        state = _state()
        async with _client(state, store) as client:
            await client.get("/login")
            resp = await client.put(NAME, json={"name": "Art row"})
            assert resp.status == 403
        assert state.strip_names == {}

    @pytest.mark.asyncio
    async def test_a_machine_shows_its_strip_by_the_new_name(self, store: Store) -> None:
        async with _client(_state(), store) as client:
            await client.get("/login")
            await client.put(NAME, json={"name": "Art row"})
            machine = await (await client.get("/api/v2/machines/M0001")).json()
        assert machine["strip"] == "Art row"


# --- The stream ---------------------------------------------------------------


async def _next_frame(stream) -> dict:
    raw = await asyncio.wait_for(stream.content.readuntil(b"\n\n"), timeout=5)
    body = raw.decode().removeprefix("data: ").strip().encode()
    msgspec.json.decode(body, type=StreamFrame, strict=True)
    return json.loads(body)


class TestTheStripFrame:
    @pytest.mark.asyncio
    async def test_an_operator_hears_a_strip_renamed(self, store: Store) -> None:
        state = _state()
        async with _client(state, store) as operator, _client(state, store) as watcher:
            await operator.get("/login")
            await watcher.get("/login")
            stream = await watcher.get("/api/v2/stream")
            await _next_frame(stream)  # hello
            await operator.put(NAME, json={"name": "Art row"})
            frame = await _next_frame(stream)
            stream.close()

        assert frame == {"type": "strip", "seq": frame["seq"], "device_id": DEV}

    @pytest.mark.asyncio
    async def test_a_visitor_does_not(self, store: Store) -> None:
        """Strips are wiring, which visitors are never shown."""
        from juice.floor_state import publish

        state = _state()
        async with _client(state, store) as operator, _client(state, store) as visitor:
            await operator.get("/login")
            stream = await visitor.get("/api/v2/stream")
            await _next_frame(stream)  # hello
            await operator.put(NAME, json={"name": "Art row"})
            publish(state, {"type": "resync_required"})
            frame = await _next_frame(stream)
            stream.close()

        assert frame["type"] == "resync_required"


class TestTheAssignmentsFrame:
    """A game's outlet changing: today a relabel in the Kasa app, soon the app's
    own label writes. Either way every open screen showing wiring reads again."""

    def _subscribed(self) -> tuple[FloorState, asyncio.Queue]:
        state = FloorState()
        queue: asyncio.Queue = asyncio.Queue()
        state.event_subscribers.add(queue)
        return state, queue

    @staticmethod
    def _sent(queue: asyncio.Queue) -> list[dict]:
        out = []
        while not queue.empty():
            out.append(queue.get_nowait())
        return out

    MACHINES = {"M0013": {"name": "Blackout", "year": 1980}, "M0019": {"name": "Lightning"}}

    @staticmethod
    def _entry(child: str, alias: str) -> dict:
        return {"device_id": DEV, "child_id": f"{DEV}{child}", "alias": alias}

    def test_a_game_put_on_an_outlet_is_announced_once(self, store: Store) -> None:
        from datetime import UTC, datetime

        from juice.collector_tap import apply_devices

        state, queue = self._subscribed()
        roster = [self._entry("00", "Blackout - M0013"), self._entry("01", "Lightning - M0019")]
        apply_devices(state, store, roster, self.MACHINES, datetime.now(UTC))

        assert self._sent(queue) == [{"type": "assignments"}]

    def test_a_roster_that_changes_nothing_is_not(self, store: Store) -> None:
        """tap re-sends its roster on any change, and housekeeping re-applies
        the store's every minute: neither is news when no game moved."""
        from datetime import UTC, datetime

        from juice.collector_tap import apply_devices

        state, queue = self._subscribed()
        roster = [self._entry("00", "Blackout - M0013")]
        apply_devices(state, store, roster, self.MACHINES, datetime.now(UTC))
        self._sent(queue)

        apply_devices(state, store, roster, self.MACHINES, datetime.now(UTC))

        assert self._sent(queue) == []

    def test_a_game_taken_off_an_outlet_is_announced(self, store: Store) -> None:
        from datetime import UTC, datetime

        from juice.collector_tap import apply_devices

        state, queue = self._subscribed()
        apply_devices(
            state, store, [self._entry("00", "Blackout - M0013")], self.MACHINES, datetime.now(UTC)
        )
        self._sent(queue)

        apply_devices(state, store, [self._entry("00", "Unused")], self.MACHINES, datetime.now(UTC))

        assert self._sent(queue) == [{"type": "assignments"}]

    @pytest.mark.asyncio
    async def test_the_frame_is_for_signed_in_subscribers_only(self, store: Store) -> None:
        from juice.floor_state import publish

        state = _state()
        async with _client(state, store) as operator, _client(state, store) as visitor:
            await operator.get("/login")
            op_stream = await operator.get("/api/v2/stream")
            anon_stream = await visitor.get("/api/v2/stream")
            await _next_frame(op_stream)
            await _next_frame(anon_stream)
            publish(state, {"type": "assignments"})
            publish(state, {"type": "resync_required"})
            heard = await _next_frame(op_stream)
            unheard = await _next_frame(anon_stream)
            op_stream.close()
            anon_stream.close()

        assert heard == {"type": "assignments", "seq": heard["seq"]}
        assert unheard["type"] == "resync_required"
