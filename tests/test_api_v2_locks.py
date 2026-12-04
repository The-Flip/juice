"""Locking and unlocking a game: `PUT` / `DELETE /api/v2/machines/{asset_id}/lock`.

A lock pins a game the way it is (domain_model.md: all on skips a game locked
off, all off one locked on, and a reboot is refused either way). The request
names the direction the client saw, so a relay that moved under the operator's
finger is a refusal rather than a game pinned the wrong way. The optional
message is public: it is the floor's answer to "why is this one off?".
"""

from __future__ import annotations

import asyncio
import json

import msgspec
import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from juice.api.v2.wire import ErrorBody, Machine, PowerEventList, StreamFrame
from juice.floor_state import FloorState
from juice.readings import PlugReading
from juice.server import create_app
from juice.store import Store

DEV = "DEVICE_A"
LOCK = "/api/v2/machines/M0001/lock"


@pytest.fixture
def store():
    with Store(":memory:") as s:
        yield s


class _Plug:
    alias = "Godzilla"

    async def turn_on(self) -> None: ...

    async def turn_off(self) -> None: ...


def _state(*, relay_on: bool | None = False) -> FloorState:
    """Godzilla on outlet 1, its relay as given; None: never read."""
    state = FloorState()
    state.plugs[1] = (DEV, DEV + "00", "Godzilla - M0001")
    state.plug_has_emeter[1] = True
    state.assignments[1] = ("Godzilla", "M0001", 2021)
    state.plug_objects[1] = _Plug()
    if relay_on is not None:
        state.plug_readings[1] = PlugReading(
            child_id=DEV + "00",
            alias="Godzilla",
            is_on=relay_on,
            watts=210.0 if relay_on else 0.0,
            voltage=120.0,
            amps=1.8 if relay_on else 0.0,
            total_kwh=5.0,
        )
    return state


def _client(state: FloorState, store: Store) -> TestClient:
    return TestClient(TestServer(create_app(state, store, dev_auth=True)))


def _wired(store: Store) -> Store:
    """Godzilla on outlet 1 in the store too: the audit log finds a game's
    events through the assignment it had at the time."""
    from datetime import UTC, datetime

    plug_id = store.ensure_plug(DEV, DEV + "00", "Godzilla - M0001")
    assert plug_id == 1
    store.update_assignment(
        plug_id, store.ensure_machine("M0001", "Godzilla"), datetime(2026, 1, 1, tzinfo=UTC)
    )
    return store


async def _error(resp) -> ErrorBody:
    return msgspec.json.decode(await resp.read(), type=ErrorBody, strict=True)


async def _machine(resp) -> Machine:
    return msgspec.json.decode(await resp.read(), type=Machine, strict=True)


class TestLock:
    @pytest.mark.asyncio
    async def test_locks_a_game_off_with_a_message_and_says_who_and_when(
        self, store: Store
    ) -> None:
        state = _state(relay_on=False)
        async with _client(state, store) as client:
            await client.get("/login")
            resp = await client.put(LOCK, json={"mode": "off", "message": "Left flipper coil out"})
            assert resp.status == 200
            machine = await _machine(resp)

        assert machine.lock_mode == "off"
        assert machine.lock_message == "Left flipper coil out"
        assert machine.locked_by == "dev@localhost"
        assert machine.locked_since is not None and machine.locked_since.endswith("+00:00")
        assert state.lock_modes == {"M0001": "off"}

    @pytest.mark.asyncio
    async def test_locks_a_game_on_without_a_message(self, store: Store) -> None:
        state = _state(relay_on=True)
        async with _client(state, store) as client:
            await client.get("/login")
            resp = await client.put(LOCK, json={"mode": "on"})
            assert resp.status == 200
            machine = await _machine(resp)

        assert machine.lock_mode == "on"
        assert machine.lock_message is None

    @pytest.mark.asyncio
    async def test_a_lock_holds_against_the_power_it_forbids(self, store: Store) -> None:
        state = _state(relay_on=False)
        async with _client(state, store) as client:
            await client.get("/login")
            await client.put(LOCK, json={"mode": "off"})
            resp = await client.post("/api/v2/machines/M0001/power", json={"on": True})
            assert resp.status == 409
            assert (await _error(resp)).error.code == "machine_locked"

    @pytest.mark.asyncio
    async def test_a_blank_message_is_no_message_and_whitespace_is_trimmed(
        self, store: Store
    ) -> None:
        async with _client(_state(relay_on=False), store) as client:
            await client.get("/login")
            blank = await _machine(await client.put(LOCK, json={"mode": "off", "message": "  "}))
            padded = await _machine(
                await client.put(LOCK, json={"mode": "off", "message": "  Parts ordered \n"})
            )

        assert blank.lock_message is None
        assert padded.lock_message == "Parts ordered"

    @pytest.mark.asyncio
    async def test_locking_again_replaces_the_message(self, store: Store) -> None:
        async with _client(_state(relay_on=False), store) as client:
            await client.get("/login")
            await client.put(LOCK, json={"mode": "off", "message": "Coil out"})
            again = await _machine(
                await client.put(LOCK, json={"mode": "off", "message": "Coil in, testing"})
            )
        assert again.lock_message == "Coil in, testing"

    @pytest.mark.asyncio
    async def test_the_lock_survives_a_restart(self, store: Store) -> None:
        async with _client(_state(relay_on=False), store) as client:
            await client.get("/login")
            await client.put(LOCK, json={"mode": "off", "message": "Coil out"})

        from juice.collector_tap import hydrate_assignments

        fresh = _state(relay_on=False)
        hydrate_assignments(fresh, store)
        assert fresh.lock_modes == {"M0001": "off"}
        note = fresh.lock_notes["M0001"]
        assert note.message == "Coil out"
        assert note.by == "dev@localhost"
        assert note.since is not None


class TestRefusals:
    @pytest.mark.asyncio
    async def test_a_relay_that_is_not_the_way_asked_is_refused_naming_it(
        self, store: Store
    ) -> None:
        """Someone switched it while the button was up: pinning it the other
        way from what the operator saw would be a surprise."""
        state = _state(relay_on=True)
        async with _client(state, store) as client:
            await client.get("/login")
            resp = await client.put(LOCK, json={"mode": "off"})
            assert resp.status == 409
            body = await _error(resp)

        assert body.error.code == "relay_mismatch"
        assert body.error.detail.relay == "on"
        assert state.lock_modes == {}

    @pytest.mark.asyncio
    async def test_a_game_never_read_cannot_be_locked(self, store: Store) -> None:
        async with _client(_state(relay_on=None), store) as client:
            await client.get("/login")
            resp = await client.put(LOCK, json={"mode": "off"})
            assert resp.status == 409
            body = await _error(resp)
        assert body.error.code == "relay_mismatch"
        assert body.error.detail.relay is None

    @pytest.mark.asyncio
    async def test_an_unreachable_game_cannot_be_locked(self, store: Store) -> None:
        """Its last relay is not a current one (status_vocabulary.md)."""
        from datetime import UTC, datetime

        state = _state(relay_on=False)
        state.offline_since[DEV] = datetime.now(UTC)
        async with _client(state, store) as client:
            await client.get("/login")
            resp = await client.put(LOCK, json={"mode": "off"})
            assert resp.status == 409
            body = await _error(resp)
        assert body.error.code == "relay_mismatch"
        assert body.error.detail.relay is None

    @pytest.mark.asyncio
    async def test_a_command_in_flight_is_refused_naming_its_holder(self, store: Store) -> None:
        """The relay is about to move: a lock now would pin the wrong side of it."""
        state = _state(relay_on=False)
        state.commands.open(
            kind="turn_on", plug_id=1, actor="lee@example.org", source="manual", asset_id="M0001"
        )
        async with _client(state, store) as client:
            await client.get("/login")
            resp = await client.put(LOCK, json={"mode": "off"})
            assert resp.status == 409
            body = await _error(resp)
        assert body.error.code == "command_in_flight"
        assert body.error.detail.command.actor == "lee@example.org"

    @pytest.mark.asyncio
    async def test_a_game_moved_while_the_request_was_read_is_not_locked_in_its_place(
        self, store: Store, monkeypatch
    ) -> None:
        """The outlet changed hands while the body was on its way: the lock is
        for the game asked for, so it must not land on the new one."""
        from juice.api.v2 import lock as lock_route
        from juice.api.v2.writes import body_of

        state = _state(relay_on=False)

        async def slow_body(request):
            body = await body_of(request)
            state.assignments[1] = ("Gorgar", "M0006", 1979)
            return body

        monkeypatch.setattr(lock_route, "body_of", slow_body)
        async with _client(state, store) as client:
            await client.get("/login")
            resp = await client.put(LOCK, json={"mode": "off"})
            assert resp.status == 404
            assert (await _error(resp)).error.code == "unknown_machine"
        assert state.lock_modes == {}

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "body",
        [
            {},
            {"mode": "sideways"},
            {"mode": None},
            {"mode": "off", "message": 7},
            {"mode": "off", "message": "x" * 201},
        ],
        ids=["no-mode", "bad-mode", "null-mode", "message-not-text", "message-too-long"],
    )
    async def test_a_malformed_body_is_a_400(self, store: Store, body: dict) -> None:
        state = _state(relay_on=False)
        async with _client(state, store) as client:
            await client.get("/login")
            resp = await client.put(LOCK, json=body)
            assert resp.status == 400
            assert (await _error(resp)).error.code == "bad_request"
        assert state.lock_modes == {}

    @pytest.mark.asyncio
    async def test_a_message_of_exactly_the_limit_is_kept(self, store: Store) -> None:
        async with _client(_state(relay_on=False), store) as client:
            await client.get("/login")
            resp = await client.put(LOCK, json={"mode": "off", "message": "x" * 200})
            assert resp.status == 200

    @pytest.mark.asyncio
    async def test_an_unknown_game_is_a_404(self, store: Store) -> None:
        async with _client(_state(), store) as client:
            await client.get("/login")
            for method in ("PUT", "DELETE"):
                resp = await client.request(
                    method, "/api/v2/machines/M9999/lock", json={"mode": "off"}
                )
                assert resp.status == 404
                assert (await _error(resp)).error.code == "unknown_machine"

    @pytest.mark.asyncio
    async def test_a_visitor_is_told_to_sign_in(self, store: Store) -> None:
        async with _client(_state(), store) as client:
            for method in ("PUT", "DELETE"):
                resp = await client.request(method, LOCK, json={"mode": "off"})
                assert resp.status == 401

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
        state = _state(relay_on=False)
        async with _client(state, store) as client:
            await client.get("/login")
            for method in ("PUT", "DELETE"):
                resp = await client.request(method, LOCK, json={"mode": "off"})
                assert resp.status == 403
        assert state.lock_modes == {}


class TestUnlock:
    @pytest.mark.asyncio
    async def test_unlocking_clears_the_lock_and_its_message(self, store: Store) -> None:
        state = _state(relay_on=False)
        async with _client(state, store) as client:
            await client.get("/login")
            await client.put(LOCK, json={"mode": "off", "message": "Coil out"})
            resp = await client.delete(LOCK)
            assert resp.status == 200
            machine = await _machine(resp)

        assert machine.lock_mode is None
        assert machine.lock_message is None
        assert machine.locked_by is None
        assert machine.locked_since is None
        assert state.lock_modes == {} and state.lock_notes == {}

        from juice.collector_tap import hydrate_assignments

        fresh = _state(relay_on=False)
        hydrate_assignments(fresh, store)
        assert fresh.lock_modes == {} and fresh.lock_notes == {}

    @pytest.mark.asyncio
    async def test_unlocking_an_unlocked_game_is_fine_and_records_nothing(
        self, store: Store
    ) -> None:
        async with _client(_state(relay_on=False), _wired(store)) as client:
            await client.get("/login")
            resp = await client.delete(LOCK)
            assert resp.status == 200
            assert (await _machine(resp)).lock_mode is None
            events = await (await client.get("/api/v2/power-events?asset_id=M0001")).json()
        assert events["events"] == []

    @pytest.mark.asyncio
    async def test_unlocking_needs_no_reading(self, store: Store) -> None:
        """A strip that died with a game locked must not hold it locked."""
        state = _state(relay_on=None)
        state.lock_modes["M0001"] = "off"
        async with _client(state, store) as client:
            await client.get("/login")
            resp = await client.delete(LOCK)
            assert resp.status == 200
        assert state.lock_modes == {}

    @pytest.mark.asyncio
    async def test_the_old_pages_unlock_clears_the_message_too(self, store: Store) -> None:
        state = _state(relay_on=False)
        async with _client(state, store) as client:
            await client.get("/login")
            await client.put(LOCK, json={"mode": "off", "message": "Coil out"})
            resp = await client.post("/api/machines/1/lock", json={"locked": False})
            assert resp.status == 200
        assert state.lock_notes == {}
        from juice.collector_tap import hydrate_assignments

        fresh = _state(relay_on=False)
        hydrate_assignments(fresh, store)
        assert fresh.lock_notes == {}


class TestWhoSeesWhat:
    @pytest.mark.asyncio
    async def test_a_visitor_sees_the_lock_and_its_message_but_not_who(self, store: Store) -> None:
        state = _state(relay_on=False)
        async with _client(state, store) as operator:
            await operator.get("/login")
            await operator.put(LOCK, json={"mode": "off", "message": "Out of order"})
        async with _client(state, store) as visitor:
            machine = await _machine(await visitor.get("/api/v2/machines/M0001"))
            listed = await (await visitor.get("/api/v2/machines")).json()

        assert machine.lock_mode == "off"
        assert machine.lock_message == "Out of order"
        assert machine.locked_since is not None
        assert machine.locked_by is msgspec.UNSET
        assert "locked_by" not in listed["machines"][0]


class TestAudit:
    @pytest.mark.asyncio
    async def test_lock_and_unlock_are_in_the_games_recent_actions(self, store: Store) -> None:
        async with _client(_state(relay_on=False), _wired(store)) as client:
            await client.get("/login")
            await client.put(LOCK, json={"mode": "off", "message": "Coil out"})
            await client.delete(LOCK)
            resp = await client.get("/api/v2/power-events?asset_id=M0001")
            events = msgspec.json.decode(await resp.read(), type=PowerEventList, strict=True)

        unlock, lock = events.events
        assert (lock.action, lock.source, lock.result) == ("lock", "individual", "ok")
        assert lock.lock_mode == "off"
        assert lock.message == "Coil out"
        assert lock.actor == "dev@localhost"
        assert (unlock.action, unlock.lock_mode, unlock.message) == ("unlock", None, None)

    @pytest.mark.asyncio
    async def test_a_power_event_has_no_lock_fields(self, store: Store) -> None:
        async with _client(_state(relay_on=True), _wired(store)) as client:
            await client.get("/login")
            await client.post("/api/v2/machines/M0001/power", json={"on": False})
            resp = await client.get("/api/v2/power-events?asset_id=M0001")
            events = msgspec.json.decode(await resp.read(), type=PowerEventList, strict=True)
        assert events.events[0].action == "turn_off"
        assert events.events[0].lock_mode is None and events.events[0].message is None

    @pytest.mark.asyncio
    async def test_a_refused_lock_records_nothing(self, store: Store) -> None:
        async with _client(_state(relay_on=True), _wired(store)) as client:
            await client.get("/login")
            await client.put(LOCK, json={"mode": "off"})
            events = await (await client.get("/api/v2/power-events?asset_id=M0001")).json()
        assert events["events"] == []


async def _lock_frames(store: Store, *, logged_in: bool) -> list[dict]:
    """The frames a subscriber is sent for a lock and an unlock, past `hello`."""
    state = _state(relay_on=False)
    async with _client(state, store) as operator, _client(state, store) as watcher:
        await operator.get("/login")
        if logged_in:
            await watcher.get("/login")
        stream = await watcher.get("/api/v2/stream")

        async def frame() -> bytes:
            raw = await asyncio.wait_for(stream.content.readuntil(b"\n\n"), timeout=5)
            return raw.decode().removeprefix("data: ").strip().encode()

        await frame()  # hello
        await operator.put(LOCK, json={"mode": "off", "message": "Coil out"})
        locked = await frame()
        await operator.delete(LOCK)
        unlocked = await frame()
        stream.close()
    frames = [locked, unlocked]
    for f in frames:
        msgspec.json.decode(f, type=StreamFrame, strict=True)
    return [json.loads(f) for f in frames]


class TestStream:
    @pytest.mark.asyncio
    async def test_an_operator_hears_the_lock_and_who_set_it(self, store: Store) -> None:
        locked, unlocked = await _lock_frames(store, logged_in=True)
        assert locked["type"] == "lock"
        assert locked["asset_id"] == "M0001"
        assert locked["lock_mode"] == "off"
        assert locked["lock_message"] == "Coil out"
        assert locked["locked_by"] == "dev@localhost"
        assert locked["locked_since"]
        assert unlocked == {
            "type": "lock",
            "seq": unlocked["seq"],
            "asset_id": "M0001",
            "lock_mode": None,
            "lock_message": None,
            "locked_since": None,
            "locked_by": None,
        }

    @pytest.mark.asyncio
    async def test_a_visitor_hears_the_lock_but_not_who(self, store: Store) -> None:
        locked, unlocked = await _lock_frames(store, logged_in=False)
        assert locked["lock_mode"] == "off"
        assert locked["lock_message"] == "Coil out"
        assert "locked_by" not in locked
        assert "locked_by" not in unlocked
