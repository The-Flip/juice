"""The `/api/v2` schema: derived from `juice/api/v2/wire.py`, and held to it.

Two checks keep the web app from being broken by accident (docs/app-v2/
technology.md §3.1):

- the committed `api_v2.schema.json` is exactly what the wire types generate,
  so a change to the shape is a deliberate, reviewed diff; and
- real responses decode into their wire type with no unknown fields and no
  missing ones, logged out and logged in, so a handler cannot send something
  its type does not declare.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime

import msgspec
import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from juice.api.v2 import ROUTES
from juice.api.v2.schema import SCHEMA_PATH, generate
from juice.api.v2.wire import RESPONSES, StreamFrame
from juice.floor_state import FloorState
from juice.readings import PlugReading
from juice.server import create_app
from juice.store import Store

DEV = "DEVICE_A"


@pytest.fixture
def store():
    with Store(":memory:") as s:
        yield s


def _state() -> FloorState:
    state = FloorState()
    state.plugs[1] = (DEV, DEV + "00", "Godzilla - M0001")
    state.plug_has_emeter[1] = True
    state.assignments[1] = ("Godzilla", "M0001", 2021)
    state.plug_readings[1] = PlugReading(
        child_id=DEV + "00",
        alias="Godzilla",
        is_on=True,
        watts=210.0,
        voltage=120.0,
        amps=1.8,
        total_kwh=5.0,
    )
    return state


def _app(state: FloorState, store: Store) -> web.Application:
    return create_app(state, store, dev_auth=True)


def test_committed_schema_is_current() -> None:
    assert SCHEMA_PATH.read_text() == generate(), (
        "api_v2.schema.json is stale: run `uv run python -m juice.api.v2.schema` and commit it"
    )


def test_every_typed_response_is_a_real_route() -> None:
    """A RESPONSES key that names no route would type a response nobody sends."""
    routes = {f"{r.method} {r.path}" for r in ROUTES}
    assert set(RESPONSES) <= routes, set(RESPONSES) - routes


async def _get(client: TestClient, path: str) -> bytes:
    resp = await client.get(path)
    assert resp.status == 200, await resp.text()
    return await resp.read()


def _decode(body: bytes, route: str):
    # strict: no coercion. forbid_unknown_fields (on every Wire type): no
    # undeclared keys. Missing required keys fail too.
    return msgspec.json.decode(body, type=RESPONSES[route], strict=True)


_PATHS = {
    "GET /api/v2/me": "/api/v2/me",
    "GET /api/v2/machines": "/api/v2/machines",
    "GET /api/v2/machines/{asset_id}": "/api/v2/machines/M0001",
    "GET /api/v2/floor-map": "/api/v2/floor-map",
    "GET /api/v2/infrastructure": "/api/v2/infrastructure",
}


def _variants() -> dict[str, FloorState]:
    """Floors that reach the optional and nullable corners of the types."""
    normal = _state()

    pending = _state()
    pending.commands.open(kind="reboot", plug_id=1, actor="dana@example.org", source="manual")

    unreachable = _state()
    unreachable.offline_since[DEV] = datetime.now(UTC)

    return {"normal": normal, "pending": pending, "unreachable": unreachable}


@pytest.mark.asyncio
@pytest.mark.parametrize("variant", ["normal", "pending", "unreachable"])
@pytest.mark.parametrize("logged_in", [False, True], ids=["anonymous", "operator"])
async def test_responses_match_their_wire_type(store: Store, variant: str, logged_in: bool) -> None:
    async with TestClient(TestServer(_app(_variants()[variant], store))) as client:
        if logged_in:
            await client.get("/login")  # dev shim: one-click operator session
        for route, path in _PATHS.items():
            _decode(await _get(client, path), route)


@pytest.mark.asyncio
async def test_the_audit_log_matches_its_wire_type(store: Store) -> None:
    """Signed in only, so not in _PATHS: an event on a machine, one on an
    outlet with none, and a failure, which reach every nullable field."""
    plug = store.ensure_plug(DEV, DEV + "00", "Godzilla - M0001")
    store.update_assignment(
        plug, store.ensure_machine("M0001", "Godzilla"), datetime(2026, 1, 1, tzinfo=UTC)
    )
    bare = store.ensure_plug(DEV, DEV + "01", "Spare")
    now = datetime.now(UTC)
    store.record_power_event(now, plug, "turn_off", "individual", "dana@example.org", "ok")
    store.record_power_event(
        now,
        bare,
        "turn_on",
        "all_on",
        "sam@example.org",
        "error",
        operation_id="op1",
        error="strip did not answer",
    )
    # The old pages' refusal of a reboot on a locked machine: one row, action `reboot`.
    store.record_power_event(
        now, plug, "reboot", "reboot", "sam@example.org", "refused", error="machine is locked"
    )
    route = "GET /api/v2/power-events"
    async with TestClient(TestServer(_app(_state(), store))) as client:
        await client.get("/login")
        every = _decode(await _get(client, "/api/v2/power-events"), route)
        mine = _decode(await _get(client, "/api/v2/power-events?asset_id=M0001&limit=1"), route)

    assert [e.action for e in every.events] == ["reboot", "turn_on", "turn_off"]
    assert every.events[1].machine is None
    assert every.events[2].machine.asset_id == "M0001"
    assert len(mine.events) == 1 and mine.next_before == mine.events[0].event_id


@pytest.mark.asyncio
async def test_strips_and_outlets_match_their_wire_types(store: Store) -> None:
    """Signed in only, so not in _PATHS: a strip with a Kasa name and one
    without, an outlet with a game and one without, reachable and not."""
    reachable = _state()
    reachable.plugs[2] = (DEV, DEV + "01", "Unused")
    reachable.strip_aliases[DEV] = "Power Strip_98E1"
    reachable.plugs[3] = ("PLUG_B", "", "Duck Locker - M0037")
    reachable.plug_has_emeter[3] = False
    dead = _state()
    dead.offline_since[DEV] = datetime.now(UTC)
    for state in (reachable, dead):
        async with TestClient(TestServer(_app(state, store))) as client:
            await client.get("/login")
            for route, path in {
                "GET /api/v2/strips": "/api/v2/strips",
                "GET /api/v2/strips/{device_id}": f"/api/v2/strips/{DEV}",
                "GET /api/v2/outlets": "/api/v2/outlets",
                "GET /api/v2/outlets/{plug_id}": "/api/v2/outlets/1",
            }.items():
                _decode(await _get(client, path), route)
            resp = await client.put(f"/api/v2/strips/{DEV}/name", json={"name": "Art row"})
            assert resp.status == 200
            _decode(await resp.read(), "PUT /api/v2/strips/{device_id}/name")


@pytest.mark.asyncio
async def test_the_type_carries_the_redaction(store: Store) -> None:
    """Operator-only keys are UNSET for anonymous callers, and omitted, not null."""
    state = _variants()["pending"]
    async with TestClient(TestServer(_app(state, store))) as client:
        anon = _decode(
            await _get(client, "/api/v2/machines/M0001"), "GET /api/v2/machines/{asset_id}"
        )
        await client.get("/login")
        op = _decode(
            await _get(client, "/api/v2/machines/M0001"), "GET /api/v2/machines/{asset_id}"
        )

    assert anon.plug_id is msgspec.UNSET and op.plug_id == 1
    assert anon.pending_command.actor is msgspec.UNSET
    assert op.pending_command.actor == "dana@example.org"


# --- The stream ---------------------------------------------------------------


async def _frames(state: FloorState, store: Store, *, logged_in: bool) -> list[bytes]:
    """Every kind of frame a subscriber can be sent, read off a real stream:
    hello, a reading tick, a command (operators only) and a resync notice."""
    from juice.floor_state import publish
    from juice.server import _readings_snapshot

    async with TestClient(TestServer(_app(state, store))) as client:
        if logged_in:
            await client.get("/login")
        resp = await client.get("/api/v2/stream")
        assert resp.status == 200

        async def frame() -> bytes:
            raw = await asyncio.wait_for(resp.content.readuntil(b"\n\n"), timeout=5)
            return raw.decode().removeprefix("data: ").strip().encode()

        frames = [await frame()]  # hello
        publish(state, {"type": "readings", "machines": _readings_snapshot(state)})
        frames.append(await frame())
        if logged_in:
            state.commands.open(
                kind="reboot",
                plug_id=1,
                actor="dana@example.org",
                source="manual",
                asset_id="M0001",
            )
            frames.append(await frame())
        publish(state, {"type": "resync_required"})
        frames.append(await frame())
        resp.close()
    return frames


@pytest.mark.asyncio
@pytest.mark.parametrize("variant", ["normal", "unreachable"])
@pytest.mark.parametrize("logged_in", [False, True], ids=["anonymous", "operator"])
async def test_stream_frames_match_their_wire_type(
    store: Store, variant: str, logged_in: bool
) -> None:
    frames = await _frames(_variants()[variant], store, logged_in=logged_in)
    decoded = [msgspec.json.decode(f, type=StreamFrame, strict=True) for f in frames]

    kinds = [type(d).__name__ for d in decoded]
    expected = ["StreamHello", "ReadingTick", "CommandEvent", "ResyncRequired"]
    assert kinds == (expected if logged_in else [k for k in expected if k != "CommandEvent"])
    assert [d.seq for d in decoded] == list(range(1, len(decoded) + 1))


@pytest.mark.asyncio
async def test_a_tick_carries_the_redaction(store: Store) -> None:
    anon = await _frames(_variants()["normal"], store, logged_in=False)
    op = await _frames(_variants()["normal"], store, logged_in=True)
    anon_tick = msgspec.json.decode(anon[1], type=StreamFrame, strict=True)
    op_tick = msgspec.json.decode(op[1], type=StreamFrame, strict=True)

    assert anon_tick.machines[0].plug_id is msgspec.UNSET
    assert op_tick.machines[0].plug_id == 1


def test_the_stream_sends_only_frames_with_a_wire_type() -> None:
    """A frame the stream passes but `StreamFrame` doesn't declare is one the
    web app has no type for: it would be stepped over, or worse."""
    from typing import get_args

    from juice.api.v2.stream import V2_EVENT_TYPES

    tags = {frame.__struct_config__.tag for frame in get_args(StreamFrame)}
    assert tags == V2_EVENT_TYPES


def test_a_union_response_must_be_named(monkeypatch: pytest.MonkeyPatch) -> None:
    """Without a name, a union is emitted inline and the app gets no type for it."""
    from juice.api.v2 import schema, wire

    monkeypatch.setattr(schema, "UNION_NAMES", {})
    monkeypatch.setattr(schema, "RESPONSES", {"GET /api/v2/stream": wire.StreamFrame})
    with pytest.raises(ValueError, match="GET /api/v2/stream"):
        schema.generate()


# --- Writes, and the error body -------------------------------------------------


class _Plug:
    alias = "Godzilla"

    async def turn_on(self) -> None:
        pass

    async def turn_off(self) -> None:
        pass


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("route", "path", "body"),
    [
        ("POST /api/v2/machines/{asset_id}/power", "/api/v2/machines/M0001/power", {"on": False}),
        ("POST /api/v2/machines/{asset_id}/reboot", "/api/v2/machines/M0001/reboot", None),
        ("POST /api/v2/outlets/{plug_id}/power", "/api/v2/outlets/1/power", {"on": False}),
    ],
)
async def test_a_write_answers_with_its_wire_type(
    store: Store, route: str, path: str, body: dict | None
) -> None:
    state = _state()
    state.plug_objects[1] = _Plug()
    async with TestClient(TestServer(_app(state, store))) as client:
        await client.get("/login")
        resp = await client.post(path, json=body)
        assert resp.status == 202, await resp.text()
        _decode(await resp.read(), route)


@pytest.mark.asyncio
async def test_errors_match_the_error_body(store: Store) -> None:
    """Each refusal a machine's page branches on, as the app will receive it."""
    from juice.api.v2.wire import ErrorBody

    locked = _state()
    locked.plug_objects[1] = _Plug()
    locked.lock_modes["M0001"] = "on"
    busy = _state()
    busy.plug_objects[1] = _Plug()
    busy.commands.open(kind="reboot", plug_id=1, actor="dana@example.org", source="manual")

    bodies = []
    for state, login, path in [
        (_state(), False, "/api/v2/machines/M0001/power"),  # 401
        (_state(), True, "/api/v2/machines/M9999/power"),  # 404 unknown_machine
        (_state(), True, "/api/v2/outlets/99/power"),  # 404 unknown_outlet
        (_state(), True, "/api/v2/machines/M0001/power"),  # 409 not_controllable
        (locked, True, "/api/v2/machines/M0001/power"),  # 409 machine_locked
        (busy, True, "/api/v2/machines/M0001/power"),  # 409 command_in_flight
    ]:
        async with TestClient(TestServer(_app(state, store))) as client:
            if login:
                await client.get("/login")
            resp = await client.post(path, json={"on": False})
            assert resp.status >= 400
            bodies.append(msgspec.json.decode(await resp.read(), type=ErrorBody, strict=True))

    assert [b.error.code for b in bodies] == [
        "unauthenticated",
        "unknown_machine",
        "unknown_outlet",
        "not_controllable",
        "machine_locked",
        "command_in_flight",
    ]
    assert bodies[4].error.detail.lock_mode == "on"
    assert bodies[5].error.detail.command.actor == "dana@example.org"


# --- Bulk operations --------------------------------------------------------------


@pytest.mark.asyncio
async def test_operations_answer_with_their_wire_types(store: Store) -> None:
    """The preview, a start, the running one, a refusal naming it, and a cancel."""
    from juice.api.v2.wire import ErrorBody

    state = _state()
    state.plugs[2] = (DEV, DEV + "01", "Spare outlet")
    state.plug_readings[2] = PlugReading(
        child_id=DEV + "01",
        alias="Spare outlet",
        is_on=True,
        watts=0.0,
        voltage=120.0,
        amps=0.0,
        total_kwh=0.0,
    )
    state.plugs[3] = (DEV, DEV + "02", "Comet - M0003")
    state.assignments[3] = ("Comet", "M0003", 2022)
    state.plug_readings[3] = state.plug_readings[1]
    state.plug_objects = {1: _Plug(), 2: _Plug(), 3: _Plug()}
    async with TestClient(TestServer(_app(state, store))) as client:
        await client.get("/login")
        _decode(
            await _get(client, "/api/v2/operations/preview?kind=all_on"),
            "GET /api/v2/operations/preview",
        )
        idle = _decode(
            await _get(client, "/api/v2/operations/current"), "GET /api/v2/operations/current"
        )
        assert idle.operation is None

        resp = await client.post("/api/v2/operations", json={"kind": "all_off"})
        assert resp.status == 202, await resp.text()
        started = _decode(await resp.read(), "POST /api/v2/operations")
        assert started.operation is not None
        assert [t.asset_id for t in started.operation.targets] == [None, "M0001", "M0003"]

        # Still running: the second step waits out the stagger.
        running = _decode(
            await _get(client, "/api/v2/operations/current"), "GET /api/v2/operations/current"
        )
        assert running.operation is not None

        resp = await client.post("/api/v2/operations", json={"kind": "all_on"})
        assert resp.status == 409
        refusal = msgspec.json.decode(await resp.read(), type=ErrorBody, strict=True)
        assert refusal.error.detail.operation.operation_id == started.operation.operation_id

        resp = await client.post(f"/api/v2/operations/{started.operation.operation_id}/cancel")
        assert resp.status == 200, await resp.text()
        _decode(await resp.read(), "POST /api/v2/operations/{operation_id}/cancel")


@pytest.mark.asyncio
async def test_an_operation_on_the_stream_matches_its_wire_type(store: Store) -> None:
    """The hello names the running operation, and the operation frame carries it."""
    from datetime import UTC, datetime

    from juice.floor_state import Operation, publish
    from juice.server import _publish_operation

    state = _state()
    op = Operation(
        id="op-1",
        kind="all_on",
        started_at=datetime.now(UTC),
        started_by="dana@example.org",
        targets=[1],
        skipped=[(1, "already_on")],
    )
    state.current_operation = op
    async with TestClient(TestServer(_app(state, store))) as client:
        await client.get("/login")
        resp = await client.get("/api/v2/stream")

        async def frame():
            raw = await asyncio.wait_for(resp.content.readuntil(b"\n\n"), timeout=5)
            body = raw.decode().removeprefix("data: ").strip().encode()
            return msgspec.json.decode(body, type=StreamFrame, strict=True)

        hello = await frame()
        assert hello.current_operation.operation_id == "op-1"
        _publish_operation(state, op)
        operation = await frame()
        assert type(operation).__name__ == "OperationFrame"
        assert operation.operation.skipped[0].reason == "already_on"
        publish(state, {"type": "resync_required"})
        await frame()
        resp.close()


# --- Putting a game on an outlet, and taking one off ------------------------------


@pytest.mark.asyncio
async def test_relabels_answer_with_their_wire_types(store: Store) -> None:
    """A preview, a start, the hello and frames while it runs, the refusals
    that carry detail, and the audit rows it leaves."""
    from juice.api.v2.wire import ErrorBody
    from tests.test_api_v2_relabel import _floor, _plug

    state = _floor(store)
    old, new, neon = (
        _plug(state, "Comet - M0003"),
        _plug(state, "Unused"),
        _plug(state, "West Neon"),
    )
    gate = asyncio.Event()
    state.plug_objects[new].gate = gate
    async with TestClient(TestServer(_app(state, store))) as client:
        await client.get("/login")
        plan = _decode(
            await _get(client, f"/api/v2/outlets/{new}/game/preview?asset_id=M0003"),
            "GET /api/v2/outlets/{plug_id}/game/preview",
        )
        assert [w.action for w in plan.writes] == ["unassign", "assign"]
        _decode(
            await _get(client, f"/api/v2/outlets/{neon}/game/preview"),
            "GET /api/v2/outlets/{plug_id}/game/preview",
        )

        taken = await client.put(f"/api/v2/outlets/{old}/game", json={"asset_id": "M0009"})
        assert taken.status == 409
        body = msgspec.json.decode(await taken.read(), type=ErrorBody, strict=True)
        assert body.error.detail.machine.asset_id == "M0003"

        stream = await client.get("/api/v2/stream")

        async def frame():
            raw = await asyncio.wait_for(stream.content.readuntil(b"\n\n"), timeout=5)
            body = raw.decode().removeprefix("data: ").strip().encode()
            return msgspec.json.decode(body, type=StreamFrame, strict=True)

        assert (await frame()).current_relabel is None
        resp = await client.put(f"/api/v2/outlets/{new}/game", json={"asset_id": "M0003"})
        assert resp.status == 202, await resp.text()
        started = _decode(await resp.read(), "PUT /api/v2/outlets/{plug_id}/game")
        seen = [await frame() for _ in range(3)]
        assert [type(f).__name__ for f in seen] == [
            "RelabelFrame",
            "RelabelFrame",
            "AssignmentsFrame",
        ]

        busy = await client.delete(f"/api/v2/outlets/{neon}/game")
        assert busy.status == 200, "no game on it: nothing to refuse"
        busy = await client.put(f"/api/v2/outlets/{neon}/game", json={"asset_id": "M0009"})
        assert busy.status == 409
        body = msgspec.json.decode(await busy.read(), type=ErrorBody, strict=True)
        assert body.error.detail.relabel.relabel_id == started.relabel.relabel_id

        late = await client.get("/api/v2/stream")
        raw = await asyncio.wait_for(late.content.readuntil(b"\n\n"), timeout=5)
        hello = msgspec.json.decode(
            raw.decode().removeprefix("data: ").strip().encode(), type=StreamFrame, strict=True
        )
        assert hello.current_relabel.relabel_id == started.relabel.relabel_id
        late.close()

        gate.set()
        await state.current_relabel.task
        stream.close()

        del state.plug_objects[neon]
        unwritable = await client.put(f"/api/v2/outlets/{neon}/game", json={"asset_id": "M0009"})
        body = msgspec.json.decode(await unwritable.read(), type=ErrorBody, strict=True)
        assert body.error.detail.plug_id == neon

        events = _decode(
            await _get(client, "/api/v2/power-events?asset_id=M0003"), "GET /api/v2/power-events"
        )
        assert [e.action for e in events.events] == ["assign", "unassign"]
