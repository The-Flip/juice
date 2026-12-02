"""Tests for /api/v2 bulk operations.

Operations stay a single global slot — the museum is one power domain and the
per-step stagger exists to limit inrush, so interleaving two bulk cycles would
defeat it. What changes is that a refusal explains itself: v1's bare "operation
already in progress" tells an operator nothing they can act on.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime

import pytest
from aiohttp.test_utils import TestClient, TestServer

from juice.floor_state import FloorState, Operation
from juice.readings import PlugReading
from juice.server import create_app
from juice.store import Store
from tests.relays import relays_follow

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


def _running(state: FloorState) -> Operation:
    op = Operation(
        id="op-abc",
        kind="all_on",
        started_at=datetime.now(UTC),
        started_by="dana@theflip.museum",
        targets=[1, 2, 3],
    )
    op.index = 1
    op.completed = [1]
    state.current_operation = op
    return op


async def _client(state: FloorState, store: Store) -> TestClient:
    return TestClient(TestServer(create_app(state, store, dev_auth=True)))


class TestCurrent:
    @pytest.mark.asyncio
    async def test_idle_returns_an_object_not_a_bare_null(self, store: Store) -> None:
        """v1 answers top-level `null` when idle — the only endpoint in the API
        that does, forcing every client to special-case it."""
        async with await _client(_state(), store) as client:
            await client.get("/login")
            resp = await client.get("/api/v2/operations/current")
            assert resp.status == 200
            assert await resp.json() == {"operation": None}

    @pytest.mark.asyncio
    async def test_running_operation_is_reported(self, store: Store) -> None:
        state = _state()
        _running(state)
        async with await _client(state, store) as client:
            await client.get("/login")
            body = await (await client.get("/api/v2/operations/current")).json()

        assert body["operation"]["kind"] == "all_on"
        assert body["operation"]["started_by"] == "dana@theflip.museum"

    @pytest.mark.asyncio
    async def test_anonymous_cannot_see_operations(self, store: Store) -> None:
        """started_by is an email address."""
        async with await _client(_state(), store) as client:
            resp = await client.get("/api/v2/operations/current")
            assert resp.status == 401


class TestConflict:
    @pytest.mark.asyncio
    async def test_a_second_operation_is_refused_with_the_whole_first_one(
        self, store: Store
    ) -> None:
        """The point of the phase. 'Busy' alone gives an operator no way to
        decide whether to wait or intervene."""
        state = _state()
        _running(state)

        async with await _client(state, store) as client:
            await client.get("/login")
            resp = await client.post("/api/v2/operations", json={"kind": "all_off"})
            assert resp.status == 409
            body = await resp.json()

        assert body["error"]["code"] == "operation_in_progress"
        operation = body["error"]["detail"]["operation"]
        assert operation["started_by"] == "dana@theflip.museum"
        assert operation["kind"] == "all_on"
        assert len(operation["switched"]) + len(operation["failed"]) == 1
        assert len(operation["targets"]) == 3
        # Enough to render "Dana started All On - 1 of 3. [Watch] [Cancel]".
        assert operation["operation_id"] == "op-abc"


class TestValidation:
    @pytest.mark.asyncio
    async def test_an_unknown_kind_is_rejected(self, store: Store) -> None:
        async with await _client(_state(), store) as client:
            await client.get("/login")
            resp = await client.post("/api/v2/operations", json={"kind": "all_sideways"})
            assert resp.status == 400
            body = await resp.json()
            assert body["error"]["code"] == "bad_request"
            assert body["error"]["detail"]["allowed"] == ["all_off", "all_on"]

    @pytest.mark.asyncio
    async def test_a_bad_scope_is_rejected(self, store: Store) -> None:
        async with await _client(_state(), store) as client:
            await client.get("/login")
            resp = await client.post(
                "/api/v2/operations", json={"kind": "all_on", "scope": {"device_id": 7}}
            )
            assert resp.status == 400

    @pytest.mark.parametrize("bad_scope", [[], False, "", 0])
    @pytest.mark.asyncio
    async def test_a_falsy_scope_is_rejected_not_treated_as_global(
        self, store: Store, bad_scope: object
    ) -> None:
        """`scope or {}` collapses every falsy value to {}, which sails past the
        object check and yields device_id None — i.e. GLOBAL. A malformed scope
        must not silently become "turn off the entire museum"."""
        async with await _client(_state(), store) as client:
            await client.get("/login")
            resp = await client.post(
                "/api/v2/operations", json={"kind": "all_off", "scope": bad_scope}
            )
            assert resp.status == 400, f"{bad_scope!r} was accepted as a scope"
            assert (await resp.json())["error"]["code"] == "bad_request"

    @pytest.mark.asyncio
    async def test_an_absent_scope_is_global(self, store: Store) -> None:
        """Absent is the only thing that means global — explicit and unambiguous."""
        state = _state()
        async with await _client(state, store) as client:
            await client.get("/login")
            resp = await client.post("/api/v2/operations", json={"kind": "all_off"})
            assert resp.status in (202, 409)  # started, or something already running

    @pytest.mark.asyncio
    async def test_anonymous_cannot_start_one(self, store: Store) -> None:
        async with await _client(_state(), store) as client:
            resp = await client.post("/api/v2/operations", json={"kind": "all_on"})
            assert resp.status == 401


class TestCancel:
    @pytest.mark.asyncio
    async def test_cancel_marks_the_running_operation(self, store: Store) -> None:
        state = _state()
        op = _running(state)

        async with await _client(state, store) as client:
            await client.get("/login")
            resp = await client.post("/api/v2/operations/op-abc/cancel")
            assert resp.status == 200

        assert op.cancel_requested is True

    @pytest.mark.asyncio
    async def test_cancelling_a_finished_operation_is_a_404(self, store: Store) -> None:
        """A completed operation stays in current_operation, so matching on id
        alone would report a successful cancel of something already over."""
        state = _state()
        op = _running(state)
        op.state = "complete"

        async with await _client(state, store) as client:
            await client.get("/login")
            resp = await client.post("/api/v2/operations/op-abc/cancel")
            assert resp.status == 404

        assert op.cancel_requested is False

    @pytest.mark.asyncio
    async def test_cancelling_an_unknown_operation_is_a_coded_404(self, store: Store) -> None:
        state = _state()
        _running(state)
        async with await _client(state, store) as client:
            await client.get("/login")
            resp = await client.post("/api/v2/operations/not-this-one/cancel")
            assert resp.status == 404
            assert (await resp.json())["error"]["code"] == "unknown_operation"


class TestNoCollectorRefusesTheWholeOperation:
    """`_build_targets` includes every assigned plug on an all-on, so through
    a dead tap an operation would attempt 33 machines and fail all 33, one
    audit row each. Refuse the operation up front instead, naming the cause."""

    async def test_all_on_with_no_tap_connected_is_409(self, store: Store) -> None:
        from juice.collector_tap import TapControl

        state = _state()
        app = create_app(state, store, dev_auth=True, tap_control=TapControl())
        async with TestClient(TestServer(app)) as client:
            await client.get("/login")
            resp = await client.post("/api/v2/operations", json={"kind": "all_on"})
            body = await resp.json()

        assert resp.status == 409, body
        assert body["error"]["code"] == "not_controllable"
        assert "collector" in body["error"]["message"]
        assert state.current_operation is None

    async def test_with_a_tap_connected_the_operation_starts(self, store: Store) -> None:
        from juice.collector_tap import TapControl

        state = _state()
        control = TapControl()

        async def send(_frame):
            pass

        control.connect("bumper", send)
        app = create_app(state, store, dev_auth=True, tap_control=control)
        async with TestClient(TestServer(app)) as client:
            await client.get("/login")
            resp = await client.post("/api/v2/operations", json={"kind": "all_off"})
        assert resp.status in (202, 200), await resp.text()


# --- What an operation will do, and what it did, by machine -------------------
#
# The app speaks asset tags, never plug ids, and a confirmation has to say
# exactly what will happen and what will be left alone, and why. Only the
# server knows its own rules (`_build_targets`), so it says.


def _reading(on: bool, watts: float) -> PlugReading:
    return PlugReading(
        child_id="c", alias="a", is_on=on, watts=watts, voltage=120.0, amps=0.0, total_kwh=0.0
    )


def _floor() -> FloorState:
    """Six machines, one for each way an operation can treat one.

    1 Godzilla      2021  on, drawing
    2 Comet         1980  off
    3 Blackout      1990  off, locked off
    4 Funhouse      1990  on, locked on
    5 Whirlwind     1988  on, being played
    6 Gorgar        1979  never read
    7 (no machine)        an empty outlet, off
    """
    from collections import deque

    from juice.state import Calibration

    state = FloorState()
    machines = {
        1: ("Godzilla", "M0001", 2021, _reading(True, 210.0)),
        2: ("Comet", "M0002", 1980, _reading(False, 0.0)),
        3: ("Blackout", "M0003", 1990, _reading(False, 0.0)),
        4: ("Funhouse", "M0004", 1990, _reading(True, 150.0)),
        5: ("Whirlwind", "M0005", 1988, _reading(True, 260.0)),
        6: ("Gorgar", "M0006", 1979, None),
    }
    for plug_id, (name, tag, year, reading) in machines.items():
        state.plugs[plug_id] = (DEV, f"{DEV}{plug_id:02d}", f"{name} - {tag}")
        state.plug_has_emeter[plug_id] = True
        state.assignments[plug_id] = (name, tag, year)
        if reading is not None:
            state.plug_readings[plug_id] = reading
    state.plugs[7] = (DEV, f"{DEV}07", "Spare outlet")
    state.plug_readings[7] = _reading(False, 0.0)
    state.lock_modes["M0003"] = "off"
    state.lock_modes["M0004"] = "on"
    cal = Calibration(idle_max_rsd=1.0, play_min_rsd=5.0)
    state.calibrations[5] = cal
    state.watt_buffers[5] = deque(
        [200.0, 280.0, 220.0, 320.0, 260.0, 310.0, 230.0, 290.0] * 6, maxlen=64
    )
    return state


def _names(entries: list[dict]) -> list[str]:
    return [e["name"] for e in entries]


class TestPreview:
    @pytest.mark.asyncio
    async def test_all_on_says_what_it_will_switch_and_what_it_leaves_alone(
        self, store: Store
    ) -> None:
        async with await _client(_floor(), store) as client:
            await client.get("/login")
            resp = await client.get("/api/v2/operations/preview?kind=all_on")
            assert resp.status == 200, await resp.text()
            plan = await resp.json()

        assert plan["kind"] == "all_on"
        # Oldest first; the empty outlet goes too, all at once at the start.
        assert plan["targets"] == [
            {"asset_id": None, "name": "Spare outlet"},
            {"asset_id": "M0006", "name": "Gorgar"},
            {"asset_id": "M0002", "name": "Comet"},
        ]
        assert sorted((s["asset_id"], s["reason"]) for s in plan["skipped"]) == [
            ("M0001", "already_on"),
            ("M0003", "locked_off"),
            ("M0004", "already_on"),
            ("M0005", "already_on"),
        ]

    @pytest.mark.asyncio
    async def test_all_off_leaves_games_in_play_and_says_so(self, store: Store) -> None:
        async with await _client(_floor(), store) as client:
            await client.get("/login")
            plan = await (await client.get("/api/v2/operations/preview?kind=all_off")).json()

        assert _names(plan["targets"]) == ["Godzilla"]
        assert sorted((s["asset_id"], s["reason"]) for s in plan["skipped"]) == [
            ("M0002", "already_off"),
            ("M0003", "already_off"),
            ("M0004", "locked_on"),
            ("M0005", "playing"),
            ("M0006", "no_reading"),
        ]

    @pytest.mark.asyncio
    async def test_asks_which_kind(self, store: Store) -> None:
        async with await _client(_floor(), store) as client:
            await client.get("/login")
            resp = await client.get("/api/v2/operations/preview?kind=sideways")
            assert resp.status == 400
            assert (await resp.json())["error"]["code"] == "bad_request"

    @pytest.mark.asyncio
    async def test_is_for_those_who_can_switch_machines(self, store: Store) -> None:
        async with await _client(_floor(), store) as client:
            resp = await client.get("/api/v2/operations/preview?kind=all_on")
            assert resp.status == 401


class TestOperationByMachine:
    @pytest.mark.asyncio
    async def test_starting_one_answers_with_what_it_will_do(self, store: Store) -> None:
        state = _floor()
        async with await _client(state, store) as client:
            await client.get("/login")
            resp = await client.post("/api/v2/operations", json={"kind": "all_off"})
            assert resp.status == 202, await resp.text()
            operation = (await resp.json())["operation"]

        assert operation["kind"] == "all_off"
        assert operation["state"] == "running"
        assert _names(operation["targets"]) == ["Godzilla"]
        assert {s["asset_id"]: s["reason"] for s in operation["skipped"]}["M0005"] == "playing"
        assert operation["started_by"]
        assert set(operation) == {
            "operation_id",
            "kind",
            "state",
            "started_at",
            "started_by",
            "targets",
            "current",
            "switched",
            "failed",
            "skipped",
        }

    @pytest.mark.asyncio
    async def test_the_running_one_and_a_refusal_carry_the_same_shape(self, store: Store) -> None:
        state = _state()
        _running(state)
        async with await _client(state, store) as client:
            await client.get("/login")
            current = (await (await client.get("/api/v2/operations/current")).json())["operation"]
            refused = await (
                await client.post("/api/v2/operations", json={"kind": "all_off"})
            ).json()

        assert current["operation_id"] == "op-abc"
        assert refused["error"]["detail"]["operation"] == current


class _Plug:
    """Takes every command, or refuses every one with `fail`."""

    alias = "x"

    def __init__(self, fail: bool = False) -> None:
        self.fail = fail

    async def turn_on(self) -> None:
        if self.fail:
            raise RuntimeError("strip did not answer")

    turn_off = turn_on


def _all_on(fail: set[int] = frozenset()) -> tuple[FloorState, Operation]:  # type: ignore[assignment]
    from juice.server import plan_operation

    state = _floor()
    state.plug_objects = {pid: _Plug(fail=pid in fail) for pid in state.plugs}
    targets, _instant_count, skipped = plan_operation(state, "all_on")
    op = Operation(
        id="op-1",
        kind="all_on",
        started_at=datetime.now(UTC),
        started_by="dana@theflip.museum",
        targets=targets,
        skipped=skipped,
    )
    state.current_operation = op
    return state, op


def _instant(state: FloorState) -> int:
    from juice.server import plan_operation

    return plan_operation(state, "all_on")[1]


class TestOperationFrames:
    """Everyone signed in sees a run start, move and end, whoever started it."""

    @pytest.mark.asyncio
    async def test_a_run_publishes_itself_at_every_step(self, store: Store) -> None:
        from juice.server import run_operation

        state, op = _all_on(fail={2})
        queue: asyncio.Queue = asyncio.Queue()
        state.event_subscribers.add(queue)

        async with relays_follow(state):
            await run_operation(state, store, op, on=True, sleep=0, instant_count=_instant(state))

        frames = []
        while not queue.empty():
            event = queue.get_nowait()
            if event["type"] == "operation":
                frames.append(event["operation"])
        assert [f["state"] for f in frames][-1] == "complete"
        assert all(f["state"] == "running" for f in frames[:-1])
        progress = [len(f["switched"]) + len(f["failed"]) for f in frames]
        assert progress == sorted(progress) and progress[0] == 0 and progress[-1] == 3
        last = frames[-1]
        assert sorted(_names(last["switched"])) == ["Gorgar", "Spare outlet"]
        assert last["failed"] == [
            {"asset_id": "M0002", "name": "Comet", "error": "strip did not answer"}
        ]
        assert ("M0003", "locked_off") in [(s["asset_id"], s["reason"]) for s in last["skipped"]]
        assert last["current"] is None

    @pytest.mark.asyncio
    async def test_switched_means_the_relay_was_seen_to_move(
        self, store: Store, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The strip taking the command isn't enough: a machine whose relay
        never reads as asked is failed, and the run waits to say so."""
        import juice.commands
        from juice.server import run_operation

        monkeypatch.setattr(juice.commands, "POWER_TIMEOUT_MS", 300)
        state, op = _all_on()
        gorgar = next(p for p, (name, _a, _y) in state.assignments.items() if name == "Gorgar")

        async with relays_follow(state, stuck=frozenset({gorgar})):
            await run_operation(state, store, op, on=True, sleep=0, instant_count=_instant(state))

        assert op.state == "complete"
        assert gorgar not in op.completed
        assert (gorgar, "relay never confirmed") in op.failed
        assert len(op.completed) == 2  # the spare outlet and Comet

    @pytest.mark.asyncio
    async def test_a_stopped_run_holds_its_slot_until_every_relay_has_settled(
        self, store: Store, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Stop ends the switching, not the run: until the last relay has
        agreed or timed out, nothing else may start, and no frame says it ended."""
        import juice.commands
        from juice.server import run_operation

        monkeypatch.setattr(juice.commands, "POWER_TIMEOUT_MS", 300)
        state, op = _all_on()
        machines = [p for p in op.targets if state.assignments.get(p)]
        stuck, *rest = machines
        assert rest, "the fixture floor needs a machine after the stuck one"

        class Stopping(_Plug):
            async def turn_on(self) -> None:
                op.cancel_requested = True

        state.plug_objects[stuck] = Stopping()
        queue: asyncio.Queue = asyncio.Queue()
        state.event_subscribers.add(queue)

        async with relays_follow(state, stuck=frozenset({stuck})):
            run = asyncio.create_task(
                run_operation(state, store, op, on=True, sleep=0, instant_count=_instant(state))
            )
            await asyncio.sleep(0.1)
            assert not run.done()
            assert op.state == "running"
            assert state.current_operation is op
            await run

        assert op.state == "cancelled"
        assert state.current_operation is None
        assert (stuck, "relay never confirmed") in op.failed
        assert not set(rest) & set(op.completed)  # never switched
        ended = []
        while not queue.empty():
            event = queue.get_nowait()
            if event["type"] == "operation" and event["operation"]["state"] != "running":
                ended.append(event["operation"])
        assert len(ended) == 1
        assert [f["error"] for f in ended[0]["failed"]] == ["relay never confirmed"]

    @pytest.mark.asyncio
    async def test_a_run_ending_leaves_another_runs_slot_alone(self, store: Store) -> None:
        from juice.server import run_operation

        state, op = _all_on()
        other = Operation(
            id="op-2",
            kind="all_off",
            started_at=datetime.now(UTC),
            started_by="lee@theflip.museum",
            targets=[],
        )
        async with relays_follow(state):
            run = asyncio.create_task(
                run_operation(state, store, op, on=True, sleep=0, instant_count=_instant(state))
            )
            await asyncio.sleep(0)
            state.current_operation = other
            await run
        assert state.current_operation is other

    def test_the_stream_passes_them_to_the_signed_in_only(self) -> None:
        from juice.api.v2.stream import project

        frame = {"type": "operation", "operation": {"operation_id": "op-1"}}
        assert project(frame, public=False) == frame
        assert project(frame, public=True) is None
