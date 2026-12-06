"""Putting a game on an outlet, and taking one off, by writing Kasa labels.

docs/app-v2/outlet_assignment.md, step 6. The routes refuse what they can
without the network, answer 202 with the writes, and run them in the
background, one change at a time, the old outlet cleared first. On tap's ok
juice applies the label itself; each write leaves an audit row.
"""

from __future__ import annotations

import asyncio

import pytest
from aiohttp.test_utils import TestClient, TestServer

from juice.collector_tap import TapCommandFailedError
from juice.floor_state import FloorState
from juice.server import create_app
from juice.store import Store

STRIP = "STRIP_A"
OTHER = "STRIP_B"
MACHINES = {
    "M0003": {"name": "Comet", "year": 1985, "short_name": None},
    "M0009": {"name": "Star Trip", "year": 1979, "short_name": None},
    # The e2e fixture's id for a game with no meter: no label assigns it.
    "S0001": {"name": "Duck Locker", "year": None, "short_name": None},
    "M0042": {
        "name": "Star Wars Episode I: The Phantom Menace Pinball",
        "year": 1999,
        "short_name": None,
    },
}


class _LabelPlug:
    """A plug object that takes labels: records them, or fails as told."""

    def __init__(self, alias: str) -> None:
        self.alias = alias
        self.labels: list[str] = []
        self.fail: Exception | None = None
        self.gate: asyncio.Event | None = None

    async def turn_on(self) -> None: ...

    async def turn_off(self) -> None: ...

    async def set_alias(self, alias: str) -> None:
        if self.gate is not None:
            await self.gate.wait()
        if self.fail is not None:
            raise self.fail
        self.labels.append(alias)


@pytest.fixture
def store():
    with Store(":memory:") as s:
        yield s


def _floor(store: Store) -> FloorState:
    """Comet on outlet 1 of strip A; outlet 2 of A says Unused; outlet 1 of
    strip B is a neon sign; Star Trip is on no outlet."""
    from juice.collector_tap import apply_devices

    state = FloorState()
    state.flipfix_machines = dict(MACHINES)
    entries = [
        {"device_id": STRIP, "child_id": f"{STRIP}00", "alias": "Comet - M0003"},
        {"device_id": STRIP, "child_id": f"{STRIP}01", "alias": "Unused"},
        {"device_id": OTHER, "child_id": f"{OTHER}00", "alias": "West Neon"},
    ]
    from datetime import UTC, datetime

    apply_devices(state, store, entries, MACHINES, datetime(2026, 12, 1, tzinfo=UTC))
    for plug_id, (_d, _c, alias) in state.plugs.items():
        state.plug_objects[plug_id] = _LabelPlug(alias)
    return state


def _plug(state: FloorState, alias: str) -> int:
    return next(p for p, (_d, _c, a) in state.plugs.items() if a == alias)


async def _client(state: FloorState, store: Store) -> TestClient:
    return TestClient(TestServer(create_app(state, store, dev_auth=True)))


async def _finished(state: FloorState) -> None:
    relabel = state.current_relabel
    assert relabel is not None
    await relabel.task


class TestPut:
    async def test_a_move_clears_the_old_outlet_then_labels_the_new(self, store: Store) -> None:
        state = _floor(store)
        old, new = _plug(state, "Comet - M0003"), _plug(state, "Unused")
        async with await _client(state, store) as client:
            await client.get("/login")
            resp = await client.put(f"/api/v2/outlets/{new}/game", json={"asset_id": "M0003"})
            assert resp.status == 202
            body = await resp.json()
            await _finished(state)

        relabel = body["relabel"]
        assert relabel["kind"] == "put"
        assert relabel["asset_id"] == "M0003"
        assert relabel["plug_id"] == new
        assert [(w["plug_id"], w["before"], w["after"]) for w in relabel["writes"]] == [
            (old, "Comet - M0003", "Unused"),
            (new, "Unused", "Comet - M0003"),
        ]
        assert state.plug_objects[old].labels == ["Unused"]
        assert state.plug_objects[new].labels == ["Comet - M0003"]
        # Applied by juice on the ok, without waiting for tap's roster.
        assert state.assignments[new][1] == "M0003"
        assert old not in state.assignments
        assert state.current_relabel.state == "done"

    async def test_a_game_on_no_outlet_is_one_write(self, store: Store) -> None:
        state = _floor(store)
        neon = _plug(state, "West Neon")
        async with await _client(state, store) as client:
            await client.get("/login")
            resp = await client.put(f"/api/v2/outlets/{neon}/game", json={"asset_id": "M0009"})
            assert resp.status == 202
            await _finished(state)

        assert state.plug_objects[neon].labels == ["Star Trip - M0009"]
        assert state.assignments[neon] == ("Star Trip", "M0009", 1979)

    async def test_a_long_name_is_cut_and_says_so(self, store: Store) -> None:
        state = _floor(store)
        spare = _plug(state, "Unused")
        async with await _client(state, store) as client:
            await client.get("/login")
            resp = await client.put(f"/api/v2/outlets/{spare}/game", json={"asset_id": "M0042"})
            body = await resp.json()
            await _finished(state)

        assert body["relabel"]["shortened"] is True
        label = body["relabel"]["writes"][0]["after"]
        assert label.endswith(" - M0042") and len(label.encode()) <= 32

    async def test_the_game_already_there_writes_nothing(self, store: Store) -> None:
        state = _floor(store)
        comet = _plug(state, "Comet - M0003")
        async with await _client(state, store) as client:
            await client.get("/login")
            resp = await client.put(f"/api/v2/outlets/{comet}/game", json={"asset_id": "M0003"})
            assert resp.status == 200
            assert await resp.json() == {"ok": True, "already": True}
        assert state.current_relabel is None


class TestFree:
    async def test_the_outlet_is_labelled_unused(self, store: Store) -> None:
        state = _floor(store)
        comet = _plug(state, "Comet - M0003")
        async with await _client(state, store) as client:
            await client.get("/login")
            resp = await client.delete(f"/api/v2/outlets/{comet}/game")
            assert resp.status == 202
            body = await resp.json()
            await _finished(state)

        assert body["relabel"]["kind"] == "free"
        assert body["relabel"]["asset_id"] == "M0003"
        assert state.plug_objects[comet].labels == ["Unused"]
        assert comet not in state.assignments

    async def test_an_outlet_with_no_game_writes_nothing(self, store: Store) -> None:
        state = _floor(store)
        neon = _plug(state, "West Neon")
        async with await _client(state, store) as client:
            await client.get("/login")
            resp = await client.delete(f"/api/v2/outlets/{neon}/game")
            assert resp.status == 200
        assert state.plug_objects[neon].labels == []

    async def test_a_free_for_a_game_no_longer_there_is_refused(self, store: Store) -> None:
        """The game confirmed is the one freed: someone may have put another
        on the outlet while the question was open."""
        state = _floor(store)
        comet = _plug(state, "Comet - M0003")
        async with await _client(state, store) as client:
            await client.get("/login")
            resp = await client.delete(f"/api/v2/outlets/{comet}/game?asset_id=M0009")
            assert resp.status == 409
            body = await resp.json()

        assert body["error"]["code"] == "outlet_changed"
        assert body["error"]["detail"]["machine"] == {"asset_id": "M0003", "name": "Comet"}
        assert state.plug_objects[comet].labels == []

    async def test_a_free_for_a_game_on_an_outlet_now_free_is_refused(self, store: Store) -> None:
        state = _floor(store)
        neon = _plug(state, "West Neon")
        async with await _client(state, store) as client:
            await client.get("/login")
            resp = await client.delete(f"/api/v2/outlets/{neon}/game?asset_id=M0003")
            assert resp.status == 409
            body = await resp.json()

        assert body["error"]["code"] == "outlet_changed"
        assert "machine" not in body["error"].get("detail", {})

    async def test_a_free_naming_the_game_there_goes_ahead(self, store: Store) -> None:
        state = _floor(store)
        comet = _plug(state, "Comet - M0003")
        async with await _client(state, store) as client:
            await client.get("/login")
            resp = await client.delete(f"/api/v2/outlets/{comet}/game?asset_id=M0003")
            assert resp.status == 202
            await _finished(state)
        assert state.plug_objects[comet].labels == ["Unused"]


class TestReplace:
    """Replacing a game on its outlet: one write, from the old game's label to
    the new one's, bound to the game the person meant to replace."""

    async def _put(self, state, store, plug_id, body):
        async with await _client(state, store) as client:
            await client.get("/login")
            resp = await client.put(f"/api/v2/outlets/{plug_id}/game", json=body)
            answer = await resp.json()
            if resp.status == 202:
                await _finished(state)
            return resp.status, answer

    async def test_the_label_goes_straight_to_the_new_game(self, store: Store) -> None:
        state = _floor(store)
        comet = _plug(state, "Comet - M0003")
        status, body = await self._put(
            state, store, comet, {"asset_id": "M0009", "replacing": "M0003"}
        )
        assert status == 202
        assert [(w["plug_id"], w["before"], w["after"]) for w in body["relabel"]["writes"]] == [
            (comet, "Comet - M0003", "Star Trip - M0009"),
        ]
        assert state.plug_objects[comet].labels == ["Star Trip - M0009"]
        assert state.assignments[comet][1] == "M0009"
        assert all(tag != "M0003" for _n, tag, _y in state.assignments.values())

    async def test_a_new_game_on_another_outlet_moves(self, store: Store) -> None:
        state = _floor(store)
        comet, spare = _plug(state, "Comet - M0003"), _plug(state, "Unused")
        neon = _plug(state, "West Neon")
        # Star Trip on outlet 2 of A, to be put where Comet is.
        state.plugs[spare] = (*state.plugs[spare][:2], "Star Trip - M0009")
        state.plug_objects[spare].alias = "Star Trip - M0009"
        state.assignments[spare] = ("Star Trip", "M0009", 1979)
        status, body = await self._put(
            state, store, comet, {"asset_id": "M0009", "replacing": "M0003"}
        )
        assert status == 202
        assert [(w["plug_id"], w["after"]) for w in body["relabel"]["writes"]] == [
            (spare, "Unused"),
            (comet, "Star Trip - M0009"),
        ]
        assert neon not in [w["plug_id"] for w in body["relabel"]["writes"]]

    async def test_another_game_there_now_is_refused(self, store: Store) -> None:
        state = _floor(store)
        comet = _plug(state, "Comet - M0003")
        status, body = await self._put(
            state, store, comet, {"asset_id": "M0009", "replacing": "M0042"}
        )
        assert status == 409
        assert body["error"]["code"] == "outlet_changed"
        assert body["error"]["detail"]["machine"] == {"asset_id": "M0003", "name": "Comet"}
        assert state.plug_objects[comet].labels == []

    async def test_an_outlet_emptied_since_is_filled(self, store: Store) -> None:
        """Nothing anyone confirmed is overwritten."""
        state = _floor(store)
        spare = _plug(state, "Unused")
        status, _body = await self._put(
            state, store, spare, {"asset_id": "M0009", "replacing": "M0003"}
        )
        assert status == 202
        assert state.plug_objects[spare].labels == ["Star Trip - M0009"]

    async def test_the_new_game_already_there_is_nothing_to_do(self, store: Store) -> None:
        state = _floor(store)
        comet = _plug(state, "Comet - M0003")
        status, body = await self._put(
            state, store, comet, {"asset_id": "M0003", "replacing": "M0009"}
        )
        assert status == 200
        assert body == {"ok": True, "already": True}

    @pytest.mark.parametrize("replacing", [3, "", None])
    async def test_a_bad_replacing_is_400(self, store: Store, replacing) -> None:
        state = _floor(store)
        comet = _plug(state, "Comet - M0003")
        status, body = await self._put(
            state, store, comet, {"asset_id": "M0009", "replacing": replacing}
        )
        assert status == 400
        assert body["error"]["code"] == "bad_request"

    async def test_the_preview_replaces_too(self, store: Store) -> None:
        state = _floor(store)
        comet = _plug(state, "Comet - M0003")
        async with await _client(state, store) as client:
            await client.get("/login")
            ok = await client.get(
                f"/api/v2/outlets/{comet}/game/preview?asset_id=M0009&replacing=M0003"
            )
            assert ok.status == 200
            writes = (await ok.json())["writes"]
            stale = await client.get(
                f"/api/v2/outlets/{comet}/game/preview?asset_id=M0009&replacing=M0042"
            )
            assert stale.status == 409
            assert (await stale.json())["error"]["code"] == "outlet_changed"
        assert [(w["plug_id"], w["after"]) for w in writes] == [(comet, "Star Trip - M0009")]


class TestPreview:
    async def test_what_a_put_would_write(self, store: Store) -> None:
        state = _floor(store)
        old, new = _plug(state, "Comet - M0003"), _plug(state, "Unused")
        async with await _client(state, store) as client:
            await client.get("/login")
            resp = await client.get(f"/api/v2/outlets/{new}/game/preview?asset_id=M0003")
            assert resp.status == 200
            body = await resp.json()

        assert [(w["plug_id"], w["after"]) for w in body["writes"]] == [
            (old, "Unused"),
            (new, "Comet - M0003"),
        ]
        assert body["shortened"] is False
        assert state.current_relabel is None, "a preview writes nothing"
        assert state.plug_objects[new].labels == []

    async def test_what_a_free_would_write(self, store: Store) -> None:
        state = _floor(store)
        comet = _plug(state, "Comet - M0003")
        async with await _client(state, store) as client:
            await client.get("/login")
            body = await (await client.get(f"/api/v2/outlets/{comet}/game/preview")).json()
        assert [(w["plug_id"], w["after"]) for w in body["writes"]] == [(comet, "Unused")]

    async def test_a_preview_refuses_as_the_change_would(self, store: Store) -> None:
        state = _floor(store)
        neon = _plug(state, "West Neon")
        async with await _client(state, store) as client:
            await client.get("/login")
            resp = await client.get(f"/api/v2/outlets/{neon}/game/preview?asset_id=M9999")
            assert resp.status == 400
            assert (await resp.json())["error"]["code"] == "unknown_machine"


class TestRefusals:
    async def _put(self, state, store, plug_id, body=None, *, login=True):
        async with await _client(state, store) as client:
            if login:
                await client.get("/login")
            resp = await client.put(
                f"/api/v2/outlets/{plug_id}/game",
                json={"asset_id": "M0009"} if body is None else body,
            )
            return resp.status, await resp.json()

    async def test_signed_out_is_401(self, store: Store) -> None:
        state = _floor(store)
        status, _ = await self._put(state, store, _plug(state, "Unused"), login=False)
        assert status == 401

    async def test_an_unknown_outlet_is_404(self, store: Store) -> None:
        status, body = await self._put(_floor(store), store, 999)
        assert status == 404
        assert body["error"]["code"] == "unknown_outlet"

    @pytest.mark.parametrize("body", [{}, {"asset_id": 3}, {"asset_id": ""}, []])
    async def test_a_bad_body_is_400(self, store: Store, body) -> None:
        state = _floor(store)
        status, answer = await self._put(state, store, _plug(state, "Unused"), body)
        assert status == 400
        assert answer["error"]["code"] == "bad_request"

    async def test_a_game_flipfix_does_not_know_is_400(self, store: Store) -> None:
        state = _floor(store)
        status, body = await self._put(state, store, _plug(state, "Unused"), {"asset_id": "M9999"})
        assert status == 400
        assert body["error"]["code"] == "unknown_machine"

    async def test_a_game_no_label_can_assign_is_refused_before_anything_is_sent(
        self, store: Store
    ) -> None:
        """Only `M\\d+` assigns: a label for S0001 would be taken by the strip
        and assign nothing."""
        state = _floor(store)
        status, body = await self._put(state, store, _plug(state, "Unused"), {"asset_id": "S0001"})
        assert status == 400
        assert body["error"]["code"] == "bad_request"
        assert "S0001" in body["error"]["message"]
        assert state.current_relabel is None

    async def test_an_outlet_with_another_game_is_taken(self, store: Store) -> None:
        state = _floor(store)
        status, body = await self._put(state, store, _plug(state, "Comet - M0003"))
        assert status == 409
        assert body["error"]["code"] == "outlet_taken"
        assert body["error"]["detail"]["machine"] == {"asset_id": "M0003", "name": "Comet"}

    async def test_an_outlet_juice_cannot_write_is_not_controllable(self, store: Store) -> None:
        state = _floor(store)
        spare = _plug(state, "Unused")
        del state.plug_objects[spare]
        status, body = await self._put(state, store, spare)
        assert status == 409
        assert body["error"]["code"] == "not_controllable"

    async def test_an_unreachable_strip_is_not_controllable(self, store: Store) -> None:
        """Including the strip a move clears: the old outlet is written first."""
        from datetime import UTC, datetime

        state = _floor(store)
        state.offline_since[STRIP] = datetime(2026, 12, 1, tzinfo=UTC)
        status, body = await self._put(
            state, store, _plug(state, "West Neon"), {"asset_id": "M0003"}
        )
        assert status == 409
        assert body["error"]["code"] == "not_controllable"
        assert state.current_relabel is None

    async def test_a_command_in_flight_on_a_written_outlet(self, store: Store) -> None:
        state = _floor(store)
        comet = _plug(state, "Comet - M0003")
        state.commands.open(
            kind="turn_off", plug_id=comet, actor="dana", source="individual", asset_id="M0003"
        )
        status, body = await self._put(state, store, _plug(state, "Unused"), {"asset_id": "M0003"})
        assert status == 409
        assert body["error"]["code"] == "command_in_flight"

    async def test_one_change_at_a_time(self, store: Store) -> None:
        state = _floor(store)
        spare, neon = _plug(state, "Unused"), _plug(state, "West Neon")
        gate = asyncio.Event()
        state.plug_objects[spare].gate = gate
        async with await _client(state, store) as client:
            await client.get("/login")
            first = await client.put(f"/api/v2/outlets/{spare}/game", json={"asset_id": "M0009"})
            assert first.status == 202
            second = await client.put(f"/api/v2/outlets/{neon}/game", json={"asset_id": "M0042"})
            assert second.status == 409
            body = await second.json()
            gate.set()
            await _finished(state)

        assert body["error"]["code"] == "relabel_in_flight"
        assert body["error"]["detail"]["relabel"]["asset_id"] == "M0009"

    async def test_the_collector_offline_refuses(self, store: Store) -> None:
        from juice.collector_tap import TapControl

        state = _floor(store)
        app = create_app(state, store, dev_auth=True)
        app["tap_control"] = TapControl()  # nothing connected
        async with TestClient(TestServer(app)) as client:
            await client.get("/login")
            resp = await client.put(
                f"/api/v2/outlets/{_plug(state, 'Unused')}/game", json={"asset_id": "M0009"}
            )
            assert resp.status == 409
            assert (await resp.json())["error"]["code"] == "not_controllable"


class TestFailures:
    async def test_a_failed_first_write_sends_nothing_more(self, store: Store) -> None:
        state = _floor(store)
        old, new = _plug(state, "Comet - M0003"), _plug(state, "Unused")
        state.plug_objects[old].fail = TapCommandFailedError("TapError: label refused")
        async with await _client(state, store) as client:
            await client.get("/login")
            await client.put(f"/api/v2/outlets/{new}/game", json={"asset_id": "M0003"})
            await _finished(state)

        relabel = state.current_relabel
        assert relabel.state == "failed"
        assert [s.phase for s in relabel.steps] == ["failed", "not_sent"]
        assert "label refused" in relabel.steps[0].error
        assert state.plug_objects[new].labels == []
        assert state.assignments[old][1] == "M0003", "nothing applied that tap did not take"

    async def test_a_failed_second_write_leaves_the_game_on_no_outlet(self, store: Store) -> None:
        state = _floor(store)
        old, new = _plug(state, "Comet - M0003"), _plug(state, "Unused")
        state.plug_objects[new].fail = TapCommandFailedError("TapError: label refused")
        async with await _client(state, store) as client:
            await client.get("/login")
            await client.put(f"/api/v2/outlets/{new}/game", json={"asset_id": "M0003"})
            await _finished(state)

        assert [s.phase for s in state.current_relabel.steps] == ["done", "failed"]
        assert old not in state.assignments and new not in state.assignments

    async def test_a_label_juice_cannot_record_fails_the_step(
        self, store: Store, monkeypatch
    ) -> None:
        """The strip took it, but the store refused the assignment: not `done`,
        and nothing after it is sent."""
        state = _floor(store)
        old, new = _plug(state, "Comet - M0003"), _plug(state, "Unused")

        def refuse(*_args, **_kwargs):
            raise RuntimeError("the store is read-only")

        monkeypatch.setattr(store, "update_assignment", refuse)
        async with await _client(state, store) as client:
            await client.get("/login")
            await client.put(f"/api/v2/outlets/{new}/game", json={"asset_id": "M0003"})
            await _finished(state)

        relabel = state.current_relabel
        assert relabel.state == "failed"
        assert [s.phase for s in relabel.steps] == ["failed", "not_sent"]
        assert "read-only" in relabel.steps[0].error
        assert state.plug_objects[old].labels == ["Unused"], "the strip has it; juice says so"
        assert state.plug_objects[new].labels == []

    async def test_freeing_works_before_flipfix_has_answered(self, store: Store) -> None:
        """`Unused` names no game, so it needs no roster to take one off."""
        state = _floor(store)
        state.flipfix_machines = {}
        comet = _plug(state, "Comet - M0003")
        async with await _client(state, store) as client:
            await client.get("/login")
            resp = await client.delete(f"/api/v2/outlets/{comet}/game")
            assert resp.status == 202
            await _finished(state)

        assert state.current_relabel.state == "done"
        assert comet not in state.assignments
        still = store._conn.execute(
            "SELECT count(*) FROM assignments WHERE plug_id = ? AND assigned_until IS NULL",
            [comet],
        ).fetchone()[0]
        assert still == 0

    async def test_silence_is_retried(self, store: Store) -> None:
        state = _floor(store)
        spare = _plug(state, "Unused")
        plug = state.plug_objects[spare]
        tries = []

        async def flaky(alias: str) -> None:
            tries.append(alias)
            if len(tries) == 1:
                raise TimeoutError("tap gave no answer")

        plug.set_alias = flaky
        async with await _client(state, store) as client:
            await client.get("/login")
            await client.put(f"/api/v2/outlets/{spare}/game", json={"asset_id": "M0009"})
            await _finished(state)

        assert tries == ["Star Trip - M0009", "Star Trip - M0009"]
        assert state.current_relabel.state == "done"

    async def test_a_finished_change_frees_the_slot(self, store: Store) -> None:
        state = _floor(store)
        spare, neon = _plug(state, "Unused"), _plug(state, "West Neon")
        async with await _client(state, store) as client:
            await client.get("/login")
            await client.put(f"/api/v2/outlets/{spare}/game", json={"asset_id": "M0009"})
            await _finished(state)
            resp = await client.put(f"/api/v2/outlets/{neon}/game", json={"asset_id": "M0042"})
            assert resp.status == 202
            await _finished(state)


class TestAudit:
    async def test_a_move_leaves_a_row_per_outlet_naming_the_game(self, store: Store) -> None:
        state = _floor(store)
        old, new = _plug(state, "Comet - M0003"), _plug(state, "Unused")
        async with await _client(state, store) as client:
            await client.get("/login")
            await client.put(f"/api/v2/outlets/{new}/game", json={"asset_id": "M0003"})
            await _finished(state)
            body = await (await client.get("/api/v2/power-events?asset_id=M0003")).json()

        rows = [
            (e["action"], e["plug_id"], e["result"], e["message"], e["machine"])
            for e in reversed(body["events"])
        ]
        comet = {"name": "Comet", "asset_id": "M0003"}
        assert rows == [
            ("unassign", old, "ok", "Unused", comet),
            ("assign", new, "ok", "Comet - M0003", comet),
        ]
        ids = {e["operation_id"] for e in body["events"]}
        assert ids == {state.current_relabel.id}, "one change, one id: the app pairs them"

    async def test_a_failed_write_is_an_error_row(self, store: Store) -> None:
        state = _floor(store)
        comet = _plug(state, "Comet - M0003")
        state.plug_objects[comet].fail = TapCommandFailedError("TapError: label refused")
        async with await _client(state, store) as client:
            await client.get("/login")
            await client.delete(f"/api/v2/outlets/{comet}/game")
            await _finished(state)
            body = await (await client.get("/api/v2/power-events?asset_id=M0003")).json()

        (event,) = body["events"]
        assert (event["action"], event["result"]) == ("unassign", "error")
        assert "label refused" in event["error"]

    async def test_a_failed_move_shows_on_the_games_page(self, store: Store) -> None:
        """The second write failed: the game is on no outlet, and its page must
        say so. The row names the relabel's game, not the assignment then in
        force, which for an `assign` that failed is nobody."""
        state = _floor(store)
        old, new = _plug(state, "Comet - M0003"), _plug(state, "Unused")
        state.plug_objects[new].fail = TapCommandFailedError("TapError: label refused")
        async with await _client(state, store) as client:
            await client.get("/login")
            await client.put(f"/api/v2/outlets/{new}/game", json={"asset_id": "M0003"})
            await _finished(state)
            body = await (await client.get("/api/v2/power-events?asset_id=M0003")).json()

        rows = [(e["action"], e["plug_id"], e["result"]) for e in reversed(body["events"])]
        assert rows == [("unassign", old, "ok"), ("assign", new, "error")]
        assert body["events"][0]["machine"] == {"name": "Comet", "asset_id": "M0003"}

    async def test_a_game_never_on_an_outlet_has_its_failure_too(self, store: Store) -> None:
        state = _floor(store)
        spare = _plug(state, "Unused")
        state.plug_objects[spare].fail = TapCommandFailedError("TapError: label refused")
        async with await _client(state, store) as client:
            await client.get("/login")
            await client.put(f"/api/v2/outlets/{spare}/game", json={"asset_id": "M0009"})
            await _finished(state)
            resp = await client.get("/api/v2/power-events?asset_id=M0009")
            assert resp.status == 200, "a game on no outlet still has a history"
            body = await resp.json()

        (event,) = body["events"]
        assert (event["action"], event["result"]) == ("assign", "error")
        assert event["machine"] == {"name": "Star Trip", "asset_id": "M0009"}

    @pytest.mark.parametrize("action", ["assign", "unassign", "label"])
    def test_the_old_pages_never_see_label_rows(self, store: Store, action: str) -> None:
        from datetime import UTC, datetime

        plug_id = store.ensure_plug(STRIP, f"{STRIP}00", "Comet - M0003")
        store.record_power_event(
            datetime(2026, 12, 1, tzinfo=UTC), plug_id, action, "individual", "dana", "ok"
        )
        assert store.recent_power_events(locks=False) == []


class TestName:
    """Naming an outlet with no game: PUT /api/v2/outlets/{plug_id}/label."""

    async def test_the_outlet_is_labelled_as_typed(self, store: Store) -> None:
        state = _floor(store)
        spare = _plug(state, "Unused")
        async with await _client(state, store) as client:
            await client.get("/login")
            resp = await client.put(f"/api/v2/outlets/{spare}/label", json={"label": " East Neon "})
            assert resp.status == 202
            body = await resp.json()
            await _finished(state)

        relabel = body["relabel"]
        assert (relabel["kind"], relabel["asset_id"], relabel["name"]) == ("label", None, None)
        assert [(w["before"], w["after"], w["action"]) for w in relabel["writes"]] == [
            ("Unused", "East Neon", "label")
        ]
        assert state.plug_objects[spare].labels == ["East Neon"]
        assert state.plugs[spare][2] == "East Neon"
        assert spare not in state.assignments
        [event] = store.recent_power_events()
        assert (event["action"], event["result"], event["message"]) == ("label", "ok", "East Neon")
        assert event["actor"] != ""

    async def test_an_empty_name_marks_it_unused(self, store: Store) -> None:
        state = _floor(store)
        neon = _plug(state, "West Neon")
        async with await _client(state, store) as client:
            await client.get("/login")
            resp = await client.put(f"/api/v2/outlets/{neon}/label", json={"label": ""})
            assert resp.status == 202
            await _finished(state)
        assert state.plug_objects[neon].labels == ["Unused"]

    async def test_the_same_name_again_is_nothing_to_do(self, store: Store) -> None:
        state = _floor(store)
        neon = _plug(state, "West Neon")
        async with await _client(state, store) as client:
            await client.get("/login")
            resp = await client.put(f"/api/v2/outlets/{neon}/label", json={"label": "West Neon"})
            assert resp.status == 200
            assert await resp.json() == {"ok": True, "already": True}
        assert state.plug_objects[neon].labels == []

    @pytest.mark.parametrize(
        ("label", "says"),
        [("M0042 sign", "asset id"), ("x" * 33, "at most 32 letters"), (42, "'label'")],
    )
    async def test_a_name_that_cannot_be_one_is_refused(
        self, store: Store, label: object, says: str
    ) -> None:
        state = _floor(store)
        spare = _plug(state, "Unused")
        async with await _client(state, store) as client:
            await client.get("/login")
            resp = await client.put(f"/api/v2/outlets/{spare}/label", json={"label": label})
            assert resp.status == 400
            body = await resp.json()
        assert body["error"]["code"] == "bad_request"
        assert says in body["error"]["message"]
        assert state.plug_objects[spare].labels == []

    async def test_an_outlet_with_a_game_is_refused(self, store: Store) -> None:
        """Its label is the game's: Take off the floor frees it first."""
        state = _floor(store)
        comet = _plug(state, "Comet - M0003")
        async with await _client(state, store) as client:
            await client.get("/login")
            resp = await client.put(f"/api/v2/outlets/{comet}/label", json={"label": "East Neon"})
            assert resp.status == 409
            body = await resp.json()
        assert body["error"]["code"] == "outlet_taken"
        assert body["error"]["detail"]["machine"] == {"asset_id": "M0003", "name": "Comet"}

    async def test_a_label_naming_a_game_waits_for_flipfix(self, store: Store) -> None:
        """Before FlipFix answers, juice assigns no game, so it can't tell
        whether the asset tag in a label puts one on the outlet: the label stays."""
        state = _floor(store)
        comet = _plug(state, "Comet - M0003")
        state.flipfix_machines = {}
        del state.assignments[comet]
        async with await _client(state, store) as client:
            await client.get("/login")
            resp = await client.put(f"/api/v2/outlets/{comet}/label", json={"label": "East Neon"})
            assert resp.status == 409
            body = await resp.json()
            preview = await client.get(f"/api/v2/outlets/{comet}/label/preview?label=East%20Neon")
            assert preview.status == 409
            assert (await preview.json())["error"]["code"] == "outlet_taken"
        assert body["error"]["code"] == "outlet_taken"
        assert "M0003" in body["error"]["message"]
        assert "machine" not in body["error"].get("detail", {}), "no game is on it yet"
        assert state.plug_objects[comet].labels == []

    async def test_a_label_naming_a_game_flipfix_knows_is_refused(self, store: Store) -> None:
        """Even with no assignment juice holds (FlipFix added the game since
        the roster frame): the label is the game's, and it soon will be on it."""
        state = _floor(store)
        comet = _plug(state, "Comet - M0003")
        del state.assignments[comet]
        async with await _client(state, store) as client:
            await client.get("/login")
            resp = await client.put(f"/api/v2/outlets/{comet}/label", json={"label": "East Neon"})
            assert resp.status == 409
            body = await resp.json()
        assert body["error"]["code"] == "outlet_taken"
        assert "Comet" in body["error"]["message"]
        assert "machine" not in body["error"].get("detail", {}), "no game is on it yet"
        assert state.plug_objects[comet].labels == []

    async def test_a_label_naming_no_game_flipfix_knows_can_be_renamed(self, store: Store) -> None:
        state = _floor(store)
        spare = _plug(state, "Unused")
        device_id, child_id, _alias = state.plugs[spare]
        state.plugs[spare] = (device_id, child_id, "Gone - M0999")
        async with await _client(state, store) as client:
            await client.get("/login")
            resp = await client.put(f"/api/v2/outlets/{spare}/label", json={"label": "East Neon"})
            assert resp.status == 202
            await _finished(state)
        assert state.plug_objects[spare].labels == ["East Neon"]

    async def test_refused_while_another_change_runs(self, store: Store) -> None:
        state = _floor(store)
        comet, spare = _plug(state, "Comet - M0003"), _plug(state, "Unused")
        state.plug_objects[comet].gate = asyncio.Event()
        async with await _client(state, store) as client:
            await client.get("/login")
            assert (await client.delete(f"/api/v2/outlets/{comet}/game")).status == 202
            resp = await client.put(f"/api/v2/outlets/{spare}/label", json={"label": "East Neon"})
            assert resp.status == 409
            body = await resp.json()
            state.plug_objects[comet].gate.set()
            await _finished(state)
        assert body["error"]["code"] == "relabel_in_flight"

    async def test_what_a_name_would_write(self, store: Store) -> None:
        state = _floor(store)
        spare = _plug(state, "Unused")
        async with await _client(state, store) as client:
            await client.get("/login")
            resp = await client.get(f"/api/v2/outlets/{spare}/label/preview?label=East%20Neon")
            assert resp.status == 200
            body = await resp.json()
            refused = await client.get(f"/api/v2/outlets/{spare}/label/preview?label=M0042")
            assert refused.status == 400
        assert [(w["before"], w["after"], w["action"]) for w in body["writes"]] == [
            ("Unused", "East Neon", "label")
        ]
        assert state.current_relabel is None

    async def test_needs_power_control(self, store: Store) -> None:
        state = _floor(store)
        spare = _plug(state, "Unused")
        async with await _client(state, store) as client:
            resp = await client.put(f"/api/v2/outlets/{spare}/label", json={"label": "East Neon"})
        assert resp.status == 401


class TestStream:
    async def test_each_step_is_a_relabel_frame(self, store: Store) -> None:
        state = _floor(store)
        queue: asyncio.Queue = asyncio.Queue()
        state.event_subscribers.add(queue)
        spare = _plug(state, "Unused")
        async with await _client(state, store) as client:
            await client.get("/login")
            await client.put(f"/api/v2/outlets/{spare}/game", json={"asset_id": "M0009"})
            await _finished(state)

        frames = []
        while not queue.empty():
            frames.append(queue.get_nowait())
        relabels = [f["relabel"] for f in frames if f["type"] == "relabel"]
        assert [(r["state"], r["writes"][0]["phase"]) for r in relabels] == [
            ("running", "waiting"),
            ("running", "pending"),
            ("done", "done"),
        ]
        assert {"type": "assignments"} in frames

    def test_signed_in_only(self) -> None:
        from juice.api.v2.stream import project

        frame = {"type": "relabel", "relabel": {"relabel_id": "r1"}}
        assert project(frame, public=True) is None
        assert project(frame, public=False) == frame

    def test_the_hello_carries_the_running_change(self, store: Store) -> None:
        from juice.api.v2.stream import project

        state = _floor(store)
        assert project({"type": "hello"}, public=False, state=state)["current_relabel"] is None
        assert project({"type": "hello"}, public=True, state=state)["current_relabel"] is None
