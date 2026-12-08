"""Labelling calibration data over `/api/v2` (docs/app-v2/calibration.md).

    GET    /api/v2/calibration
    GET    /api/v2/machines/{asset_id}/calibration
    PUT    /api/v2/machines/{asset_id}/calibration/session   {"label": …}
    POST   /api/v2/machines/{asset_id}/calibration/session/stop
    DELETE /api/v2/machines/{asset_id}/calibration/session

An operator tool: everything needs `control_power`. The session lives on the
server, so every device sees the same one and the same `started_at`.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import msgspec
import pytest
from aiohttp.test_utils import TestClient, TestServer

from juice import calibration_labels as labels
from juice.api.v2.stream import project
from juice.api.v2.wire import CalibrationDetail, CalibrationList, ErrorBody
from juice.floor_state import FloorState
from juice.server import create_app
from juice.state import Calibration
from juice.store import Store

DEV = "DEVICE_A"
LIST = "/api/v2/calibration"
ONE = "/api/v2/machines/M0001/calibration"
SESSION = ONE + "/session"


@pytest.fixture
def store():
    with Store(":memory:") as s:
        assert s.ensure_plug(DEV, DEV + "00", "Godzilla - M0001") == 1
        assert s.ensure_plug(DEV, DEV + "01", "Jukebox - M0090") == 2
        godzilla = s.ensure_machine("M0001", "Godzilla")
        jukebox = s.ensure_machine("M0090", "Jukebox")
        # The floor's assignments, as the store records them: juice reads one
        # from the other, and a session checks the outlet held its game throughout.
        s.update_assignment(1, godzilla, datetime(2026, 1, 1, tzinfo=UTC))
        s.update_assignment(2, jukebox, datetime(2026, 1, 1, tzinfo=UTC))
        yield s


def _state() -> FloorState:
    """Godzilla on outlet 1, metered and calibrated; a jukebox on an unmetered 2."""
    state = FloorState()
    state.plugs[1] = (DEV, DEV + "00", "Godzilla - M0001")
    state.plugs[2] = (DEV, DEV + "01", "Jukebox - M0090")
    state.plug_has_emeter[1] = True
    state.plug_has_emeter[2] = False
    state.assignments[1] = ("Godzilla", "M0001", 2021)
    state.assignments[2] = ("Jukebox", "M0090", 1962)
    state.calibrations[1] = Calibration(idle_max_rsd=2.5, play_min_rsd=12.0)
    return state


def _client(state: FloorState, store: Store) -> TestClient:
    return TestClient(TestServer(create_app(state, store, dev_auth=True)))


async def _decode[T](resp, kind: type[T]) -> T:
    return msgspec.json.decode(await resp.read(), type=kind, strict=True)


class TestAccess:
    @pytest.mark.asyncio
    async def test_signed_out_gets_nothing(self, store) -> None:
        async with _client(_state(), store) as client:
            for method, path in [
                ("GET", LIST),
                ("GET", ONE),
                ("PUT", SESSION),
                ("POST", SESSION + "/stop"),
                ("DELETE", SESSION),
            ]:
                resp = await client.request(method, path, json={"label": "attract"})
                assert resp.status == 401, f"{method} {path}"

    def test_the_stream_frame_is_for_signed_in_subscribers(self) -> None:
        event = {"type": "calibration", "asset_id": "M0001"}
        assert project(event, public=True) is None
        assert project(event, public=False) == event


class TestList:
    @pytest.mark.asyncio
    async def test_lists_the_floor_with_nothing_collected(self, store) -> None:
        async with _client(_state(), store) as client:
            await client.get("/login")
            resp = await client.get(LIST)
            assert resp.status == 200
            listing = await _decode(resp, CalibrationList)

        by_id = {m.asset_id: m for m in listing.machines}
        assert set(by_id) == {"M0001", "M0090"}
        godzilla = by_id["M0001"]
        assert (godzilla.name, godzilla.metered, godzilla.calibrated) == ("Godzilla", True, True)
        assert msgspec.structs.asdict(godzilla.seconds) == labels.no_seconds()
        assert godzilla.session is None
        assert (by_id["M0090"].metered, by_id["M0090"].calibrated) == (False, False)

    @pytest.mark.asyncio
    async def test_shows_a_running_session_and_kept_seconds(self, store) -> None:
        state = _state()
        now = datetime.now(UTC)
        labels.start(
            state, store, asset_id="M0001", plug_id=1, name="Godzilla", label="attract",
            actor="dev@localhost", now=now - timedelta(minutes=5),
        )  # fmt: skip
        labels.start(
            state, store, asset_id="M0001", plug_id=1, name="Godzilla", label="playing",
            actor="dev@localhost", now=now - timedelta(minutes=2),
        )  # fmt: skip
        async with _client(state, store) as client:
            await client.get("/login")
            listing = await _decode(await client.get(LIST), CalibrationList)

        (godzilla,) = [m for m in listing.machines if m.asset_id == "M0001"]
        assert godzilla.seconds.attract == 180
        assert godzilla.session is not None
        assert godzilla.session.label == "playing"
        assert godzilla.session.started_by == "dev@localhost"

    @pytest.mark.asyncio
    async def test_a_forgotten_session_is_gone_without_waiting_for_housekeeping(
        self, store
    ) -> None:
        state = _state()
        labels.start(
            state, store, asset_id="M0001", plug_id=1, name="Godzilla", label="playing",
            actor="dev@localhost", now=datetime.now(UTC) - labels.MAX_SESSION - timedelta(minutes=1),
        )  # fmt: skip
        async with _client(state, store) as client:
            await client.get("/login")
            listing = await _decode(await client.get(LIST), CalibrationList)

        (godzilla,) = [m for m in listing.machines if m.asset_id == "M0001"]
        assert godzilla.session is None
        assert godzilla.seconds.playing == 0


class TestOne:
    @pytest.mark.asyncio
    async def test_says_how_the_game_is_calibrated(self, store) -> None:
        async with _client(_state(), store) as client:
            await client.get("/login")
            resp = await client.get(ONE)
            assert resp.status == 200
            one = await _decode(resp, CalibrationDetail)

        assert one.thresholds is not None
        assert (one.thresholds.abandoned_max_rsd, one.thresholds.playing_min_rsd) == (2.5, 12.0)
        assert one.segments == []

    @pytest.mark.asyncio
    async def test_an_uncalibrated_game_has_no_thresholds(self, store) -> None:
        state = _state()
        state.calibrations.clear()
        async with _client(state, store) as client:
            await client.get("/login")
            one = await _decode(await client.get(ONE), CalibrationDetail)

        assert (one.calibrated, one.thresholds) == (False, None)

    @pytest.mark.asyncio
    async def test_a_game_not_on_the_floor_is_404(self, store) -> None:
        async with _client(_state(), store) as client:
            await client.get("/login")
            resp = await client.get("/api/v2/machines/M0404/calibration")
            assert resp.status == 404
            assert (await _decode(resp, ErrorBody)).error.code == "unknown_machine"


class TestSession:
    @pytest.mark.asyncio
    async def test_start_switch_and_stop(self, store) -> None:
        state = _state()
        async with _client(state, store) as client:
            await client.get("/login")
            resp = await client.put(SESSION, json={"label": "attract"})
            assert resp.status == 200
            started = await _decode(resp, CalibrationDetail)
            assert started.session is not None and started.session.label == "attract"
            assert started.session.started_by == "dev@localhost"

            switched = await _decode(
                await client.put(SESSION, json={"label": "abandoned"}), CalibrationDetail
            )
            assert switched.session is not None and switched.session.label == "abandoned"

            resp = await client.post(SESSION + "/stop")
            assert resp.status == 200
            stopped = await _decode(resp, CalibrationDetail)

        assert stopped.session is None
        assert [(s.label, s.discarded) for s in stopped.segments] == [
            ("abandoned", None),
            ("attract", None),
        ]
        assert all(s.ended_at is not None for s in stopped.segments)

    @pytest.mark.asyncio
    async def test_starting_the_running_label_again_keeps_its_start(self, store) -> None:
        async with _client(_state(), store) as client:
            await client.get("/login")
            first = await _decode(
                await client.put(SESSION, json={"label": "playing"}), CalibrationDetail
            )
            again = await _decode(
                await client.put(SESSION, json={"label": "playing"}), CalibrationDetail
            )

        assert first.session is not None and again.session is not None
        assert again.session.started_at == first.session.started_at
        assert len(again.segments) == 1

    @pytest.mark.asyncio
    async def test_cancel_discards(self, store) -> None:
        async with _client(_state(), store) as client:
            await client.get("/login")
            await client.put(SESSION, json={"label": "playing"})
            resp = await client.delete(SESSION)
            assert resp.status == 200
            cancelled = await _decode(resp, CalibrationDetail)

        assert cancelled.session is None
        assert [s.discarded for s in cancelled.segments] == ["cancelled"]
        assert cancelled.seconds.playing == 0

    @pytest.mark.asyncio
    async def test_stop_or_cancel_with_nothing_running_is_409(self, store) -> None:
        async with _client(_state(), store) as client:
            await client.get("/login")
            for resp in (await client.post(SESSION + "/stop"), await client.delete(SESSION)):
                assert resp.status == 409
                assert (await _decode(resp, ErrorBody)).error.code == "no_session"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("body", [{"label": "idle"}, {"label": None}, {}])
    async def test_an_unknown_label_is_400(self, store, body) -> None:
        async with _client(_state(), store) as client:
            await client.get("/login")
            resp = await client.put(SESSION, json=body)
            assert resp.status == 400
            assert (await _decode(resp, ErrorBody)).error.code == "bad_request"

    @pytest.mark.asyncio
    async def test_an_unmetered_game_cannot_be_labelled(self, store) -> None:
        async with _client(_state(), store) as client:
            await client.get("/login")
            resp = await client.put(
                "/api/v2/machines/M0090/calibration/session", json={"label": "attract"}
            )
            assert resp.status == 409
            assert (await _decode(resp, ErrorBody)).error.code == "not_metered"

    @pytest.mark.asyncio
    async def test_every_change_is_published(self, store) -> None:
        state = _state()
        seen: list[dict] = []
        import asyncio

        queue: asyncio.Queue = asyncio.Queue()
        state.event_subscribers.add(queue)
        async with _client(state, store) as client:
            await client.get("/login")
            await client.put(SESSION, json={"label": "attract"})
            await client.put(SESSION, json={"label": "attract"})  # nothing changed
            await client.delete(SESSION)
        while not queue.empty():
            seen.append(queue.get_nowait())

        assert [e for e in seen if e["type"] == "calibration"] == [
            {"type": "calibration", "asset_id": "M0001"},
            {"type": "calibration", "asset_id": "M0001"},
        ]
