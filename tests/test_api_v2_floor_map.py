"""GET /api/v2/floor-map: the room, and where every game stands in it.

Every game, including the FlipFix games juice has no outlet for, named the way
FlipFix names them. Where a game stands is not sensitive, so a logged-out
visitor gets the same answer (docs/app-v2/floor_map.md).
"""

from __future__ import annotations

import asyncio

import msgspec
import pytest
from aiohttp.test_utils import TestClient, TestServer

from juice.api.v2.wire import ErrorBody, FloorMap, FloorMapFrame, StreamFrame
from juice.floor_layout import FloorLayout, FloorPlace
from juice.floor_state import FloorState
from juice.server import create_app
from juice.store import Store

LAYOUT = FloorLayout(
    columns=3,
    rows=4,
    places=(
        FloorPlace("M0018", column=1, row=4),  # Godzilla: juice outlet, FlipFix short name
        FloorPlace("M0013", column=1, row=1),  # Blackout: juice outlet, no short name
        FloorPlace("M0025", column=3, row=1),  # The Sports Zone: FlipFix only
        FloorPlace("M0099", column=2, row=2),  # neither knows it
    ),
)


@pytest.fixture
def store():
    with Store(":memory:") as s:
        s.set_floor_layout(LAYOUT)
        yield s


def _state(*, flipfix: bool = True) -> FloorState:
    state = FloorState()
    state.plugs[1] = ("DEV", "DEV00", "Blackout - M0013")
    state.assignments[1] = ("Blackout", "M0013", 1980)
    state.plugs[2] = ("DEV", "DEV01", "Godzilla - M0018")
    state.assignments[2] = ("Godzilla (Premium)", "M0018", 2021)
    if flipfix:
        state.flipfix_machines = {
            "M0013": {"name": "Blackout", "year": 1980, "short_name": None},
            "M0018": {"name": "Godzilla (Premium)", "year": 2021, "short_name": "Godzilla"},
            "M0025": {"name": "The Sports Zone", "year": None, "short_name": None},
            "M0040": {"name": "Push-On", "year": 1972, "short_name": None},  # not placed
        }
    return state


async def _get(store: Store, state: FloorState, *, logged_in: bool = False) -> dict:
    async with TestClient(TestServer(create_app(state, store, dev_auth=True))) as client:
        if logged_in:
            await client.get("/login")
        resp = await client.get("/api/v2/floor-map")
        assert resp.status == 200, await resp.text()
        body = await resp.read()
    msgspec.json.decode(body, type=FloorMap, strict=True)
    return msgspec.json.decode(body)


@pytest.mark.asyncio
async def test_the_room_and_every_place_in_reading_order(store: Store) -> None:
    body = await _get(store, _state())
    assert (body["columns"], body["rows"]) == (3, 4)
    assert body["places"] == [
        {"asset_id": "M0013", "column": 1, "row": 1, "name": "Blackout", "short_name": None},
        {
            "asset_id": "M0025",
            "column": 3,
            "row": 1,
            "name": "The Sports Zone",
            "short_name": None,
        },
        {"asset_id": "M0099", "column": 2, "row": 2, "name": None, "short_name": None},
        {
            "asset_id": "M0018",
            "column": 1,
            "row": 4,
            "name": "Godzilla (Premium)",
            "short_name": "Godzilla",
        },
    ]


@pytest.mark.asyncio
async def test_logged_out_sees_the_same_map(store: Store) -> None:
    assert await _get(store, _state()) == await _get(store, _state(), logged_in=True)


@pytest.mark.asyncio
async def test_before_flipfix_answers_juice_names_its_own_games(store: Store) -> None:
    """At startup, before the first roster fetch: juice's own name for a game
    on an outlet, and nothing for the rest rather than a guess."""
    names = {
        p["asset_id"]: (p["name"], p["short_name"])
        for p in (await _get(store, _state(flipfix=False)))["places"]
    }
    assert names == {
        "M0013": ("Blackout", None),
        "M0018": ("Godzilla (Premium)", None),
        "M0025": (None, None),
        "M0099": (None, None),
    }


@pytest.mark.asyncio
async def test_says_nothing_about_who_controls_what(store: Store) -> None:
    """Whether juice controls a game changes whenever an outlet is relabelled;
    the stream carries that live. A once-fetched map would go stale."""
    body = await _get(store, _state())
    assert all(
        set(p) == {"asset_id", "column", "row", "name", "short_name"} for p in body["places"]
    )


# --- What the editor needs from the read ------------------------------------


@pytest.mark.asyncio
async def test_lists_the_flipfix_games_not_on_the_map(store: Store) -> None:
    """The editor offers every FlipFix game; the map only has the placed ones."""
    body = await _get(store, _state())
    assert body["unplaced"] == [{"asset_id": "M0040", "name": "Push-On", "short_name": None}]


@pytest.mark.asyncio
async def test_carries_a_version_that_changes_with_the_layout(store: Store) -> None:
    before = (await _get(store, _state()))["version"]
    assert before == (await _get(store, _state()))["version"]
    store.set_floor_layout(
        FloorLayout(columns=3, rows=4, places=(FloorPlace("M0013", column=2, row=1),))
    )
    assert (await _get(store, _state()))["version"] != before


# --- PUT /api/v2/floor-map --------------------------------------------------


def _client(state: FloorState, store: Store) -> TestClient:
    return TestClient(TestServer(create_app(state, store, dev_auth=True)))


def _places(body: dict) -> dict[str, tuple[int, int]]:
    return {p["asset_id"]: (p["column"], p["row"]) for p in body["places"]}


def _moved(version: str) -> dict:
    """Blackout over a column, Godzilla off the map, Push-On placed; the rest kept."""
    return {
        "version": version,
        "places": [
            {"asset_id": "M0013", "column": 2, "row": 1},
            {"asset_id": "M0025", "column": 3, "row": 1},
            {"asset_id": "M0099", "column": 2, "row": 2},
            {"asset_id": "M0040", "column": 1, "row": 4},
        ],
    }


async def _error(resp) -> ErrorBody:
    return msgspec.json.decode(await resp.read(), type=ErrorBody, strict=True)


@pytest.mark.asyncio
async def test_an_operator_replaces_the_layout(store: Store) -> None:
    state = _state()
    async with _client(state, store) as client:
        await client.get("/login")
        read = await (await client.get("/api/v2/floor-map")).json()
        resp = await client.put("/api/v2/floor-map", json=_moved(read["version"]))
        assert resp.status == 200, await resp.text()
        saved = msgspec.json.decode(await resp.read(), type=FloorMap, strict=True)
    # The answer is the map as it now stands, as a read would give it.
    assert saved == msgspec.json.decode(
        msgspec.json.encode(await _get(store, state)), type=FloorMap
    )
    assert _places(await _get(store, state)) == {
        "M0013": (2, 1),
        "M0025": (3, 1),
        "M0099": (2, 2),
        "M0040": (1, 4),
    }
    assert saved.version != read["version"]
    assert [g.asset_id for g in saved.unplaced] == ["M0018"]
    # The room's size is not the editor's to change.
    assert (saved.columns, saved.rows) == (3, 4)


@pytest.mark.asyncio
async def test_a_save_based_on_an_old_read_is_refused(store: Store) -> None:
    """Two people editing: the second save would silently undo the first."""
    state = _state()
    async with _client(state, store) as client:
        await client.get("/login")
        read = await (await client.get("/api/v2/floor-map")).json()
        first = await client.put("/api/v2/floor-map", json=_moved(read["version"]))
        assert first.status == 200
        current = (await first.json())["version"]
        second = await client.put(
            "/api/v2/floor-map",
            json={
                "version": read["version"],
                "places": [{"asset_id": "M0013", "column": 1, "row": 1}],
            },
        )
        assert second.status == 409
        err = await _error(second)
    assert err.error.code == "layout_changed"
    assert err.error.detail.version == current
    assert _places(await _get(store, state))["M0013"] == (2, 1)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("places", "says"),
    [
        (
            [
                {"asset_id": "M0013", "column": 1, "row": 1},
                {"asset_id": "M0025", "column": 1, "row": 1},
            ],
            "taken by M0013",
        ),
        ([{"asset_id": "M0013", "column": 4, "row": 1}], "outside the 3 × 4 room"),
        (
            [
                {"asset_id": "M0013", "column": 1, "row": 1},
                {"asset_id": "M0013", "column": 2, "row": 1},
            ],
            "placed twice",
        ),
    ],
    ids=["one spot twice", "outside the room", "one game twice"],
)
async def test_a_layout_that_cannot_stand_is_refused(
    store: Store, places: list[dict], says: str
) -> None:
    state = _state()
    before = await _get(store, state)
    async with _client(state, store) as client:
        await client.get("/login")
        resp = await client.put(
            "/api/v2/floor-map", json={"version": before["version"], "places": places}
        )
        assert resp.status == 400
        err = await _error(resp)
    assert err.error.code == "bad_request"
    assert says in err.error.message
    assert await _get(store, state) == before


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body",
    [
        {},
        {"version": "x"},
        {"places": []},
        {"version": 3, "places": []},
        {"version": "x", "places": [{"asset_id": "M0013", "column": "A", "row": 1}]},
        {"version": "x", "places": [{"asset_id": "M0013", "column": 1}]},
        {"version": "x", "places": {"M0013": [1, 1]}},
    ],
    ids=[
        "empty",
        "no places",
        "no version",
        "version a number",
        "column a letter",
        "no row",
        "places not a list",
    ],
)
async def test_a_malformed_body_is_refused(store: Store, body: dict) -> None:
    state = _state()
    before = await _get(store, state)
    async with _client(state, store) as client:
        await client.get("/login")
        resp = await client.put("/api/v2/floor-map", json=body)
        assert resp.status == 400
        assert (await _error(resp)).error.code == "bad_request"
    assert await _get(store, state) == before


@pytest.mark.asyncio
async def test_placing_a_game_flipfix_does_not_know_is_refused(store: Store) -> None:
    state = _state()
    before = await _get(store, state)
    body = _moved(before["version"])
    body["places"].append({"asset_id": "M0123", "column": 3, "row": 3})
    async with _client(state, store) as client:
        await client.get("/login")
        resp = await client.put("/api/v2/floor-map", json=body)
        assert resp.status == 400
        err = await _error(resp)
    assert err.error.code == "unknown_machine"
    assert err.error.detail.asset_ids == ["M0123"]
    assert await _get(store, state) == before


@pytest.mark.asyncio
async def test_a_game_already_placed_stays_though_flipfix_no_longer_knows_it(
    store: Store,
) -> None:
    """M0099 is on the map and not in FlipFix: refusing it would refuse every
    save until someone took it off, and that is the editor's job to offer."""
    state = _state()
    before = await _get(store, state)
    async with _client(state, store) as client:
        await client.get("/login")
        resp = await client.put("/api/v2/floor-map", json=_moved(before["version"]))
        assert resp.status == 200, await resp.text()


@pytest.mark.asyncio
async def test_before_flipfix_answers_a_new_game_cannot_be_placed(store: Store) -> None:
    """Juice can't tell a real asset id from a typo until it has the roster."""
    state = _state(flipfix=False)
    before = await _get(store, state)
    async with _client(state, store) as client:
        await client.get("/login")
        resp = await client.put("/api/v2/floor-map", json=_moved(before["version"]))
        assert resp.status == 400
        err = await _error(resp)
    assert err.error.code == "unknown_machine"
    assert "FlipFix" in err.error.message
    assert await _get(store, state) == before


@pytest.mark.asyncio
async def test_a_visitor_is_told_to_sign_in(store: Store) -> None:
    state = _state()
    before = await _get(store, state)
    async with _client(state, store) as client:
        resp = await client.put("/api/v2/floor-map", json=_moved(before["version"]))
        assert resp.status == 401
    assert await _get(store, state) == before


@pytest.mark.asyncio
async def test_signed_in_without_control_power_is_forbidden(store: Store, monkeypatch) -> None:
    from aiohttp import web
    from aiohttp_session import get_session

    async def login_without_control(request):
        session = await get_session(request)
        session["user"] = {"sub": "v", "name": "Viewer", "email": "v@localhost"}
        session["capabilities"] = []
        raise web.HTTPFound("/")

    monkeypatch.setattr("juice.auth.handle_dev_login", login_without_control)
    state = _state()
    before = await _get(store, state)
    async with _client(state, store) as client:
        await client.get("/login")
        resp = await client.put("/api/v2/floor-map", json=_moved(before["version"]))
        assert resp.status == 403
    assert await _get(store, state) == before


# --- The stream --------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("logged_in", [False, True], ids=["visitor", "operator"])
async def test_everyone_watching_hears_the_layout_changed(store: Store, logged_in: bool) -> None:
    """The app reads the map once; the frame is what tells an open hub to read it again."""
    state = _state()
    async with _client(state, store) as operator, _client(state, store) as watcher:
        await operator.get("/login")
        if logged_in:
            await watcher.get("/login")
        stream = await watcher.get("/api/v2/stream")

        async def frame() -> bytes:
            raw = await asyncio.wait_for(stream.content.readuntil(b"\n\n"), timeout=5)
            return raw.decode().removeprefix("data: ").strip().encode()

        await frame()  # hello
        read = await (await operator.get("/api/v2/floor-map")).json()
        saved = await (await operator.put("/api/v2/floor-map", json=_moved(read["version"]))).json()
        changed = await frame()
        stream.close()
    decoded = msgspec.json.decode(changed, type=StreamFrame, strict=True)
    assert isinstance(decoded, FloorMapFrame)
    assert decoded.version == saved["version"]
