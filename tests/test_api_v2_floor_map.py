"""GET /api/v2/floor-map: the room, and where every game stands in it.

Every game, including the FlipFix games juice has no outlet for, named the way
FlipFix names them. Where a game stands is not sensitive, so a logged-out
visitor gets the same answer (docs/app-v2/floor_map.md).
"""

from __future__ import annotations

import msgspec
import pytest
from aiohttp.test_utils import TestClient, TestServer

from juice.api.v2.wire import FloorMap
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
