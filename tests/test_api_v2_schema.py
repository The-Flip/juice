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

from datetime import UTC, datetime

import msgspec
import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from juice.api.v2 import ROUTES
from juice.api.v2.schema import SCHEMA_PATH, generate
from juice.api.v2.wire import RESPONSES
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
