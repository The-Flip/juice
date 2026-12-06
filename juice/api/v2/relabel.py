"""Putting a game on an outlet, and taking one off: /api/v2/outlets/{plug_id}/game.

The Kasa label is what assigns a game (`collector_tap.apply_devices`), so
these routes write labels through tap rather than keep an assignment of their
own (docs/app-v2/outlet_assignment.md). The app sends an outlet and an asset
id, never text: juice composes every label (`juice.outlet_labels`).

As with a power command, everything refusable without the network is refused
here, synchronously; only the writes are asynchronous (`juice.relabel`), and a
202 means they have started. A preview answers with the writes a change would
make, by the same rules, so the app can show them before anything is sent.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from aiohttp import web

from juice.api.access import Access, access
from juice.api.v2 import errors
from juice.api.v2.collector import COLLECTOR_OFFLINE, collector_offline
from juice.api.v2.writes import body_of, command_in_flight
from juice.floor_state import LabelStep, Relabel, publish
from juice.identity import extract_asset_tag
from juice.outlet_labels import (
    LabelWrite,
    game_label,
    outlet_name,
    writes_to_free,
    writes_to_name,
    writes_to_put,
)
from juice.relabel import relabel_view, run_relabel, where

if TYPE_CHECKING:
    from juice.floor_state import FloorState


class _Plan:
    """What a change would write, or nothing to do (`writes` empty)."""

    def __init__(
        self,
        kind: str,
        asset_id: str | None,
        name: str | None,
        writes: list[LabelWrite],
        shortened: bool,
    ) -> None:
        self.kind = kind
        self.asset_id = asset_id
        self.name = name
        self.writes = writes
        self.shortened = shortened


def _plug_id(request: web.Request) -> tuple[int | None, web.Response | None]:
    state = request.app["floor_state"]
    try:
        plug_id = int(request.match_info["plug_id"])
    except ValueError:
        return None, errors.error(400, errors.BAD_REQUEST, "plug_id must be an integer")
    if plug_id not in state.plugs:
        return None, errors.error(404, errors.UNKNOWN_OUTLET, f"no outlet with id {plug_id}")
    return plug_id, None


_NOT_REPLACING = object()


def _plan_put(
    state: FloorState, plug_id: int, asset_id: Any, replacing: Any = _NOT_REPLACING
) -> tuple[_Plan | None, web.Response | None]:
    """Putting `asset_id` on `plug_id`. With `replacing`, the game the person
    meant to replace there: its label is overwritten, and a third game there
    now is refused rather than overwritten."""
    if not isinstance(asset_id, str) or not asset_id:
        return None, errors.error(400, errors.BAD_REQUEST, "'asset_id' must be a game's asset id")
    if replacing is not _NOT_REPLACING and (not isinstance(replacing, str) or not replacing):
        return None, errors.error(
            400, errors.BAD_REQUEST, "'replacing' must be the asset id of the game on the outlet"
        )
    info = state.flipfix_machines.get(asset_id)
    if info is None:
        return None, errors.error(
            400, errors.UNKNOWN_MACHINE, f"FlipFix has no game with asset id {asset_id}"
        )
    there = state.assignments.get(plug_id)
    if there is not None and there[1] == asset_id:
        return _Plan("put", asset_id, info["name"], [], False), None
    if there is not None and replacing is _NOT_REPLACING:
        return None, errors.error(
            409,
            errors.OUTLET_TAKEN,
            f"{there[0]} is on this outlet — take it off first",
            machine={"asset_id": there[1], "name": there[0]},
        )
    if there is not None and there[1] != replacing:
        return None, errors.error(
            409,
            errors.OUTLET_CHANGED,
            f"{there[0]} is on this outlet now, not {replacing}",
            machine={"asset_id": there[1], "name": there[0]},
        )
    label, shortened = game_label(asset_id, info["name"], info.get("short_name"))
    if extract_asset_tag(label) != asset_id:
        # Only an `M` tag assigns (`identity.ASSET_TAG_RE`): the strip would
        # take this label and juice would put the game on no outlet.
        return None, errors.error(
            400,
            errors.BAD_REQUEST,
            f"{asset_id} can't be put on an outlet: only an asset id like M0003 assigns a game",
        )
    writes = writes_to_put(state.plugs, state.assignments, plug_id, asset_id, label)
    return _Plan("put", asset_id, info["name"], writes, shortened), None


def _plan_free(state: FloorState, plug_id: int) -> _Plan | None:
    there = state.assignments.get(plug_id)
    if there is None:
        return None
    name, asset_id, _year = there
    return _Plan("free", asset_id, name, writes_to_free(state.plugs, plug_id), False)


def _plan_name(
    state: FloorState, plug_id: int, typed: Any
) -> tuple[_Plan | None, web.Response | None]:
    """Naming an outlet with no game; nothing to do when it is named so already."""
    if not isinstance(typed, str):
        return None, errors.error(400, errors.BAD_REQUEST, "'label' must be a string")
    try:
        label = outlet_name(typed)
    except ValueError as exc:
        return None, errors.error(400, errors.BAD_REQUEST, str(exc))
    there = state.assignments.get(plug_id)
    if there is not None:
        return None, errors.error(
            409,
            errors.OUTLET_TAKEN,
            f"{there[0]} is on this outlet — its label is the game's",
            machine={"asset_id": there[1], "name": there[0]},
        )
    # A label naming a game is the game's even when juice holds no
    # assignment for it: none is made before FlipFix answers, nor for a game
    # FlipFix adds, until housekeeping's next pass. No `machine`: none is on it yet.
    tag = extract_asset_tag(state.plugs[plug_id][2])
    if tag is not None and (not state.flipfix_machines or tag in state.flipfix_machines):
        known = state.flipfix_machines.get(tag)
        return None, errors.error(
            409,
            errors.OUTLET_TAKEN,
            f"this outlet's label names {known['name'] if known else tag}, and juice hasn't "
            "put that game on it yet. Try again in a minute",
        )
    if state.plugs[plug_id][2] == label:
        return _Plan("label", None, None, [], False), None
    return _Plan("label", None, None, writes_to_name(state.plugs, plug_id, label), False), None


def _refusal(request: web.Request, plan: _Plan) -> web.Response | None:
    """What stops the writes, found without the network: no tap, a change
    already running, an outlet that cannot be written now, or one a power
    command holds."""
    state = request.app["floor_state"]
    if collector_offline(request.app):
        return errors.error(409, errors.NOT_CONTROLLABLE, COLLECTOR_OFFLINE)
    running = state.current_relabel
    if running is not None and running.running:
        return errors.error(
            409,
            errors.RELABEL_IN_FLIGHT,
            f"{running.started_by} is changing "
            + (f"{running.name}'s outlet" if running.name else "an outlet's label"),
            relabel=relabel_view(state, running),
        )
    for write in plan.writes:
        device_id = state.plugs[write.plug_id][0]
        plug = state.plug_objects.get(write.plug_id)
        if plug is None or not hasattr(plug, "set_alias") or device_id in state.offline_since:
            return errors.error(
                409,
                errors.NOT_CONTROLLABLE,
                "an outlet this change writes cannot be reached right now",
                plug_id=write.plug_id,
            )
        holder = state.commands.in_flight_for_plug(write.plug_id)
        if holder is not None:
            return command_in_flight(holder, "outlet")
    return None


def _start(request: web.Request, plug_id: int, plan: _Plan) -> web.Response:
    from juice.server import _actor

    state = request.app["floor_state"]
    relabel = Relabel(
        id=uuid.uuid4().hex,
        kind=plan.kind,
        asset_id=plan.asset_id,
        name=plan.name,
        plug_id=plug_id,
        started_at=datetime.now(UTC),
        started_by=_actor(request),
        steps=[LabelStep(w.plug_id, w.before, w.after, w.action) for w in plan.writes],
        shortened=plan.shortened,
    )
    state.current_relabel = relabel
    view = relabel_view(state, relabel)
    publish(state, {"type": "relabel", "relabel": view})
    relabel.task = asyncio.create_task(run_relabel(state, request.app["store"], relabel))
    return web.json_response({"relabel": view}, status=202)


_ALREADY = {"ok": True, "already": True}


@access(Access.CONTROL)
async def handle_put_game(request: web.Request) -> web.Response:
    """PUT /api/v2/outlets/{plug_id}/game — {"asset_id": "M0003"[, "replacing":
    "M0028"]}: put the game on this outlet, moving it from wherever it is;
    replacing the game there, when it is the one named."""
    plug_id, bad = _plug_id(request)
    if bad is not None:
        return bad
    assert plug_id is not None
    body = await body_of(request)
    plan, bad = _plan_put(
        request.app["floor_state"],
        plug_id,
        body.get("asset_id"),
        body.get("replacing", _NOT_REPLACING),
    )
    if bad is not None:
        return bad
    assert plan is not None
    if not plan.writes:
        return web.json_response(_ALREADY)
    refusal = _refusal(request, plan)
    if refusal is not None:
        return refusal
    return _start(request, plug_id, plan)


@access(Access.CONTROL)
async def handle_free_outlet(request: web.Request) -> web.Response:
    """DELETE /api/v2/outlets/{plug_id}/game[?asset_id=M0003]: take the game
    off the floor, labelling its outlet `Unused`. With an asset id, only that
    game: the one the person confirmed, not one put there since."""
    plug_id, bad = _plug_id(request)
    if bad is not None:
        return bad
    assert plug_id is not None
    plan = _plan_free(request.app["floor_state"], plug_id)
    expected = request.query.get("asset_id")
    if expected is not None and (plan is None or plan.asset_id != expected):
        if plan is None:
            return errors.error(
                409,
                errors.OUTLET_CHANGED,
                f"{expected} is no longer on this outlet: it has no game now",
            )
        return errors.error(
            409,
            errors.OUTLET_CHANGED,
            f"{plan.name} is on this outlet now, not {expected}",
            machine={"asset_id": plan.asset_id, "name": plan.name},
        )
    if plan is None:
        return web.json_response(_ALREADY)
    refusal = _refusal(request, plan)
    if refusal is not None:
        return refusal
    return _start(request, plug_id, plan)


@access(Access.CONTROL)
async def handle_put_label(request: web.Request) -> web.Response:
    """PUT /api/v2/outlets/{plug_id}/label — {"label": "East Neon"}: name an
    outlet with no game; an empty name marks it `Unused`."""
    plug_id, bad = _plug_id(request)
    if bad is not None:
        return bad
    assert plug_id is not None
    body = await body_of(request)
    plan, bad = _plan_name(request.app["floor_state"], plug_id, body.get("label"))
    if bad is not None:
        return bad
    assert plan is not None
    if not plan.writes:
        return web.json_response(_ALREADY)
    refusal = _refusal(request, plan)
    if refusal is not None:
        return refusal
    return _start(request, plug_id, plan)


@access(Access.CONTROL)
async def handle_label_preview(request: web.Request) -> web.Response:
    """GET /api/v2/outlets/{plug_id}/label/preview?label=East%20Neon: what
    naming the outlet so would write, refused as the naming would be."""
    plug_id, bad = _plug_id(request)
    if bad is not None:
        return bad
    assert plug_id is not None
    plan, bad = _plan_name(request.app["floor_state"], plug_id, request.query.get("label", ""))
    if bad is not None:
        return bad
    assert plan is not None
    return _plan_answer(request, plan)


@access(Access.CONTROL)
async def handle_preview(request: web.Request) -> web.Response:
    """GET /api/v2/outlets/{plug_id}/game/preview[?asset_id=M0003[&replacing=M0028]]: the writes
    putting that game here would make, or with no asset id, taking this
    outlet's game off. Refused as the change itself would be; nothing to do
    is no writes."""
    plug_id, bad = _plug_id(request)
    if bad is not None:
        return bad
    assert plug_id is not None
    state = request.app["floor_state"]
    if "asset_id" in request.query:
        plan, bad = _plan_put(
            state,
            plug_id,
            request.query["asset_id"],
            request.query.get("replacing", _NOT_REPLACING),
        )
        if bad is not None:
            return bad
    else:
        plan = _plan_free(state, plug_id)
    if plan is None:
        return web.json_response({"writes": [], "shortened": False})
    return _plan_answer(request, plan)


def _plan_answer(request: web.Request, plan: _Plan) -> web.Response:
    """A preview's answer: the writes, refused as sending them would be."""
    state = request.app["floor_state"]
    if not plan.writes:
        return web.json_response({"writes": [], "shortened": False})
    refusal = _refusal(request, plan)
    if refusal is not None:
        return refusal
    return web.json_response(
        {
            "writes": [
                {
                    **where(state, w.plug_id),
                    "before": w.before,
                    "after": w.after,
                    "action": w.action,
                }
                for w in plan.writes
            ],
            "shortened": plan.shortened,
        }
    )
