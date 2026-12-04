"""PUT / DELETE /api/v2/machines/{asset_id}/lock — lock a game as it is, or unlock it.

A lock pins a game the way it is: the request names the direction the client
saw (`{"mode": "off"}` for a game whose relay is off), and the server refuses
if the relay is not that way now, rather than pinning a game the other way from
what the operator was looking at. There is no command lifecycle: a lock moves
no relay, so it is done when the response comes back.
"""

from __future__ import annotations

from datetime import UTC, datetime

from aiohttp import web

from juice.api.access import Access, access
from juice.api.v2 import errors
from juice.api.v2.machines import view_for
from juice.api.v2.writes import body_of, command_in_flight, resolve
from juice.locks import MAX_MESSAGE_LENGTH, set_lock


@access(Access.CONTROL)
async def handle_lock(request: web.Request) -> web.Response:
    """PUT — {"mode": "on"|"off", "message": "…"?}."""
    from juice.server import _actor

    # The body first: from here to the write there is no await, so the outlet
    # resolved is the one locked, whatever the roster did while it was read.
    body = await body_of(request)
    resolution, failure = resolve(request)
    if failure is not None:
        return failure
    assert resolution is not None and resolution.plug_id is not None

    mode = body.get("mode")
    if mode not in ("on", "off"):
        return errors.error(400, errors.BAD_REQUEST, '\'mode\' must be "on" or "off"')
    message = body.get("message")
    if message is not None and not isinstance(message, str):
        return errors.error(400, errors.BAD_REQUEST, "'message' must be text")
    message = (message or "").strip() or None
    if message is not None and len(message) > MAX_MESSAGE_LENGTH:
        return errors.error(
            400,
            errors.BAD_REQUEST,
            f"'message' must be at most {MAX_MESSAGE_LENGTH} characters",
        )

    state = request.app["floor_state"]
    plug_id = resolution.plug_id
    holder = state.commands.in_flight_for_plug(plug_id)
    if holder is not None:
        # The relay is about to move: a lock now would pin the wrong side of it.
        return command_in_flight(holder)
    # The relay as a client is shown it: null for an unreachable game, whose
    # last reading is not a current one. And unknown for a game never read,
    # which the wire calls off (juice.status.read_axes): pinning that would be
    # locking a game nobody has seen.
    view = view_for(state, plug_id, public=False)
    relay = view["relay"] if view and plug_id in state.plug_readings else None
    if relay != mode:
        return errors.error(
            409,
            errors.RELAY_MISMATCH,
            "juice can't tell whether it is on or off right now"
            if relay is None
            else f"it is {relay} now, not {mode}",
            relay=relay,
        )

    name = state.assignments[plug_id][0]
    set_lock(
        state,
        request.app["store"],
        plug_id=plug_id,
        asset_id=resolution.asset_id,
        name=name,
        mode=mode,
        actor=_actor(request),
        source="individual",
        ts=datetime.now(UTC),
        message=message,
    )
    return web.json_response(view_for(state, plug_id, public=False))


@access(Access.CONTROL)
async def handle_unlock(request: web.Request) -> web.Response:
    """DELETE — whatever the relay: a game on a dead strip must not stay locked."""
    from juice.server import _actor

    resolution, failure = resolve(request)
    if failure is not None:
        return failure
    assert resolution is not None and resolution.plug_id is not None

    state = request.app["floor_state"]
    plug_id = resolution.plug_id
    set_lock(
        state,
        request.app["store"],
        plug_id=plug_id,
        asset_id=resolution.asset_id,
        name=state.assignments[plug_id][0],
        mode=None,
        actor=_actor(request),
        source="individual",
        ts=datetime.now(UTC),
    )
    return web.json_response(view_for(state, plug_id, public=False))
