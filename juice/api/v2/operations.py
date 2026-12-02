"""Bulk operations for /api/v2 — all-on and all-off.

Operations stay a **single global slot**, as v1 has them. That is a deliberate
physical constraint rather than a limitation: the museum is one power domain, the
stagger between steps exists to limit inrush current, and interleaving two bulk
cycles would defeat it.

What changes is that a refusal explains itself. v1 returns a bare
`{"error": "operation already in progress", "operation_id": "..."}`, which tells
an operator nothing they can act on. Here the 409 carries the whole operation —
who started it, its scope, how far along it is — so the UI can say "Dana started
All On 40 seconds ago, 12 of 31" and offer to watch or cancel it.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from aiohttp import web

from juice.api.access import Access, access
from juice.api.v2 import errors
from juice.api.v2.collector import COLLECTOR_OFFLINE, collector_offline

if TYPE_CHECKING:
    from juice.floor_state import FloorState, Operation

_KINDS = {"all_on", "all_off"}


def _target(state: FloorState, plug_id: int) -> dict[str, Any]:
    """One thing an operation switches: a machine by asset tag, or an outlet
    with nothing on it, by its label (`asset_id` null)."""
    assignment = state.assignments.get(plug_id)
    if assignment is not None:
        return {"asset_id": assignment[1], "name": assignment[0]}
    plug = state.plugs.get(plug_id)
    return {"asset_id": None, "name": plug[2] if plug else f"Outlet {plug_id}"}


def _skips(state: FloorState, skipped: list[tuple[int, str]]) -> list[dict[str, Any]]:
    return [{**_target(state, plug_id), "reason": reason} for plug_id, reason in skipped]


def operation_view(state: FloorState, op: Operation) -> dict[str, Any]:
    """An operation as /api/v2 sends it (`wire.BulkOperation`): by machine,
    with what it switched, what failed and why, and what it left alone and why."""
    running = op.state == "running"
    current = (
        _target(state, op.targets[op.index])
        if running and op.current_machine is not None and op.index < len(op.targets)
        else None
    )
    return {
        "operation_id": op.id,
        "kind": op.kind,
        "state": op.state,
        "started_at": op.started_at.isoformat(),
        "started_by": op.started_by,
        "targets": [_target(state, p) for p in op.targets],
        "current": current,
        "switched": [_target(state, p) for p in op.completed],
        "failed": [{**_target(state, p), "error": error} for p, error in op.failed],
        "skipped": _skips(state, op.skipped),
    }


def running_operation(state: FloorState) -> dict[str, Any] | None:
    """The running operation's view, or None. A finished one stays in
    `current_operation` until the slot is freed, and is not running."""
    op = state.current_operation
    return operation_view(state, op) if op is not None and op.state == "running" else None


@access(Access.CONTROL)
async def handle_preview(request: web.Request) -> web.Response:
    """GET /api/v2/operations/preview?kind=all_on|all_off — what a museum-wide
    operation would do if started now, by the rules a start applies."""
    from juice.server import plan_operation

    kind = request.query.get("kind")
    if kind not in _KINDS:
        return errors.error(
            400, errors.BAD_REQUEST, "'kind' must be 'all_on' or 'all_off'", allowed=sorted(_KINDS)
        )
    state = request.app["floor_state"]
    targets, _instant, skipped = plan_operation(state, kind)
    return web.json_response(
        {
            "kind": kind,
            "targets": [_target(state, p) for p in targets],
            "skipped": _skips(state, skipped),
        }
    )


@access(Access.AUTHED)
async def handle_current(request: web.Request) -> web.Response:
    """GET /api/v2/operations/current.

    Always an object, never a bare `null` — v1 returns top-level `null` when
    idle, which is the only endpoint in the API that does and forces clients to
    special-case it.
    """
    return web.json_response({"operation": running_operation(request.app["floor_state"])})


@access(Access.CONTROL)
async def handle_start(request: web.Request) -> web.Response:
    """POST /api/v2/operations — {"kind": "all_on"|"all_off", "scope": {...}}."""
    from juice.server import _start_operation

    try:
        body = await request.json()
    except Exception:
        body = {}
    if not isinstance(body, dict):
        body = {}

    kind = body.get("kind")
    if kind not in _KINDS:
        return errors.error(
            400, errors.BAD_REQUEST, "'kind' must be 'all_on' or 'all_off'", allowed=sorted(_KINDS)
        )

    # Absent is the only thing that means global. `scope or {}` would collapse
    # every falsy value — [], false, "", 0 — into {}, sail past the type check,
    # and yield device_id None: a malformed scope silently becoming "turn off the
    # entire museum". For an operation this destructive, be explicit.
    scope = body.get("scope", {})
    if not isinstance(scope, dict):
        return errors.error(
            400,
            errors.BAD_REQUEST,
            "'scope' must be an object; omit it for a museum-wide operation",
        )
    device_id = scope.get("device_id")
    if device_id is not None and not isinstance(device_id, str):
        return errors.error(400, errors.BAD_REQUEST, "'scope.device_id' must be a string")

    state = request.app["floor_state"]
    # On a tap-driven floor with no tap connected, every target would fail one
    # by one with an audit row each. Refuse the whole thing and name the cause.
    if collector_offline(request.app):
        return errors.error(409, errors.NOT_CONTROLLABLE, COLLECTOR_OFFLINE)
    current = state.current_operation
    if current is not None and current.state == "running":
        # The whole operation, not just its id: an operator who is told "busy"
        # and nothing else has no way to decide whether to wait or intervene.
        return errors.error(
            409,
            errors.OPERATION_IN_PROGRESS,
            f"{current.started_by} started {current.kind} — {current.index} of {len(current.targets)}",
            operation=operation_view(state, current),
        )

    response = await _start_operation(request, kind, device_id)
    if response.status >= 400:
        return _recode(response)

    operation = state.current_operation
    return web.json_response(
        {"operation": operation_view(state, operation) if operation else None},
        status=202,
    )


@access(Access.CONTROL)
async def handle_cancel(request: web.Request) -> web.Response:
    """POST /api/v2/operations/{operation_id}/cancel."""
    state = request.app["floor_state"]
    operation_id = request.match_info["operation_id"]
    current = state.current_operation

    # A finished operation stays in current_operation, so matching on id alone
    # would report a successful cancel of something already over.
    if current is None or current.id != operation_id or current.state != "running":
        return errors.error(
            404, errors.UNKNOWN_OPERATION, f"no running operation with id {operation_id}"
        )

    current.cancel_requested = True
    return web.json_response({"operation": operation_view(state, current)})


def _recode(response: web.Response) -> web.Response:
    """Translate v1's prose error into v2's coded envelope."""
    message = errors.message_from_v1(response, "operation failed")
    code = errors.UNKNOWN_MACHINE if response.status == 404 else errors.BAD_REQUEST
    return errors.error(response.status, code, message)
