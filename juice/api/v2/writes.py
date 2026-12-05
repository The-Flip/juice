"""Power writes for /api/v2: 202 + a command the client can follow.

The contract, from status_vocabulary.md and the command registry:

    202 means "we have started talking to the device", NOT "we accepted the
    request".

That distinction is load-bearing. Anything checkable *without* a WAN round-trip
stays synchronous — an unknown machine, an ambiguous asset tag, a lock, a plug we
cannot control, a command already in flight. If those became a `failed` phase on
the stream, the operator would tap, get an optimistic pending state, and learn
300 ms later on a different channel that nothing was ever going to happen. That
is strictly worse than v1's synchronous 409.

Only the actuation itself is asynchronous, because only it can be slow (a
healthy strip answers through tap in ~100 ms; one in a reconnect window takes
the whole 23.5 s retry budget), and `confirmed` is decided by a corroborating
relay reading rather than by the call returning.
"""

from __future__ import annotations

from typing import Any

from aiohttp import web

from juice.api.access import Access, access
from juice.api.v2 import errors
from juice.api.v2.collector import COLLECTOR_OFFLINE, collector_offline
from juice.commands import Command, timeout_ms_for
from juice.identity import Resolution, resolve_asset


def resolve(request: web.Request) -> tuple[Resolution | None, web.Response | None]:
    """Find the outlet an asset_id is on, or the response explaining why not."""
    state = request.app["floor_state"]
    asset_id = request.match_info["asset_id"]
    resolution = resolve_asset(state, asset_id)

    if not resolution.found:
        return None, errors.error(
            404, errors.UNKNOWN_MACHINE, f"no machine with asset id {asset_id}"
        )
    if resolution.ambiguous:
        # Two live outlets carry the same tag — a Kasa label typo. Acting on
        # either would be a coin flip on someone's machine.
        return None, errors.error(
            409,
            errors.AMBIGUOUS_ASSIGNMENT,
            f"{asset_id} is claimed by more than one online outlet — fix the Kasa label",
            candidates=list(resolution.candidates),
        )
    return resolution, None


def _accepted(command: Command) -> web.Response:
    """The 202 envelope: what to watch, where, and for how long."""
    return web.json_response(
        {
            "command_id": command.id,
            "kind": command.kind,
            "expect": {"relay": "on" if command.expect_relay else "off"},
            "timeout_ms": timeout_ms_for(command.kind),
            "stream": "/api/v2/stream",
            "terminal_phases": ["confirmed", "failed", "timed_out", "refused", "superseded"],
        },
        status=202,
    )


def _precheck(state, plug_id: int, kind: str, asset_id: str | None) -> web.Response | None:
    """Everything refusable without touching the network.

    Returned synchronously so the UI can say why immediately, instead of showing
    a pending spinner for something that was never going to be attempted.
    `asset_id` is the game on the outlet, if any: an outlet with none has no lock.
    """
    if state.plug_objects.get(plug_id) is None:
        return errors.error(
            409, errors.NOT_CONTROLLABLE, "this outlet cannot be controlled right now"
        )

    mode = state.lock_modes.get(asset_id) if asset_id is not None else None
    if mode is not None and (kind == "reboot" or (kind == "turn_on") != (mode == "on")):
        verb = "shutdown-locked" if mode == "on" else "startup-locked"
        return errors.error(
            409, errors.MACHINE_LOCKED, f"{asset_id} is {verb} — unlock it first", lock_mode=mode
        )

    conflict = state.commands.conflicts(plug_id, kind)
    if conflict is not None:
        return command_in_flight(conflict, "machine" if asset_id is not None else "outlet")
    return None


def command_in_flight(holder: Command, what: str = "machine") -> web.Response:
    """409: another command holds the machine.

    Two operators converging on one machine is the normal case, not the edge
    case (user_needs J6). Say who holds it so the UI can offer to watch rather
    than racing a second command at the device.
    """
    return errors.error(
        409,
        errors.COMMAND_IN_FLIGHT,
        f"a {holder.kind} is already in flight for this {what}",
        command={
            "command_id": holder.id,
            "kind": holder.kind,
            "phase": holder.phase,
            "actor": holder.actor,
            "attempt": holder.attempt,
        },
    )


async def body_of(request: web.Request) -> dict[str, Any]:
    try:
        body = await request.json()
    except Exception:
        return {}
    return body if isinstance(body, dict) else {}


async def _power_kind(request: web.Request) -> tuple[str | None, web.Response | None]:
    """`{"on": bool}` as a command kind, or the 400 saying why not."""
    on = (await body_of(request)).get("on", True)
    if not isinstance(on, bool):
        return None, errors.error(400, errors.BAD_REQUEST, "'on' must be a boolean")
    return ("turn_on" if on else "turn_off"), None


@access(Access.CONTROL)
async def handle_power(request: web.Request) -> web.Response:
    """POST /api/v2/machines/{asset_id}/power — {"on": bool}."""
    from juice.server import handle_power as v1_handle_power

    resolution, failure = resolve(request)
    if failure is not None:
        return failure
    assert resolution is not None and resolution.plug_id is not None

    state = request.app["floor_state"]
    kind, bad = await _power_kind(request)
    if bad is not None:
        return bad
    assert kind is not None

    if collector_offline(request.app):
        # Before the per-machine prechecks: with no collector, "locked" or "in
        # flight" would be the wrong answer to the question being asked. Every
        # `TapPlug` is present and would refuse in one round trip; say so
        # before minting a command and an audit row for it.
        return errors.error(409, errors.NOT_CONTROLLABLE, COLLECTOR_OFFLINE)
    refusal = _precheck(state, resolution.plug_id, kind, resolution.asset_id)
    if refusal is not None:
        return refusal

    return await _delegate(
        request, v1_handle_power, resolution.plug_id, kind, body={"on": kind == "turn_on"}
    )


@access(Access.CONTROL)
async def handle_outlet_power(request: web.Request) -> web.Response:
    """POST /api/v2/outlets/{plug_id}/power — {"on": bool}.

    Any outlet, with a game on it or not (a neon sign, a spare). An outlet with
    a game is the same switch as the game's own route: its lock applies, and v1
    puts the game's asset id on the command, so the game's page sees it as if
    pressed there. No reboot: an outlet with no game has nothing to reboot.
    """
    from juice.server import handle_power as v1_handle_power

    state = request.app["floor_state"]
    try:
        plug_id = int(request.match_info["plug_id"])
    except ValueError:
        return errors.error(400, errors.BAD_REQUEST, "plug_id must be an integer")
    if plug_id not in state.plugs:
        return errors.error(404, errors.UNKNOWN_OUTLET, f"no outlet with id {plug_id}")

    kind, bad = await _power_kind(request)
    if bad is not None:
        return bad
    assert kind is not None

    if collector_offline(request.app):
        return errors.error(409, errors.NOT_CONTROLLABLE, COLLECTOR_OFFLINE)
    assignment = state.assignments.get(plug_id)
    refusal = _precheck(state, plug_id, kind, assignment[1] if assignment else None)
    if refusal is not None:
        return refusal

    return await _delegate(request, v1_handle_power, plug_id, kind, body={"on": kind == "turn_on"})


@access(Access.CONTROL)
async def handle_reboot(request: web.Request) -> web.Response:
    """POST /api/v2/machines/{asset_id}/reboot."""
    from juice.server import handle_reboot as v1_handle_reboot

    resolution, failure = resolve(request)
    if failure is not None:
        return failure
    assert resolution is not None and resolution.plug_id is not None

    state = request.app["floor_state"]
    if collector_offline(request.app):
        return errors.error(409, errors.NOT_CONTROLLABLE, COLLECTOR_OFFLINE)
    refusal = _precheck(state, resolution.plug_id, "reboot", resolution.asset_id)
    if refusal is not None:
        return refusal

    return await _delegate(request, v1_handle_reboot, resolution.plug_id, "reboot")


async def _delegate(
    request: web.Request,
    v1_handler,
    plug_id: int,
    kind: str,
    body: dict | None = None,
) -> web.Response:
    """Run the v1 handler, then answer in v2's vocabulary.

    Deliberately reuses v1's actuation rather than copying it: the retry policy,
    audit rows, watch window and v1 event publishing are all one implementation,
    so the two APIs cannot drift on what a power action actually *does*. Only the
    response shape differs — v1 answers 200 with `{"ok": ...}`, v2 answers 202
    with a command to follow.
    """
    state = request.app["floor_state"]
    proxied = _ProxyRequest(request, plug_id, body)
    response = await v1_handler(proxied)

    if response.status >= 400:
        # v1's prose error, re-coded. The prechecks above catch the refusals we
        # can anticipate; this is the device call genuinely failing.
        return errors.error(
            response.status if response.status != 500 else 502,
            errors.NOT_CONTROLLABLE,
            errors.message_from_v1(response, "device call failed"),
        )

    command = state.commands.in_flight_for_plug(plug_id)
    if command is None or command.kind != kind:
        # Already in the requested state, or the command settled synchronously.
        return web.json_response({"ok": True, "already": True}, status=200)
    return _accepted(command)


class _ProxyRequest:
    """Presents a v2 request to a v1 handler keyed on plug_id.

    v1 handlers read `match_info['plug_id']`, `.app`, `.json()` and the user bag;
    v2 addresses machines by asset_id. Rather than duplicate the handlers, this
    adapts the identity and leaves the behaviour alone.
    """

    def __init__(self, request: web.Request, plug_id: int, body: dict | None) -> None:
        self._request = request
        self._body = body or {}
        self.app = request.app
        self.match_info = {"plug_id": str(plug_id)}
        self.query = request.query

    def get(self, key, default=None):
        return self._request.get(key, default)

    def __getitem__(self, key):
        return self._request[key]

    def __contains__(self, key):
        return key in self._request

    async def json(self):
        return self._body
