"""GET /api/v2/stream — live updates for the new interface.

Shares one event bus with v1 but projects a different vocabulary onto it. That
split is the point: v1's pages read `power_change` / `reboot` / `operation_step`
and must keep doing so, while v2 clients read `command`, which expresses the same
actions with a lifecycle attached (juice/commands.py).

What v2 relies on, all landed earlier:

  * dense per-connection `seq`, so a gap is detectable and the client resyncs by
    re-fetching /api/v2/floor instead of polling on a timer;
  * `resync_required` when a subscriber falls behind, rather than silent drops;
  * `epoch` in `hello`, so reconnecting to a restarted process triggers a full
    resync rather than a meaningless seq comparison;
  * a heartbeat, so a connection killed by a proxy stops looking merely idle.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

from aiohttp import web

from juice.api.access import Access, access
from juice.api.v2.infrastructure import infrastructure
from juice.api.v2.views import blank_when_unreachable, redact

if TYPE_CHECKING:
    from juice.floor_state import FloorState

# Event types a v2 client understands. Everything else on the bus is v1's
# vocabulary for the same underlying facts and would be noise here:
# `power_change`/`reboot` are superseded by `command`, and
# `operation_step_retry` by the retry phases a command already reports.
#
# Exactly the frames `wire.StreamFrame` types: a frame with no wire type is
# one the web app has no generated type for. Add the type before the frame.
V2_EVENT_TYPES = frozenset(
    {
        "hello",
        "reading_tick",
        "command",
        "operation",
        "resync_required",
        "infrastructure",
        "lock",
        "floor_map",
        "strip",
        "assignments",
        "relabel",
        "calibration",
    }
)

# Renames applied on the way out. The v1 name stays on the bus untouched.
_RENAMES = {"readings": "reading_tick", "lock_change": "lock", "strip_name_change": "strip"}

# Delivered to anonymous subscribers. A reading tick carries only plug ids and
# status — no strip names, no actors — and a resync notice is equally true for a
# public viewer, and so is a lock, whose message staff write for the floor to
# read (it goes without who set it). Command and operation traffic names
# people, and unreachable strips are operational detail (`/floor` sends
# visitors none), so they stay out. A saved layout is public: visitors see the map.
PUBLIC_V2_EVENTS = frozenset({"hello", "reading_tick", "resync_required", "lock", "floor_map"})


def project(
    event: dict,
    *,
    public: bool,
    state: FloorState | None = None,
    app: web.Application | None = None,
) -> dict | None:
    """Reshape a bus event for a v2 subscriber, or drop it.

    Returning None drops the event *before* it consumes a sequence number, which
    is what keeps `seq` dense for a filtered subscriber — see `_sse_stream`.
    """
    kind = _RENAMES.get(event.get("type", ""), event.get("type", ""))
    if kind not in V2_EVENT_TYPES:
        return None
    if public and kind not in PUBLIC_V2_EVENTS:
        return None

    out: dict[str, Any] = {**event, "type": kind}

    if kind == "hello":
        # The running operation by machine, as the `operation` frame sends it,
        # not v1's by outlet. Who started it names a person: signed in only.
        from juice.api.v2.operations import running_operation

        out["current_operation"] = None if public or state is None else running_operation(state)
        # The relabel running as the subscriber joined, as the `relabel` frame
        # sends it. Signed in only: it names who started it.
        from juice.relabel import running_relabel

        out["current_relabel"] = None if public or state is None else running_relabel(state)
        # The unreachable strips as they stand; an `infrastructure` frame
        # follows each time they change (juice/api/v2/infrastructure.py).
        out["infrastructure"] = (
            [] if public or state is None or app is None else infrastructure(app, state)
        )

    if kind == "reading_tick":
        # v1's keys for the same facts; a v2 client reads status/activity.
        #
        # `asset_id` rides alongside `plug_id` because `plug_id` is an
        # operator-only key in the machine view (views.OPERATOR_ONLY_KEYS): a
        # tick keyed only by it is one an anonymous client has no way to
        # attribute, which left the public floor with a live stream it could
        # not apply. `asset_id` is the public identity everywhere else.
        #
        # Each entry goes through the same `redact` as every other v2 payload,
        # so `plug_id` leaves an anonymous tick too — otherwise the redaction
        # boundary would mean one thing on /machines and another on the stream.
        out["machines"] = [
            redact(
                blank_when_unreachable(
                    {
                        "plug_id": m["plug_id"],
                        "asset_id": m.get("asset_id"),
                        "status": m.get("status"),
                        "activity": m.get("activity"),
                        "activity_unknown_because": m.get("activity_unknown_because"),
                        "status_since": m.get("status_since"),
                        "relay": "on" if m.get("is_on") else "off",
                        "draw_watts": m.get("watt"),
                    }
                ),
                public=public,
            )
            for m in event.get("machines", [])
            # An entry with no asset_id is the stale half of a moved machine's
            # two assignments, or an ambiguous tag — the cases /floor and
            # /machines omit. Keeping it would put two rows for one machine on
            # the wire, and the dead one would win the client's merge.
            if m.get("asset_id")
        ]
    elif kind == "lock":
        # v1's `lock_change`, in `Machine`'s words for the same fields.
        out = {
            "type": "lock",
            "asset_id": event["asset_id"],
            "lock_mode": event.get("mode"),
            "lock_message": event.get("message"),
            "locked_since": event.get("since"),
        }
        if not public:
            out["locked_by"] = event.get("actor") if event.get("mode") else None
    elif kind == "strip":
        # v1's `strip_name_change`, as a hint: the app reads the strip again.
        out = {"type": "strip", "device_id": event["device_id"]}
    elif kind == "command" and public:  # pragma: no cover - filtered above
        out = redact(out, public=True)

    return out


@access(Access.ANON_READ)
async def handle_stream(request: web.Request) -> web.StreamResponse:
    from juice.auth import is_authenticated
    from juice.server import _sse_stream

    response = web.StreamResponse(
        status=200,
        headers={
            "Content-Type": "text/event-stream",
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        },
    )
    await response.prepare(request)
    state = request.app["floor_state"]
    public = not is_authenticated(request)

    async def write(event: dict) -> None:
        # Already projected — _sse_stream applies the projection before assigning
        # seq (which is the point; dropping here would consume a sequence
        # number). Projecting a second time re-reads an event that no longer has
        # v1's keys, and blanks relay and draw_watts for every machine.
        await response.write(f"data: {json.dumps(event)}\n\n".encode())

    async def ping() -> None:
        await response.write(b": ping\n\n")

    try:
        # Projection is passed to _sse_stream rather than applied in write():
        # dropping an event here would still have consumed a sequence number,
        # producing exactly the gaps the dense-seq contract exists to avoid.
        await _sse_stream(
            state,
            write,
            public=public,
            project=lambda event: project(event, public=public, state=state, app=request.app),
            ping=ping,
        )
    except TimeoutError, ConnectionResetError:
        pass
    return response
