"""What on the floor juice can't reach: unreachable strips, or the collector.

One list, read by `GET /api/v2/floor` and sent on the stream: in `hello`, as
it stands, and in an `infrastructure` frame whenever it changes. The web app
keeps its floor from the stream and never reads `/floor`, so without the
frame it would not learn a strip had gone quiet. Signed-in only: device ids
and strip names are operational detail (`/floor` sends visitors `[]`).
"""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, Any

import msgspec
from aiohttp import web

from juice.api.access import Access, access
from juice.api.v2.collector import collector_state
from juice.api.v2.wire import InfrastructureList
from juice.floor_state import publish

if TYPE_CHECKING:
    from juice.floor_state import FloorState

log = logging.getLogger(__name__)

# How often the watch looks. The collector going silent is time passing, not
# an event anything publishes, so it has to be looked for.
WATCH_INTERVAL_S = 1.0


def infrastructure(app: web.Application, state: FloorState) -> list[dict[str, Any]]:
    """Unreachable devices, one entry each rather than one per machine: a dead
    six-outlet strip is one problem to go and look at, not six."""
    collector, collector_since = collector_state(app)
    if collector is not None:
        # And one level up again: on a tap-driven floor a dropped uplink (or
        # one busy catching up, sending no live frames) silences every device
        # at once. Nine unreachable strips would be nine wrong diagnoses -- the
        # strips are fine; juice has lost its collector, or is waiting on it.
        affected = sorted(
            {
                state.assignments[p][1]
                for p, info in state.plugs.items()
                if info[0] in state.offline_since and p in state.assignments
            }
        )
        return [
            {
                "device_id": None,
                "name": "tap collector",
                "kind": f"collector_{collector}",
                "since": collector_since.isoformat() if collector_since else None,
                "affects": affected,
            }
        ]
    return [
        {
            "device_id": device_id,
            # A strip known only from the database (offline since boot) has no
            # name yet: its device id beats an empty one.
            "name": _strip_name(state, device_id) or device_id,
            "kind": "unreachable_device",
            "since": since.isoformat(),
            "affects": [
                state.assignments[p][1]
                for p, info in sorted(state.plugs.items())
                if info[0] == device_id and p in state.assignments
            ],
        }
        for device_id, since in sorted(state.offline_since.items())
    ]


@access(Access.ANON_READ)
async def handle_infrastructure(request: web.Request) -> web.Response:
    """The list as it stands, for a client that missed a frame and must read it again."""
    from juice.api.v2.machines import _is_public

    entries = [] if _is_public(request) else infrastructure(request.app, request.app["floor_state"])
    body = msgspec.convert({"infrastructure": entries}, InfrastructureList)
    return web.Response(body=msgspec.json.encode(body), content_type="application/json")


def _strip_name(state: FloorState, device_id: str) -> str:
    from juice.server import _strip_display_name

    return _strip_display_name(state, device_id)


class InfrastructureWatch:
    """Publishes the whole list on the bus each time it differs from the last."""

    def __init__(self, app: web.Application, state: FloorState) -> None:
        self._app = app
        self._state = state
        # As it stands now: a subscriber's hello already says so.
        self._last = infrastructure(app, state)

    def check(self) -> None:
        now = infrastructure(self._app, self._state)
        if now == self._last:
            return
        self._last = now
        publish(self._state, {"type": "infrastructure", "infrastructure": now})


async def watch_infrastructure(app: web.Application, interval: float = WATCH_INTERVAL_S) -> None:
    watch = InfrastructureWatch(app, app["floor_state"])
    while True:
        await asyncio.sleep(interval)
        try:
            watch.check()
        except Exception:  # noqa: BLE001 - a failed look must not end the watch
            log.warning("infrastructure watch failed", exc_info=True)
