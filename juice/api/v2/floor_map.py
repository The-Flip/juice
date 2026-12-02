"""GET /api/v2/floor-map — the room, and where every game stands in it.

The hub's floor map (docs/app-v2/floor_map.md). It covers every game placed in
the room, including FlipFix games juice has no outlet for, so it names them
from FlipFix's roster, which juice already refreshes every minute.

It changes only when the layout is edited, so the app reads it once; the
status on each tile comes from the floor store, joined by asset id.
"""

from __future__ import annotations

import msgspec
from aiohttp import web

from juice.api.access import Access, access
from juice.api.v2.wire import FloorMap, Place


@access(Access.ANON_READ)
async def handle_floor_map(request: web.Request) -> web.Response:
    # Where a game stands is not sensitive: a logged-out visitor sees the same map.
    state = request.app["floor_state"]
    layout = request.app["store"].floor_layout()
    flipfix = state.flipfix_machines
    # Before FlipFix first answers, a game on an outlet still has juice's name.
    juice_names = {asset_id: name for name, asset_id, _year in state.assignments.values()}

    places = []
    for place in layout.places:
        info = flipfix.get(place.asset_id)
        places.append(
            Place(
                asset_id=place.asset_id,
                column=place.column,
                row=place.row,
                name=info["name"] if info else juice_names.get(place.asset_id),
                short_name=info.get("short_name") if info else None,
            )
        )
    body = FloorMap(columns=layout.columns, rows=layout.rows, places=places)
    return web.Response(body=msgspec.json.encode(body), content_type="application/json")
