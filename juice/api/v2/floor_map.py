"""/api/v2/floor-map — the room, and where every game stands in it.

The hub's floor map (docs/app-v2/floor_map.md). It covers every game placed in
the room, including FlipFix games juice has no outlet for, so it names them
from FlipFix's roster, which juice already refreshes every minute.

It changes only when the layout is edited, so the app reads it once, and again
when the stream's `floor_map` frame says it was saved; the status on each tile
comes from the floor store, joined by asset id.

`PUT` replaces the whole layout, as the editor's draft is saved: the room's
size stays as it is. It carries the `version` the draft was based on, and a
save based on a layout that is no longer the one saved is refused rather than
undoing someone else's change. The version names what the layout holds, so a
layout put back as it was is the same one again, which is safe to save over.
"""

from __future__ import annotations

import logging

import msgspec
from aiohttp import web

from juice.api.access import Access, access
from juice.api.v2 import errors
from juice.api.v2.wire import FloorMap, FloorMapEdit, Place, UnplacedGame
from juice.floor_layout import FloorLayout, FloorPlace, in_reading_order

log = logging.getLogger(__name__)


def floor_map(request: web.Request) -> FloorMap:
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
    placed = {p.asset_id for p in layout.places}
    unplaced = [
        UnplacedGame(asset_id=asset_id, name=info["name"], short_name=info.get("short_name"))
        for asset_id, info in sorted(flipfix.items())
        if asset_id not in placed
    ]
    return FloorMap(
        columns=layout.columns,
        rows=layout.rows,
        places=places,
        version=layout.version(),
        unplaced=unplaced,
    )


def _json(body: FloorMap) -> web.Response:
    return web.Response(body=msgspec.json.encode(body), content_type="application/json")


@access(Access.ANON_READ)
async def handle_floor_map(request: web.Request) -> web.Response:
    # Where a game stands is not sensitive: a logged-out visitor sees the same map.
    return _json(floor_map(request))


@access(Access.CONTROL)
async def handle_save_floor_map(request: web.Request) -> web.Response:
    """PUT — {"version": "…", "places": [{"asset_id", "column", "row"}, …]}."""
    from juice.floor_state import publish
    from juice.server import _actor

    # The body first: from here to the write there is no await, so the layout
    # checked against is the one replaced.
    try:
        edit = msgspec.json.decode(await request.read(), type=FloorMapEdit, strict=True)
    except msgspec.DecodeError as e:
        return errors.error(
            400,
            errors.BAD_REQUEST,
            f"expected {{'version': text, 'places': [{{'asset_id', 'column', 'row'}}]}}: {e}",
        )

    state = request.app["floor_state"]
    store = request.app["store"]
    current = store.floor_layout()
    if edit.version != current.version():
        return errors.error(
            409,
            errors.LAYOUT_CHANGED,
            "someone saved the floor map since this was read",
            version=current.version(),
        )

    layout = FloorLayout(
        columns=current.columns,
        rows=current.rows,
        places=in_reading_order([FloorPlace(p.asset_id, p.column, p.row) for p in edit.places]),
    )
    try:
        layout.check()
    except ValueError as e:
        return errors.error(400, errors.BAD_REQUEST, str(e))

    # A game newly placed must be one FlipFix knows: an asset id is typed by
    # hand nowhere else, and a typo would sit on the map as a nameless tile.
    # One already on the map stays, known or not, or no save could be made
    # until someone took it off.
    already = {p.asset_id for p in current.places}
    unknown = sorted(
        p.asset_id
        for p in layout.places
        if p.asset_id not in already and p.asset_id not in state.flipfix_machines
    )
    if unknown:
        return errors.error(
            400,
            errors.UNKNOWN_MACHINE,
            "juice hasn't reached FlipFix yet, so it can't check a game being placed"
            if not state.flipfix_machines
            else f"FlipFix has no game {', '.join(unknown)}",
            asset_ids=unknown,
        )

    store.set_floor_layout(layout)
    version = layout.version()
    before = {p.asset_id: (p.column, p.row) for p in current.places}
    after = {p.asset_id: (p.column, p.row) for p in layout.places}
    changed = sum(1 for a in before.keys() | after.keys() if before.get(a) != after.get(a))
    log.info("floor map: %s saved %d change(s), version %s", _actor(request), changed, version)
    publish(state, {"type": "floor_map", "version": version})
    return _json(floor_map(request))
