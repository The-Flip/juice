"""`/api/v2/fuse-limits`: what the fuse watch takes as normal for each machine.

Read and revised by a person at a command line (`juice fuse-limits`), so it is
`Access.SERVICE` like the collectors' routes: the bearer token, no session. A
PUT names some machines and replaces those machines' limits, all or none; the
rest keep theirs. What it replaced stays in the table.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime

from aiohttp import web

from juice import fuse_watch
from juice.api.access import Access, access
from juice.api.v2.errors import BAD_REQUEST, error
from juice.fuse import FuseLimits

log = logging.getLogger(__name__)

_MAX_WATTS = 5000.0
_MAX_MARGIN = 5.0
_MAX_NOTE = 500
_FIELDS = {"asset_id", "play_w", "margin", "idle_w", "steady_w"}


def _payload(request: web.Request) -> dict:
    state = request.app["floor_state"]
    return {
        "watching": state.fuse_watch_on,
        "limits": [
            {
                "asset_id": asset_id,
                "play_w": row.limits.play_w,
                "margin": row.limits.margin,
                "limit_w": round(row.limits.limit_w, 1),
                "idle_w": row.limits.idle_w,
                "steady_w": row.limits.steady_w,
                "set_at": row.set_at.isoformat() + "Z",
                "note": row.note,
            }
            for asset_id, row in request.app["store"].get_fuse_limits().items()
        ],
        "uncovered": [
            {"asset_id": asset_id, "name": name} for asset_id, name in fuse_watch.uncovered(state)
        ],
    }


@access(Access.SERVICE)
async def handle_get(request: web.Request) -> web.Response:
    return web.json_response(_payload(request))


@access(Access.SERVICE)
async def handle_put(request: web.Request) -> web.Response:
    try:
        body = await request.json()
    except Exception:  # noqa: BLE001 - whatever is wrong with it, it is not JSON
        return error(400, BAD_REQUEST, "body must be JSON")
    try:
        limits, note = _parse(body)
    except ValueError as exc:
        return error(400, BAD_REQUEST, str(exc))
    store = request.app["store"]
    try:
        store.add_fuse_limits(limits, set_at=datetime.now(UTC), note=note)
    except KeyError as exc:
        return error(400, BAD_REQUEST, f"no machine {exc.args[0]}")
    fuse_watch.load_limits(request.app["floor_state"], store)
    log.info("Fuse limits set for %d machines: %s", len(limits), ", ".join(sorted(limits)))
    return web.json_response(_payload(request))


def _parse(body: object) -> tuple[dict[str, FuseLimits], str | None]:
    if not isinstance(body, dict) or not isinstance(body.get("limits"), list) or not body["limits"]:
        raise ValueError("body must be an object with a non-empty limits array")
    note = body.get("note")
    if note is not None and (not isinstance(note, str) or len(note) > _MAX_NOTE):
        raise ValueError(f"note must be a string of at most {_MAX_NOTE} characters")
    limits: dict[str, FuseLimits] = {}
    for i, item in enumerate(body["limits"]):
        if not isinstance(item, dict) or set(item) != _FIELDS:
            raise ValueError(f"limits[{i}] must have exactly {', '.join(sorted(_FIELDS))}")
        asset_id = item["asset_id"]
        if not isinstance(asset_id, str) or not asset_id:
            raise ValueError(f"limits[{i}] needs an asset_id")
        if asset_id in limits:
            raise ValueError(f"{asset_id} is given twice")
        play_w = _number(item, "play_w", asset_id, 0.0, _MAX_WATTS)
        margin = _number(item, "margin", asset_id, 1.0, _MAX_MARGIN)
        idle_w = _number(item, "idle_w", asset_id, 0.0, _MAX_WATTS)
        steady_w = None
        if item["steady_w"] is not None:
            steady_w = _number(item, "steady_w", asset_id, idle_w, _MAX_WATTS)
        limits[asset_id] = FuseLimits(play_w, margin, idle_w, steady_w)
    return limits, note


def _number(item: dict, key: str, asset_id: str, low: float, high: float) -> float:
    value = item[key]
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ValueError(f"{asset_id}: {key} must be a number")
    # NaN and infinity fail this too, and an integer of any size compares.
    if not low <= value <= high:
        raise ValueError(f"{asset_id}: {key} must be between {low:g} and {high:g}")
    return float(value)
