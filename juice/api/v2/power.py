"""GET /api/v2/machines/{asset_id}/power and /api/v2/strips/{device_id}/power.

What the power graphs draw (`docs/app-v2/power_graphs.md`): the watts over a
stretch of time, in buckets of `step` seconds, from `juice.power_history` on
the chart worker's thread.
"""

from __future__ import annotations

from datetime import UTC, datetime

from aiohttp import web

from juice import power_history
from juice.api.access import Access, access
from juice.api.v2 import errors
from juice.api.v2.collections import _is_strip, _typed, _unknown_strip
from juice.api.v2.wire import MachinePower, StripPower
from juice.chart import ChartBusyError, ChartWorker
from juice.readings import outlet_number


def _instant(request: web.Request, key: str) -> datetime:
    """A query's ISO 8601 time, with its offset, as naive UTC."""
    text = request.query.get(key)
    if text is None:
        raise ValueError(f"'{key}' is required")
    try:
        value = datetime.fromisoformat(text)
    except ValueError:
        raise ValueError(f"'{key}' must be an ISO 8601 time") from None
    if value.tzinfo is None:
        raise ValueError(f"'{key}' must say its offset from UTC, as 2026-12-20T18:00:00Z does")
    try:
        return value.astimezone(UTC).replace(tzinfo=None)
    except OverflowError:  # the year 1, or 9999, by its offset
        raise ValueError(f"'{key}' is out of range") from None


def _window(request: web.Request) -> tuple[datetime, datetime, int]:
    start, end = _instant(request, "start"), _instant(request, "end")
    try:
        step = int(request.query.get("step", ""))
    except ValueError:
        step = 0
    if step not in power_history.STEPS:
        raise ValueError(f"'step' must be one of {', '.join(map(str, power_history.STEPS))}")
    if end <= start:
        raise ValueError("'end' must be after 'start'")
    if power_history.count(start, end, step) > power_history.MAX_POINTS:
        raise ValueError(f"at most {power_history.MAX_POINTS} steps: widen 'step'")
    return start, end, step


def _iso(ts: datetime) -> str:
    return ts.replace(tzinfo=UTC).isoformat()


def _frame(b: power_history.Buckets) -> dict:
    return {
        "start": _iso(b.start),
        "step": b.step,
        "now": _iso(b.now),
        "detailed_from": _iso(b.minutes[0]) if b.minutes else None,
    }


async def _run(request: web.Request, fn, *args):
    worker: ChartWorker = request.app["chart_worker"]
    now = datetime.now(UTC).replace(tzinfo=None)
    return await worker.call(fn, *args, now)


def _busy() -> web.Response:
    return errors.error(503, errors.BUSY, "too many graphs are being drawn: try again shortly")


@access(Access.ANON_READ)
async def handle_machine_power(request: web.Request) -> web.Response:
    """A game's power, across every outlet it has been on. Nothing in it names
    an outlet or a person, so visitors get it whole."""
    asset_id = request.match_info["asset_id"]
    try:
        start, end, step = _window(request)
    except ValueError as e:
        return errors.error(400, errors.BAD_REQUEST, str(e))
    if request.app["store"].get_machine_id(asset_id) is None:
        return errors.error(404, errors.UNKNOWN_MACHINE, f"no machine with asset id {asset_id}")
    try:
        b, series = await _run(request, power_history.machine_history, asset_id, start, end, step)
    except ChartBusyError:
        return _busy()
    body = {
        "asset_id": asset_id,
        **_frame(b),
        "avg_watts": series.avg,
        "peak_watts": series.peak,
        "status": series.status,
    }
    return _typed(body, MachinePower)


@access(Access.AUTHED)
async def handle_strip_power(request: web.Request) -> web.Response:
    """Each outlet on a strip, whatever game it had. No statuses."""
    state = request.app["floor_state"]
    device_id = request.match_info["device_id"]
    try:
        start, end, step = _window(request)
    except ValueError as e:
        return errors.error(400, errors.BAD_REQUEST, str(e))
    if not _is_strip(state, device_id):
        return _unknown_strip(device_id)
    plug_ids = sorted(p for p, info in state.plugs.items() if info[0] == device_id)
    try:
        b, found = await _run(request, power_history.outlets_history, plug_ids, start, end, step)
    except ChartBusyError:
        return _busy()
    outlets = []
    for plug_id, series in zip(plug_ids, found, strict=True):
        _device, child_id, alias = state.plugs[plug_id]
        game = state.assignments.get(plug_id)
        outlets.append(
            {
                "plug_id": plug_id,
                "outlet": outlet_number(child_id),
                "alias": alias,
                "machine": None if game is None else {"asset_id": game[1], "name": game[0]},
                "avg_watts": series.avg,
                "peak_watts": series.peak,
            }
        )
    return _typed({"device_id": device_id, **_frame(b), "outlets": outlets}, StripPower)
