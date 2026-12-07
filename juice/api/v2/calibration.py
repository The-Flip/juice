"""Labelling calibration data: `/api/v2/calibration` and a game's session.

    GET    /api/v2/calibration                                   every game on the floor
    GET    /api/v2/machines/{asset_id}/calibration               one game, with its segments
    PUT    /api/v2/machines/{asset_id}/calibration/session       start, or switch, {"label": …}
    POST   /api/v2/machines/{asset_id}/calibration/session/stop  stop and keep
    DELETE /api/v2/machines/{asset_id}/calibration/session       cancel and discard

An operator tool, so all five need `control_power`. The session is the
server's, stamped with juice's clock, so every device shows the same one. A
forgotten session is discarded here before answering as well as by the minute's
housekeeping, so nobody is ever shown one past its hour.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime

import msgspec
from aiohttp import web

from juice import calibration_labels as labels
from juice.api.access import Access, access
from juice.api.v2 import errors
from juice.api.v2.wire import (
    CalibrationDetail,
    CalibrationList,
    CalibrationRow,
    CalibrationSegment,
    CalibrationSession,
    CalibrationThresholds,
    LabelSeconds,
)
from juice.api.v2.writes import body_of, resolve
from juice.identity import resolve_asset


def _json(body: msgspec.Struct) -> web.Response:
    return web.Response(body=msgspec.json.encode(body), content_type="application/json")


def _iso(ts: datetime) -> str:
    return ts.astimezone(UTC).isoformat()


def _session(store, asset_id: str) -> CalibrationSession | None:
    running = labels.open_session(store, asset_id)
    if running is None:
        return None
    return CalibrationSession(
        segment_id=running.segment_id,
        label=running.label,  # type: ignore[arg-type]
        started_at=_iso(running.started_at),
        started_by=running.started_by,
    )


def _seconds(by_machine: dict[str, dict[str, int]], asset_id: str) -> LabelSeconds:
    return LabelSeconds(**by_machine.get(asset_id, labels.no_seconds()))


def _one(state, store, asset_id: str, plug_id: int) -> CalibrationDetail:
    calibration = state.calibrations.get(plug_id)
    return CalibrationDetail(
        asset_id=asset_id,
        name=state.assignments[plug_id][0],
        metered=state.plug_has_emeter.get(plug_id, True),
        calibrated=calibration is not None,
        thresholds=None
        if calibration is None
        else CalibrationThresholds(
            abandoned_max_rsd=calibration.idle_max_rsd,
            playing_min_rsd=calibration.play_min_rsd,
        ),
        seconds=_seconds(labels.seconds_by_machine(store), asset_id),
        session=_session(store, asset_id),
        segments=[
            CalibrationSegment(
                segment_id=s.segment_id,
                label=s.label,  # type: ignore[arg-type]
                started_at=_iso(s.started_at),
                ended_at=_iso(s.ended_at) if s.ended_at is not None else None,
                started_by=s.started_by,
                seconds=s.seconds,
                measured=s.measured,
                discarded=s.discarded,  # type: ignore[arg-type]
            )
            for s in labels.segments(store, asset_id, limit=labels.RECENT_SEGMENTS)
        ],
    )


@access(Access.CONTROL)
async def handle_list(request: web.Request) -> web.Response:
    state = request.app["floor_state"]
    store = request.app["store"]
    labels.expire(state, store, now=datetime.now(UTC))

    by_machine = labels.seconds_by_machine(store)
    running = {s.asset_id: s for s in store.labelled_segments(open_only=True)}
    rows: list[CalibrationRow] = []
    seen: set[str] = set()
    # As /machines does: a moved game's stale outlet is resolved away, and an
    # ambiguous tag is left out rather than listed twice.
    for plug_id in sorted(state.assignments):
        name, asset_id, _year = state.assignments[plug_id]
        if asset_id in seen:
            continue
        resolution = resolve_asset(state, asset_id)
        if resolution.ambiguous:
            continue
        seen.add(asset_id)
        plug_id = resolution.plug_id or plug_id
        session = running.get(asset_id)
        rows.append(
            CalibrationRow(
                asset_id=asset_id,
                name=name,
                metered=state.plug_has_emeter.get(plug_id, True),
                calibrated=plug_id in state.calibrations,
                seconds=_seconds(by_machine, asset_id),
                session=None
                if session is None
                else CalibrationSession(
                    segment_id=session.segment_id,
                    label=session.label,  # type: ignore[arg-type]
                    started_at=_iso(session.started_at),
                    started_by=session.started_by,
                ),
            )
        )
    rows.sort(key=lambda r: r.name.casefold())
    return _json(CalibrationList(machines=rows))


@access(Access.CONTROL)
async def handle_one(request: web.Request) -> web.Response:
    resolution, failure = resolve(request)
    if failure is not None:
        return failure
    assert resolution is not None and resolution.plug_id is not None
    state = request.app["floor_state"]
    store = request.app["store"]
    labels.expire(state, store, now=datetime.now(UTC))
    return _json(_one(state, store, resolution.asset_id, resolution.plug_id))


@access(Access.CONTROL)
async def handle_start(request: web.Request) -> web.Response:
    """PUT — {"label": "attract"|"playing"|"abandoned"}. Starting the label
    already running changes nothing; another one switches."""
    from juice.server import _actor

    # The body first: from here to the write there is no await, so the outlet
    # resolved is the one labelled, whatever the roster did while it was read.
    label = (await body_of(request)).get("label")
    resolution, failure = resolve(request)
    if failure is not None:
        return failure
    assert resolution is not None and resolution.plug_id is not None
    if label not in labels.LABELS:
        return errors.error(
            400, errors.BAD_REQUEST, "'label' must be one of " + ", ".join(labels.LABELS)
        )
    state = request.app["floor_state"]
    store = request.app["store"]
    plug_id = resolution.plug_id
    if not state.plug_has_emeter.get(plug_id, True):
        return errors.error(
            409, errors.NOT_METERED, "its outlet has no energy meter, so there is nothing to label"
        )

    now = datetime.now(UTC)
    labels.expire(state, store, now=now)
    labels.start(
        state,
        store,
        asset_id=resolution.asset_id,
        plug_id=plug_id,
        name=state.assignments[plug_id][0],
        label=label,
        actor=_actor(request),
        now=now,
    )
    return _json(_one(state, store, resolution.asset_id, plug_id))


async def _end(request: web.Request, end: Callable[..., bool]) -> web.Response:
    resolution, failure = resolve(request)
    if failure is not None:
        return failure
    assert resolution is not None and resolution.plug_id is not None
    state = request.app["floor_state"]
    store = request.app["store"]
    now = datetime.now(UTC)
    labels.expire(state, store, now=now)
    if not end(state, store, asset_id=resolution.asset_id, now=now):
        return errors.error(409, errors.NO_SESSION, "no calibration session is running")
    return _json(_one(state, store, resolution.asset_id, resolution.plug_id))


@access(Access.CONTROL)
async def handle_stop(request: web.Request) -> web.Response:
    """POST — end the running session and keep it."""
    return await _end(request, labels.stop)


@access(Access.CONTROL)
async def handle_cancel(request: web.Request) -> web.Response:
    """DELETE — end the running session and discard it."""
    return await _end(request, labels.cancel)
