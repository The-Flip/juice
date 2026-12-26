"""Labelled calibration data: the one way a calibration session changes.

Someone tells juice "this game is in attract / being played / abandoned, from
now", and juice keeps the readings that covered (docs/app-v2/calibration.md).
This collects the data a better classifier will be built from; nothing here
changes how juice classifies today.

A session is a segment with no end. Starting another label closes it, kept, and
opens the next in the same change; stopping keeps it; cancelling discards it.
A session open past `MAX_SESSION`, or whose game has left the outlet it started
on, is discarded by `expire` — a "playing" label left running overnight would
poison exactly what this collects. Discarded segments stay as rows and count for
nothing. Every change publishes a `calibration` event.

Kept segments' readings are copied into `calibration_samples` by `copy_samples`,
which `rollup_loop` runs each minute,
because raw `readings` are pruned at 90 days.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Literal, get_args

from juice.identity import resolve_asset
from juice.store import LabelledSegment as Segment

if TYPE_CHECKING:
    from juice.floor_state import FloorState
    from juice.rollups import RollupWorker
    from juice.store import Store

log = logging.getLogger(__name__)

Label = Literal["attract", "playing", "abandoned"]
LABELS: tuple[Label, ...] = get_args(Label)

DiscardReason = Literal["cancelled", "forgotten", "moved"]

# Longer than anyone stands at a game labelling it; shorter than a shift.
MAX_SESSION = timedelta(minutes=60)

# How long `copy_samples` waits for a segment's readings to arrive before
# copying what there is. A tap outage longer than this loses the tail.
COPY_GIVE_UP = timedelta(hours=24)

# A machine's recent segments, as its calibration screen lists them.
RECENT_SEGMENTS = 20

__all__ = [
    "COPY_GIVE_UP",
    "LABELS",
    "MAX_SESSION",
    "Segment",
    "cancel",
    "copy_samples",
    "expire",
    "no_seconds",
    "open_session",
    "sample_count",
    "seconds_by_machine",
    "segments",
    "start",
    "stop",
]


def no_seconds() -> dict[str, int]:
    return dict.fromkeys(LABELS, 0)


def open_session(store: Store, asset_id: str) -> Segment | None:
    found = store.labelled_segments(asset_id=asset_id, open_only=True)
    return found[0] if found else None


def segments(store: Store, asset_id: str, limit: int | None = None) -> list[Segment]:
    """A machine's segments, newest first."""
    return store.labelled_segments(asset_id=asset_id, limit=limit)


def seconds_by_machine(store: Store) -> dict[str, dict[str, int]]:
    """Kept seconds per asset id, every label present."""
    return {
        asset_id: no_seconds() | by_label for asset_id, by_label in store.labelled_seconds().items()
    }


def sample_count(store: Store, asset_id: str) -> int:
    return store.labelled_sample_count(asset_id)


def _changed(state: FloorState, asset_id: str) -> None:
    from juice.floor_state import publish

    publish(state, {"type": "calibration", "asset_id": asset_id})


def start(
    state: FloorState,
    store: Store,
    *,
    asset_id: str,
    plug_id: int,
    name: str,
    label: str,
    actor: str,
    now: datetime,
) -> bool:
    """Start `label`, switching from whatever is running. False if it already was."""
    if label not in LABELS:
        raise ValueError(f"unknown label {label!r}")
    running = open_session(store, asset_id)
    if running is not None and running.label == label:
        return False
    store.start_labelled_segment(
        machine_id=store.ensure_machine(asset_id, name),
        plug_id=plug_id,
        label=label,
        actor=actor,
        now=now,
    )
    _changed(state, asset_id)
    return True


def _end(
    state: FloorState,
    store: Store,
    asset_id: str,
    now: datetime,
    reason: DiscardReason | None,
) -> bool:
    running = open_session(store, asset_id)
    if running is None:
        return False
    store.end_labelled_segment(running.segment_id, now=now, discard_reason=reason)
    _changed(state, asset_id)
    return True


def stop(state: FloorState, store: Store, *, asset_id: str, now: datetime) -> bool:
    """End the running session and keep it. False if nothing was running."""
    return _end(state, store, asset_id, now, None)


def cancel(state: FloorState, store: Store, *, asset_id: str, now: datetime) -> bool:
    """End the running session and discard it. False if nothing was running."""
    return _end(state, store, asset_id, now, "cancelled")


def expire(state: FloorState, store: Store, *, now: datetime) -> list[str]:
    """Discard sessions open past `MAX_SESSION`, or whose game has left the
    outlet they started on. Returns the asset ids whose session ended."""
    ended: list[str] = []
    for running in store.labelled_segments(open_only=True):
        reason: DiscardReason | None = None
        if now - running.started_at > MAX_SESSION:
            reason = "forgotten"
        elif _moved(state, store, running):
            reason = "moved"
        if reason is None:
            continue
        store.end_labelled_segment(running.segment_id, now=now, discard_reason=reason)
        log.info(
            "calibration: %s's %s session discarded (%s)", running.asset_id, running.label, reason
        )
        _changed(state, running.asset_id)
        ended.append(running.asset_id)
    return ended


def _moved(state: FloorState, store: Store, running: Segment) -> bool:
    """Whether the session's outlet has stopped being, or for a moment was not,
    the game's: its readings would then not all be the game's."""
    # Left and came back since the start (the floor shows only where it is now).
    if not store.held_since(running.plug_id, running.asset_id, running.started_at):
        return True
    where = resolve_asset(state, running.asset_id)
    # Its outlet no longer carries its label.
    if running.plug_id not in where.candidates:
        return True
    # Two reachable outlets with one tag is a label typo, not a move: the
    # session's is still one of the game's.
    if where.ambiguous:
        return False
    # Moved to an outlet juice can reach, the old one keeping its label
    # offline. With none reachable the floor falls back to the lowest plug id,
    # which says nothing about where the game is.
    return where.plug_id != running.plug_id and _reachable(state, where.plug_id)


def _reachable(state: FloorState, plug_id: int | None) -> bool:
    """`resolve_asset`'s rule for an online claimant."""
    if plug_id is None:
        return False
    info = state.plugs.get(plug_id)
    return info is None or info[0] not in state.offline_since


async def copy_samples(state: FloorState, worker: RollupWorker, *, now: datetime) -> list[str]:
    """Copy kept segments' readings out of `readings`, once they have arrived,
    and tell the stream: a copy measures a segment by its readings, which can
    change the game's minutes. Returns the asset ids copied.

    The copying is the worker thread's: a floor's worth of sessions stopped at
    once takes seconds. The stream is the event loop's."""
    copied = await worker.copy_labelled_samples(now, COPY_GIVE_UP)
    for asset_id in dict.fromkeys(copied):
        _changed(state, asset_id)
    return copied
