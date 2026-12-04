"""Locking a game: the one way a lock is set or cleared.

A lock pins a game on or off (domain_model.md: all on skips a game locked off,
all off one locked on, and a reboot is refused either way). Three callers set
one: the v2 lock route, the old pages' lock button, and an overload shutdown.
They all come through `set_lock`, so memory, the store, the audit log and the
stream cannot disagree about a lock, and unlocking always clears its message.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Literal

if TYPE_CHECKING:
    from juice.floor_state import FloorState
    from juice.store import Store

log = logging.getLogger(__name__)

LockMode = Literal["on", "off"]

# Long enough for "Left flipper coil out, parts ordered from Marco, due Friday";
# short enough to sit under a game's name on a phone.
MAX_MESSAGE_LENGTH = 200


@dataclass(frozen=True)
class LockNote:
    """What a lock says about itself, beside its mode (`FloorState.lock_modes`).

    Each may be None: a lock set before juice kept these has none of them.
    """

    message: str | None
    by: str | None
    since: datetime | None


def set_lock(
    state: FloorState,
    store: Store,
    *,
    plug_id: int,
    asset_id: str,
    name: str,
    mode: LockMode | None,
    actor: str,
    source: str,
    ts: datetime,
    message: str | None = None,
    hold_if_unsaved: bool = False,
) -> bool:
    """Lock a game `mode` (None: unlock it), as `actor` at `ts`.

    The store first, with its audit row, and memory and the stream only once
    that has taken: a lock held only in memory would be undone, unannounced, by
    the next minute's re-read of the store (`collector_tap.housekeeping`). A
    store failure raises, unless `hold_if_unsaved`: the overload path must lock
    whatever happens, so it holds the lock in memory and says so on the stream
    all the same, for as long as that lasts, and logs the failure.

    Unlocking a game that is not locked changes nothing and records nothing.
    Returns whether anything changed.
    """
    from juice.floor_state import publish

    if mode is None and asset_id not in state.lock_modes:
        return False
    if mode is None:
        message = None
    try:
        machine_id = store.ensure_machine(asset_id, name)
        store.record_lock(
            machine_id, plug_id, mode, message=message, by=actor, at=ts, source=source
        )
    except Exception as e:
        if not hold_if_unsaved:
            raise
        log.warning("Lock persistence failed for %s (%s): %s", name, asset_id, e)

    if mode is None:
        state.lock_modes.pop(asset_id, None)
        state.lock_notes.pop(asset_id, None)
    else:
        state.lock_modes[asset_id] = mode
        state.lock_notes[asset_id] = LockNote(message=message, by=actor, since=ts)
    log.info("Machine %s (%s) lock set to %s by %s", name, asset_id, mode or "none", actor)
    # v1's event, which its pages already follow; v2 projects it to a `lock`
    # frame (juice/api/v2/stream.py), and needs the note to do so.
    publish(
        state,
        {
            "type": "lock_change",
            "plug_id": plug_id,
            "asset_id": asset_id,
            "locked": mode is not None,
            "mode": mode,
            "actor": actor,
            "message": message,
            # A string: v1's subscribers are sent the event through json.dumps.
            "since": None if mode is None else ts.astimezone(UTC).isoformat(),
        },
    )
    return True
