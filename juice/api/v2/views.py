"""Serializers for /api/v2, and the one place public redaction happens.

v1 redacts inline in each handler, which is how the same data ends up public at
one granularity and hidden at another (`/api/machines` hides strip names, while
`/api/usage` publishes machine names and kWh freely). Keeping it in one function
means the boundary is reviewable, and a test can walk the operator payload and
assert every operator-only key is absent from the public one.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

import msgspec
from msgspec import UNSET

from juice.api.v2.wire import LockMode, Machine, MachineCalibration, PendingCommand
from juice.commands import Command
from juice.locks import LockNote
from juice.status import Axes, derive_status

# Keys stripped for anonymous viewers: physical/operational detail that says how
# the building is wired, not what the floor is doing.
OPERATOR_ONLY_KEYS = frozenset(
    {"plug_id", "device_id", "outlet", "strip", "calibration", "locked_by"}
)

# Fields that describe what the device is doing *right now*, and so cannot be
# reported for a device that is not answering.
LIVE_ONLY_KEYS = ("relay", "draw_watts")


def blank_when_unreachable(view: dict[str, Any]) -> dict[str, Any]:
    """Null `relay` and `draw_watts` when the status is `unreachable`.

    status_vocabulary.md defines `unreachable` as "we know nothing current".
    The values still sitting in `FloorState` are the last ones seen before
    the device went quiet, and served in the live fields they are
    indistinguishable from fresh ones — a dead six-outlet strip renders as six
    machines drawing ~120 W each, which is not an error a client can detect.

    This is the same reasoning that makes `draw_watts: null` mean "unmeasurable"
    rather than zero: the honest value for something we cannot observe is null.
    `status_since` still says how long ago we last heard anything.

    Applied here rather than in `juice.status`: the cascade is a pure function
    of four axes shared with v1, and `Axes.relay` is a hardware fact that really
    was "on" when we last looked. What changes is what the v2 wire is willing to
    assert.
    """
    if view.get("status") != "unreachable":
        return view
    return view | dict.fromkeys(LIVE_ONLY_KEYS)


def machine_view(
    *,
    asset_id: str,
    name: str,
    year: int | None,
    axes: Axes,
    plug_id: int,
    device_id: str,
    strip_name: str,
    outlet_number: int | None,
    lock_mode: str | None,
    lock_note: LockNote | None,
    calibrated: bool,
    public: bool,
    status_since: datetime | None = None,
    pending_command: Command | None = None,
) -> dict[str, Any]:
    """One machine, with its status derived once via juice.status.

    `pending_command` is deliberately a field of its own rather than a status
    value. `status` reports what is *observed*; a command in flight is *intent*,
    and it comes from a different source. Folding them together would repeat the
    mistake domain_model.md §7.2 catalogues, where OFFLINE was injected into the
    State enum at the presentation layer. The UI renders "Rebooting…" with visual
    precedence over the status; the data model keeps them separate.

    No sparkline here: the floor view is what the front-desk tablet re-fetches on
    every resync and holds all day, and sparkline floats dominate the payload.
    Series are served separately, and the live band comes from the stream.
    """
    status = derive_status(axes)
    unreachable = status == "unreachable"
    machine = Machine(
        asset_id=asset_id,
        name=name,
        year=year,
        status=status,
        activity=axes.activity.value if axes.activity else None,
        activity_unknown_because=axes.activity_unknown_because,
        # blank_when_unreachable, applied at construction: a dead strip's last
        # values are not current ones.
        relay=None if unreachable else axes.relay,
        draw_watts=None if unreachable or axes.draw is None else round(axes.draw, 1),
        lock_mode=_lock_mode(lock_mode),
        **lock_fields(lock_note if lock_mode is not None else None, public=public),
        status_since=status_since.isoformat() if status_since else None,
        pending_command=_command_view(pending_command, public=public),
        # The operator-only keys (OPERATOR_ONLY_KEYS). Anonymous callers get
        # none of them: UNSET, which msgspec omits from the object.
        plug_id=UNSET if public else plug_id,
        device_id=UNSET if public else device_id,
        strip=UNSET if public else strip_name,
        outlet=UNSET if public else outlet_number,
        calibration=UNSET if public else MachineCalibration(calibrated=calibrated),
    )
    # Callers (the floor, the stream's resync) still compose dicts; the wire
    # type is the shape, and the API tests decode every response back into it.
    return msgspec.to_builtins(machine)


def lock_fields(note: LockNote | None, *, public: bool) -> dict[str, Any]:
    """A lock's message, when and who, as `Machine` and the `lock` frame carry
    them. Who names a person, so a visitor isn't sent it (OPERATOR_ONLY_KEYS)."""
    fields: dict[str, Any] = {
        "lock_message": note.message if note else None,
        "locked_since": note.since.isoformat() if note and note.since else None,
    }
    if not public:
        fields["locked_by"] = note.by if note else None
    return fields


def _lock_mode(value: str | None) -> LockMode | None:
    """The store keeps a lock as free text; the wire promises `on`, `off` or null.

    A value outside those is a bug upstream, and an error here rather than a
    string the app's types say cannot arrive.
    """
    if value is None:
        return None
    if value == "on":
        return "on"
    if value == "off":
        return "off"
    raise ValueError(f"unknown lock_mode {value!r}")


def _command_view(command: Command | None, *, public: bool) -> PendingCommand | None:
    """The in-flight command, if any.

    `actor` is an OAuth email (see `_actor` in juice/server.py) and is dropped
    for anonymous viewers. It has to be dropped *here*: `redact()` only removes
    top-level keys, so a nested identity would sail straight past it. The
    pending state itself is fine to show publicly — a tile reading "Rebooting…"
    leaks nothing; who pressed it does.
    """
    if command is None:
        return None
    return PendingCommand(
        command_id=command.id,
        kind=command.kind,
        phase=command.phase,
        attempt=command.attempt,
        # Operators need this: two people converging on one machine have to see
        # who is already acting on it (user_needs.md J6).
        actor=UNSET if public else command.actor,
    )


def redact(view: dict[str, Any], *, public: bool) -> dict[str, Any]:
    """Drop operator-only keys for anonymous viewers.

    The single redaction boundary — if `if public:` starts appearing in the
    endpoint modules, it has already scattered.

    Note this removes **top-level** keys only. Anything nested that carries
    operator identity must redact itself at construction (see `_command_view`);
    a key-list assertion cannot see into a sub-object, which is how an operator
    email once reached the public payload inside `pending_command`.
    """
    if not public:
        return view
    return {k: v for k, v in view.items() if k not in OPERATOR_ONLY_KEYS}
