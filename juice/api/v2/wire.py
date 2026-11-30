"""The `/api/v2` wire shapes, as typed objects. A trial of msgspec.

These types are the source of truth for what `/api/v2` sends. The JSON Schema
the web app's TypeScript types are generated from (`api_v2.schema.json`) is
derived from them by `python -m juice.api.v2.schema`, and two tests hold the
chain together: the committed schema must match what these types generate,
and every response the API tests receive must decode into its type with no
unknown fields.

Two conventions carry the redaction rules (api_v2.md §8):

- **A key that is always present** has no default, and `None` when it has no
  value. `pending_command: null` is an answer: nothing in flight.
- **A key anonymous callers do not get** defaults to `UNSET`, which msgspec
  leaves out of the encoded object entirely. Absent and null are different on
  this wire, and the types say which is which.

Timestamps stay ISO strings for now: msgspec would encode an aware UTC
`datetime` with a `Z` suffix where the handlers have always sent `+00:00`, and
this trial changes no bytes on the wire.
"""

from __future__ import annotations

from typing import Any, Literal

import msgspec
from msgspec import UNSET, UnsetType

from juice.commands import Kind, Phase
from juice.status import Status, UnknownBecause

LockMode = Literal["on", "off"]


class Wire(msgspec.Struct, forbid_unknown_fields=True, kw_only=True):
    """Base for every wire type. `forbid_unknown_fields` is what lets a test
    decode a real response and fail on a key no type declares."""


# --- GET /api/v2/me ---------------------------------------------------------


class Me(Wire):
    """Which audience the caller is in (api_v2.md §8). Never a 401."""

    audience: Literal["anonymous", "authenticated", "control_power"]
    capabilities: list[str]
    # Only for a signed-in caller.
    name: str | UnsetType = UNSET
    email: str | UnsetType = UNSET


# --- One machine: /machines, /machines/{asset_id}, /floor, the stream ------


class PendingCommand(Wire):
    """A command in flight. `status` is observed; this is intent (§1)."""

    command_id: str
    kind: Kind
    phase: Phase
    attempt: int
    # Operator-only: who pressed it. Redacted here, at construction, because
    # a top-level key filter cannot see into a nested object.
    actor: str | None | UnsetType = UNSET


class MachineCalibration(Wire):
    calibrated: bool


class Machine(Wire):
    """One machine, its status derived once, server-side (§3)."""

    asset_id: str
    name: str
    year: int | None
    status: Status
    activity: Literal["attract", "playing", "abandoned"] | None
    activity_unknown_because: UnknownBecause | None
    # Null when unreachable: the last value seen is not a current one.
    relay: Literal["on", "off"] | None
    draw_watts: float | None
    lock_mode: LockMode | None
    status_since: str | None
    pending_command: PendingCommand | None
    # Operator-only: how the building is wired.
    plug_id: int | UnsetType = UNSET
    device_id: str | UnsetType = UNSET
    strip: str | UnsetType = UNSET
    outlet: int | None | UnsetType = UNSET
    calibration: MachineCalibration | UnsetType = UNSET


class MachineList(Wire):
    machines: list[Machine]


# --- GET /api/v2/stream: one frame per SSE event (§5) -------------------------
#
# Each frame names its kind in `type` and carries the connection's dense `seq`.
# Anonymous subscribers get hello, reading_tick and resync_required; command
# frames name people and go to signed-in subscribers only.


class StreamHello(Wire, tag_field="type", tag="hello"):
    """First on every connection. A new `epoch` means the server restarted."""

    seq: int
    epoch: str
    # The bulk operation running when the subscriber joined; always null for
    # anonymous subscribers. Not typed yet: no client reads it before the
    # hub's open-and-close controls, which will type the operation itself.
    current_operation: dict[str, Any] | None


class TickMachine(Wire):
    """One machine's live fields in a reading tick. Join on `asset_id`."""

    asset_id: str
    status: Status
    activity: Literal["attract", "playing", "abandoned"] | None
    activity_unknown_because: UnknownBecause | None
    status_since: str | None
    relay: Literal["on", "off"] | None
    draw_watts: float | None
    plug_id: int | UnsetType = UNSET


class ReadingTick(Wire, tag_field="type", tag="reading_tick"):
    seq: int
    machines: list[TickMachine]


class CommandExpect(Wire):
    relay: Literal["on", "off"]


class CommandEvent(Wire, tag_field="type", tag="command"):
    """A command's lifecycle (§6): one frame per phase it reaches."""

    seq: int
    command_id: str
    kind: Kind
    phase: Phase
    attempt: int
    plug_id: int
    asset_id: str | None
    actor: str
    source: str
    operation_id: str | None
    expect: CommandExpect
    issued_at: str
    error: str | None
    confirmed_by: str | None
    # Budget left before the server gives up, in ms; a retry extends it (§6).
    timeout_ms: int


class ResyncRequired(Wire, tag_field="type", tag="resync_required"):
    """Events were dropped for this subscriber: re-read what you show."""

    seq: int


StreamFrame = StreamHello | ReadingTick | CommandEvent | ResyncRequired


# Every top-level shape the schema covers, in the order the schema lists them.
# The generated schema and the response-shape tests both read this. A union
# (the stream's frames) has no name of its own, so UNION_NAMES gives it one.
RESPONSES: dict[str, Any] = {
    "GET /api/v2/me": Me,
    "GET /api/v2/machines": MachineList,
    "GET /api/v2/machines/{asset_id}": Machine,
    "GET /api/v2/stream": StreamFrame,
}
UNION_NAMES: dict[str, str] = {"GET /api/v2/stream": "StreamFrame"}
