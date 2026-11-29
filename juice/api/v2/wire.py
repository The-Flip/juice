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

from typing import Literal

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


# Every top-level shape the schema covers, in the order the schema lists them.
# The generated schema and the response-shape tests both read this.
RESPONSES: dict[str, type[Wire]] = {
    "GET /api/v2/me": Me,
    "GET /api/v2/machines": MachineList,
    "GET /api/v2/machines/{asset_id}": Machine,
}
