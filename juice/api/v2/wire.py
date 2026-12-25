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
    # What the lock says, for everyone: staff write it knowing visitors read
    # it. Null when unlocked, and on a lock set without one.
    lock_message: str | None
    # When it was locked; null when unlocked, or locked before juice kept this.
    locked_since: str | None
    status_since: str | None
    pending_command: PendingCommand | None
    # Operator-only: who locked it, an actor as the audit log has it ("system"
    # for an overload shutdown); null as for `locked_since`.
    locked_by: str | None | UnsetType = UNSET
    # Operator-only: how the building is wired.
    plug_id: int | UnsetType = UNSET
    device_id: str | UnsetType = UNSET
    strip: str | UnsetType = UNSET
    outlet: int | None | UnsetType = UNSET
    calibration: MachineCalibration | UnsetType = UNSET


class MachineList(Wire):
    machines: list[Machine]


# --- GET /api/v2/floor-map -------------------------------------------------


class Place(Wire):
    """Where one game stands: a FlipFix game, whether or not juice has an
    outlet for it. Whether juice controls it is not said here: that changes
    whenever an outlet is relabelled, and the floor (the stream) says it live."""

    asset_id: str
    # From 1, column from the left and row from the top.
    column: int
    row: int
    # FlipFix's name; juice's own for a game on an outlet before FlipFix has
    # answered; null for a game neither knows.
    name: str | None
    # FlipFix's shorter name, when it has one.
    short_name: str | None


class UnplacedGame(Wire):
    """A FlipFix game with no place on the map, for the editor to offer."""

    asset_id: str
    name: str
    short_name: str | None


class FloorMap(Wire):
    """The room as a grid, and every game's place in it, in reading order."""

    columns: int
    rows: int
    places: list[Place]
    # Names this layout: a save carries the version it was based on, and is
    # refused once another has replaced it.
    version: str
    # Every FlipFix game not in `places`, by asset id. Empty before juice has
    # first reached FlipFix.
    unplaced: list[UnplacedGame]


# --- Bulk operations: /operations/*, the hello and the operation frame (§6) ---


OperationKind = Literal["all_on", "all_off"]


class OperationTarget(Wire):
    """Something an operation switches: a machine, or an outlet with nothing
    on it (`asset_id` null, `name` the outlet's label)."""

    asset_id: str | None
    name: str


class OperationFailure(OperationTarget):
    error: str


class OperationSkip(OperationTarget):
    """A machine the operation left alone, and why: already in the state asked
    for, locked the other way, in play (all off only), or never read, so not
    known to be on (all off only)."""

    reason: Literal["already_on", "already_off", "locked_on", "locked_off", "playing", "no_reading"]


class BulkOperation(Wire):
    """All on or all off: what it will switch, in order, and how it is going."""

    operation_id: str
    kind: OperationKind
    state: Literal["running", "complete", "cancelled"]
    started_at: str
    started_by: str
    # Everything it will switch, in the order it switches them.
    targets: list[OperationTarget]
    # The one being switched now, while it runs; null between steps and after.
    current: OperationTarget | None
    # A reading showed the relay where it was asked. A relay that never did is
    # in `failed`, "relay never confirmed".
    switched: list[OperationTarget]
    failed: list[OperationFailure]
    skipped: list[OperationSkip]


class CurrentOperation(Wire):
    """The running operation, or null: never a bare null."""

    operation: BulkOperation | None


class OperationPlan(Wire):
    """What an operation would do if started now (`GET /operations/preview`)."""

    kind: OperationKind
    targets: list[OperationTarget]
    skipped: list[OperationSkip]


# --- Putting a game on an outlet, or taking one off (§6, "Outlets") ----------


class LabelWritePlan(Wire):
    """One outlet's Kasa label, before and after: `assign` puts a game on it,
    `unassign` takes one off (labelling it `Unused`)."""

    plug_id: int
    device_id: str
    # Its place on the strip, 1 to 6; null on a plug with one outlet.
    outlet: int | None
    before: str
    after: str
    action: Literal["assign", "unassign", "label"]


class LabelWrite(LabelWritePlan):
    """A write of a running or finished relabel, and how it went: `waiting`
    to be sent, `pending` with tap, `done`, `failed` (with `error`), or
    `not_sent` because one before it failed."""

    phase: Literal["waiting", "pending", "done", "failed", "not_sent"]
    error: str | None


class Relabel(Wire):
    """A game put on an outlet (`put`), or taken off one (`free`), by writing
    labels in order, the game's old outlet cleared first; or an outlet with no
    game named (`label`)."""

    relabel_id: str
    kind: Literal["put", "free", "label"]
    state: Literal["running", "done", "failed"]
    # The game, null when naming an outlet; and the outlet asked about: the
    # one it goes on, comes off, or is named.
    asset_id: str | None
    name: str | None
    plug_id: int
    # The game's name was cut to fit the outlet's label.
    shortened: bool
    started_at: str
    started_by: str
    writes: list[LabelWrite]


class RelabelStarted(Wire):
    """202: the writes have started. Follow `relabel_id` on the stream."""

    relabel: Relabel


class RelabelPlan(Wire):
    """What a change would write if sent now; no writes is nothing to do."""

    writes: list[LabelWritePlan]
    shortened: bool


class OutletLabelEdit(Wire):
    """`PUT /api/v2/outlets/{plug_id}/label`'s body: the name, as typed; empty
    marks the outlet `Unused`."""

    label: str


class OutletGameEdit(Wire):
    """`PUT /api/v2/outlets/{plug_id}/game`'s body."""

    asset_id: str


# --- GET /api/v2/stream: one frame per SSE event (§5) -------------------------
#
# Each frame names its kind in `type` and carries the connection's dense `seq`.
# Anonymous subscribers get hello, reading_tick and resync_required; command
# frames name people, and infrastructure frames name strips, so both go to
# signed-in subscribers only.


class Unreachable(Wire):
    """Something on the floor juice can't reach (§4, `infrastructure`): a strip,
    or the collector itself, with the machines it darkens."""

    # Null for the collector.
    device_id: str | None
    name: str
    kind: Literal["unreachable_device", "collector_offline", "collector_silent"]
    # When juice marked it; null for a collector that hasn't connected since boot.
    since: str | None
    affects: list[str]


class InfrastructureList(Wire):
    """`GET /api/v2/infrastructure`: what juice can't reach, as it stands.
    Empty for anonymous callers."""

    infrastructure: list[Unreachable]


class StreamHello(Wire, tag_field="type", tag="hello"):
    """First on every connection. A new `epoch` means the server restarted."""

    seq: int
    epoch: str
    # The bulk operation running when the subscriber joined; always null for
    # anonymous subscribers.
    current_operation: BulkOperation | None
    # The relabel running when the subscriber joined; always null for
    # anonymous subscribers.
    current_relabel: Relabel | None
    # What juice can't reach as the subscriber joined; always empty for
    # anonymous subscribers. An `infrastructure` frame follows each change.
    infrastructure: list[Unreachable]


class InfrastructureFrame(Wire, tag_field="type", tag="infrastructure"):
    """The whole list of what juice can't reach, each time it changes.
    Signed-in subscribers only: strip names are operational detail."""

    seq: int
    infrastructure: list[Unreachable]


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


class OperationFrame(Wire, tag_field="type", tag="operation"):
    """A bulk operation, whole: when it starts, after each step, and when it
    ends. Signed-in subscribers only, since it names who started it."""

    seq: int
    operation: BulkOperation


class ResyncRequired(Wire, tag_field="type", tag="resync_required"):
    """Events were dropped for this subscriber: re-read what you show."""

    seq: int


class LockFrame(Wire, tag_field="type", tag="lock"):
    """A game locked or unlocked, as `Machine` has it: everyone is sent it, and
    `locked_by` only signed in. An unlock nulls all four."""

    seq: int
    asset_id: str
    lock_mode: LockMode | None
    lock_message: str | None
    locked_since: str | None
    locked_by: str | None | UnsetType = UNSET


class PlaceEdit(Wire):
    asset_id: str
    column: int
    row: int


class FloorMapEdit(Wire):
    """`PUT /api/v2/floor-map`'s body: the whole layout, and the `version` of
    the one it was edited from."""

    version: str
    places: list[PlaceEdit]


class FloorMapFrame(Wire, tag_field="type", tag="floor_map"):
    """The layout was saved: read `GET /api/v2/floor-map` again. Everyone is
    sent it, since everyone sees the map."""

    seq: int
    version: str


class StripFrame(Wire, tag_field="type", tag="strip"):
    """A strip was renamed: read it again. Signed in only, as strips are."""

    seq: int
    device_id: str


class RelabelFrame(Wire, tag_field="type", tag="relabel"):
    """A relabel, whole: as it starts, as each write is sent, and as it ends.
    Signed in only, since it names who started it."""

    seq: int
    relabel: Relabel


class AssignmentsFrame(Wire, tag_field="type", tag="assignments"):
    """A game was put on an outlet or taken off one: read the strips and the
    games again. Signed in only, since it is about wiring."""

    seq: int


class CalibrationFrame(Wire, tag_field="type", tag="calibration"):
    """A game's calibration session started, switched, stopped, was cancelled
    or discarded: read its calibration again. Signed in only, as calibration is."""

    seq: int
    asset_id: str


StreamFrame = (
    StreamHello
    | ReadingTick
    | CommandEvent
    | OperationFrame
    | ResyncRequired
    | InfrastructureFrame
    | LockFrame
    | FloorMapFrame
    | StripFrame
    | AssignmentsFrame
    | RelabelFrame
    | CalibrationFrame
)


# --- POST /machines/{asset_id}/power and /reboot (§6) -------------------------


class CommandAccepted(Wire):
    """202: the device call has started. Follow `command_id` on the stream."""

    command_id: str
    kind: Kind
    expect: CommandExpect
    timeout_ms: int
    stream: str
    terminal_phases: list[Phase]


class AlreadyThere(Wire):
    """200: nothing to follow; the machine was already where it was asked to be."""

    ok: bool
    already: bool


# --- Every error, on every route (§2) ----------------------------------------


class CommandHolder(Wire):
    """The command a `command_in_flight` refusal is waiting on."""

    command_id: str
    kind: Kind
    phase: Phase
    actor: str
    attempt: int


class ErrorContext(Wire):
    """What makes an error actionable. Each code sends the keys it has."""

    # command_in_flight: who holds the machine, so the app can say "Dana is
    # rebooting this" rather than a bare refusal.
    command: CommandHolder | UnsetType = UNSET
    # machine_locked: which way.
    lock_mode: LockMode | UnsetType = UNSET
    # relay_mismatch: where the relay is; null when no current reading says.
    relay: Literal["on", "off"] | None | UnsetType = UNSET
    # ambiguous_assignment: the plug ids that claim the tag.
    candidates: list[int] | UnsetType = UNSET
    # operation_in_progress: the running operation.
    operation: BulkOperation | UnsetType = UNSET
    # bad_request on a window or a breakdown.
    hours: int | UnsetType = UNSET
    requested_days: int | UnsetType = UNSET
    max_days: int | UnsetType = UNSET
    allowed: list[str] | UnsetType = UNSET
    # layout_changed: the floor map's version now, to read again.
    version: str | UnsetType = UNSET
    # unknown_machine on a floor-map save: the asset ids FlipFix doesn't know.
    asset_ids: list[str] | UnsetType = UNSET
    # outlet_taken: the game on the outlet.
    machine: EventMachine | UnsetType = UNSET
    # relabel_in_flight: the relabel running.
    relabel: Relabel | UnsetType = UNSET
    # not_controllable on a relabel: the outlet that cannot be written.
    plug_id: int | UnsetType = UNSET


class ErrorDetail(Wire):
    code: str
    message: str
    detail: ErrorContext | UnsetType = UNSET


class ErrorBody(Wire):
    error: ErrorDetail


# --- GET /api/v2/strips and /outlets: the wiring (signed in only) ------------


class OutletMachine(Wire):
    """The game on an outlet now."""

    asset_id: str
    name: str


class Outlet(Wire):
    """One switchable outlet, with or without a game, in the status vocabulary
    games use. It has no activity: there is no game to classify."""

    plug_id: int
    # Its Kasa label, which is what puts a game on it (`<name> - <asset id>`).
    alias: str
    status: Status
    # Null when unreachable, as on a game.
    relay: Literal["on", "off"] | None
    draw_watts: float | None
    status_since: str | None
    has_emeter: bool
    # Null when no game is on it.
    machine: OutletMachine | None
    device_id: str
    # Its place on the strip, 1 to 6; null on a plug with one outlet.
    outlet: int | None


class OutletList(Wire):
    outlets: list[Outlet]


class Strip(Wire):
    """A strip, or a plug with one outlet, and every outlet on it."""

    device_id: str
    # juice's name for it, else its name in the Kasa app, else what is on a
    # one-outlet plug, else a short device id: never empty.
    name: str
    # Whether `name` is juice's or the Kasa app's rather than made up.
    named: bool
    # What the Kasa app calls it; null until tap has said.
    kasa_name: str | None
    status: Literal["reachable", "unreachable"]
    # Unreachable since when; null when reachable.
    since: str | None
    circuit_id: int | None
    # The old pages' order; the app places strips by where their games stand.
    sort_order: int | None
    # What was measured; null when nothing was.
    draw_watts: float | None
    unmeasured_outlets: int
    outlets: list[Outlet]


class StripList(Wire):
    strips: list[Strip]


class StripNameEdit(Wire):
    """`PUT /api/v2/strips/{device_id}/name`'s body. An empty name clears
    juice's, and the strip goes back to its Kasa name."""

    name: str


# --- GET /api/v2/machines/{asset_id}/power and /strips/{device_id}/power ----


class PowerFrame(Wire):
    """The buckets every array is in. Bucket `i` begins `i * step` seconds
    after `start`; the arrays end at the bucket `now` is in."""

    start: str
    step: int
    now: str
    # Before this, buckets of an hour or more come from hourly figures, with
    # no status, and shorter ones are empty. Null until there is any detail.
    detailed_from: str | None


class MachinePower(PowerFrame):
    """A game's power, across every outlet it has been on."""

    asset_id: str
    # Null where there was no reading.
    avg_watts: list[float | None]
    peak_watts: list[float | None]
    # What most of the bucket was, or, for half a day or more, what most of
    # its time on was. `unreachable` where juice couldn't hear the outlet; null
    # where there is no status to say (hourly figures, or no outlet then).
    status: list[Status | None]


class OutletPower(Wire):
    """One outlet on a strip, whatever game it had."""

    plug_id: int
    outlet: int | None
    alias: str
    machine: OutletMachine | None
    avg_watts: list[float | None]
    peak_watts: list[float | None]


class StripPower(PowerFrame):
    device_id: str
    outlets: list[OutletPower]


# --- GET /api/v2/power-events: the audit log (signed in only) ---------------


class EventMachine(Wire):
    """The machine on the outlet when the event happened."""

    name: str
    asset_id: str


class PowerEvent(Wire):
    """One row of the audit log: who did what to an outlet, and how it went."""

    event_id: int
    ts: str
    # `report` is juice filing a FlipFix report about an overload shutdown;
    # `reboot`, the old pages refusing a reboot of a locked machine (one row,
    # where a reboot that ran is two: its `turn_off` and `turn_on` halves);
    # `lock` and `unlock`, a lock set or cleared (by a person, or `overload`).
    # `assign` and `unassign`, a game put on the outlet or taken off it by
    # writing its label, with the label written as `message`; a move is an
    # `unassign` and an `assign` with one `operation_id`. `label`, an outlet
    # with no game named, the name as `message`.
    action: Literal[
        "turn_on",
        "turn_off",
        "report",
        "reboot",
        "lock",
        "unlock",
        "assign",
        "unassign",
        "label",
    ]
    # Who started it: one person (`individual`, or a `reboot`'s two legs), a
    # bulk run (`all_on`, `all_off`), or juice itself (`overload`, `flipfix`).
    # `fuse` and `stuck_load` are the detectors on trial (juice/fuse_watch.py):
    # their rows are always a `turn_off` with result `shadow`, and nothing was
    # turned off.
    source: Literal[
        "individual",
        "reboot",
        "all_on",
        "all_off",
        "overload",
        "flipfix",
        "fuse",
        "stuck_load",
    ]
    # `shadow`: only noted, as overload protection's shadow mode does.
    result: Literal["ok", "error", "refused", "shadow"]
    actor: str
    error: str | None
    operation_id: str | None
    # Null when no machine was on the outlet.
    machine: EventMachine | None
    plug_id: int
    # A `lock` row: which way. Null on every other row.
    lock_mode: LockMode | None
    # A `lock` row's message, if it had one; an `assign` or `unassign` row's
    # label written. Null on every other row.
    message: str | None


class PowerEventList(Wire):
    events: list[PowerEvent]
    # The `before` for the next page; null at the end of history.
    next_before: int | None


# --- Calibration labelling (docs/app-v2/calibration.md) ---------------------

CalibrationLabel = Literal["attract", "playing", "abandoned"]


class LabelSeconds(Wire):
    """Seconds of kept labelled data, per label: drawing readings once a
    segment's are copied, its wall-clock length until then."""

    attract: int
    playing: int
    abandoned: int


class CalibrationSession(Wire):
    """The session running on a game: juice's clock started it."""

    segment_id: int
    label: CalibrationLabel
    started_at: str
    started_by: str


class CalibrationSegment(Wire):
    segment_id: int
    label: CalibrationLabel
    started_at: str
    # Null while it runs.
    ended_at: str | None
    started_by: str
    # As `LabelSeconds` counts them; 0 while it runs.
    seconds: int
    # True once its readings are copied and `seconds` counts drawing readings.
    measured: bool
    # Why it counts for nothing, or null for a kept segment.
    discarded: Literal["cancelled", "forgotten", "moved"] | None


class CalibrationThresholds(Wire):
    """The game's calibration today: two cut-offs on how much its draw wobbles
    (RSD, %). Below the first it is abandoned (null: never); above the second,
    playing."""

    abandoned_max_rsd: float | None
    playing_min_rsd: float


class CalibrationRow(Wire):
    """One game on the floor, in `GET /api/v2/calibration`."""

    asset_id: str
    name: str
    # False: no energy meter, so nothing to label.
    metered: bool
    calibrated: bool
    seconds: LabelSeconds
    session: CalibrationSession | None


class CalibrationList(Wire):
    machines: list[CalibrationRow]


class CalibrationDetail(Wire):
    """`GET /api/v2/machines/{asset_id}/calibration`, and every session write's 200."""

    asset_id: str
    name: str
    metered: bool
    calibrated: bool
    # Null when uncalibrated.
    thresholds: CalibrationThresholds | None
    seconds: LabelSeconds
    session: CalibrationSession | None
    # The most recent, newest first.
    segments: list[CalibrationSegment]


class CalibrationEdit(Wire):
    """`PUT …/calibration/session`'s body."""

    label: CalibrationLabel


# Every top-level shape the schema covers, in the order the schema lists them.
# The generated schema and the response-shape tests both read this. A union
# (the stream's frames) has no name of its own, so UNION_NAMES gives it one.
RESPONSES: dict[str, Any] = {
    "GET /api/v2/me": Me,
    "GET /api/v2/machines": MachineList,
    "GET /api/v2/machines/{asset_id}": Machine,
    "GET /api/v2/machines/{asset_id}/power": MachinePower,
    "GET /api/v2/floor-map": FloorMap,
    "GET /api/v2/infrastructure": InfrastructureList,
    "GET /api/v2/stream": StreamFrame,
    # 202; a 200 is `AlreadyThere` (below), told apart by the status.
    "POST /api/v2/machines/{asset_id}/power": CommandAccepted,
    "POST /api/v2/machines/{asset_id}/reboot": CommandAccepted,
    "POST /api/v2/outlets/{plug_id}/power": CommandAccepted,
    # 202; a 200 is `AlreadyThere`.
    "PUT /api/v2/outlets/{plug_id}/game": RelabelStarted,
    "DELETE /api/v2/outlets/{plug_id}/game": RelabelStarted,
    "GET /api/v2/outlets/{plug_id}/game/preview": RelabelPlan,
    "PUT /api/v2/outlets/{plug_id}/label": RelabelStarted,
    "GET /api/v2/outlets/{plug_id}/label/preview": RelabelPlan,
    # 200, the machine as it now stands.
    "PUT /api/v2/machines/{asset_id}/lock": Machine,
    "DELETE /api/v2/machines/{asset_id}/lock": Machine,
    # 200, the map as it now stands.
    "PUT /api/v2/floor-map": FloorMap,
    "GET /api/v2/outlets": OutletList,
    "GET /api/v2/outlets/{plug_id}": Outlet,
    "GET /api/v2/strips": StripList,
    "GET /api/v2/strips/{device_id}": Strip,
    "GET /api/v2/strips/{device_id}/power": StripPower,
    # 200, the strip as it now stands.
    "PUT /api/v2/strips/{device_id}/name": Strip,
    "GET /api/v2/power-events": PowerEventList,
    "GET /api/v2/operations/current": CurrentOperation,
    "GET /api/v2/operations/preview": OperationPlan,
    # 202, with the operation it started.
    "POST /api/v2/operations": CurrentOperation,
    "POST /api/v2/operations/{operation_id}/cancel": CurrentOperation,
    "GET /api/v2/calibration": CalibrationList,
    "GET /api/v2/machines/{asset_id}/calibration": CalibrationDetail,
    # 200, the game's calibration as it now stands.
    "PUT /api/v2/machines/{asset_id}/calibration/session": CalibrationDetail,
    "POST /api/v2/machines/{asset_id}/calibration/session/stop": CalibrationDetail,
    "DELETE /api/v2/machines/{asset_id}/calibration/session": CalibrationDetail,
}
UNION_NAMES: dict[str, str] = {"GET /api/v2/stream": "StreamFrame"}

# Shapes no single route owns, which the schema carries all the same: the 200
# of a write that had nothing to do, the error body every route can send, and
# the request bodies the app builds.
SHARED: list[Any] = [
    AlreadyThere,
    ErrorBody,
    FloorMapEdit,
    StripNameEdit,
    OutletGameEdit,
    OutletLabelEdit,
    CalibrationEdit,
]
