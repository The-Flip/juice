# juice `/api/v2` — client reference

Everything needed to build a client without reading the server source. Shapes
below were captured from a running server against the seeded fixture, not
written from memory.

Companion documents: `domain_model.md` (what juice knows about),
`user_needs.md` (what operators do), `status_vocabulary.md` (why status is
shaped this way). This document is the wire contract; those three are the *why*.

v1 (`/api/*`) still exists and still works. It is frozen — do not build against
it. It will be deleted with the old UI.

---

## 1. The five things worth knowing before you start

Most of this API is unsurprising. These five are not, and each exists because
the v1 equivalent caused a real bug.

**1. `status` is observed; `pending_command` is intended.** A machine mid-reboot
honestly reports `no_draw` — that *is* its state — while `pending_command` says a
reboot is in flight. Render "Rebooting…" from the command and take the status
from `status`. Never fold them together.

**2. A write returning 202 does not mean the action happened.** It means the
device call has started. Wait for the command to reach `confirmed` on the
stream. A healthy strip confirms in a few hundred ms; one the collector has
lost can take the whole 23.5 s retry budget, and the client cannot tell which
it is looking at until the stream says.

**3. The stream's `seq` is dense per connection.** If you receive `seq` that
isn't `last + 1`, you missed something: refetch `/api/v2/floor`. This replaces
polling entirely — do not add a refresh timer.

**4. Anything refusable without a network call is refused synchronously.** Locks,
conflicts, unknown machines and bad input come back as 4xx immediately, not as a
`failed` phase later. If you got a 202, the only remaining outcomes are the
device succeeding, failing, or timing out.

**5. Reads are anonymous-or-authenticated; writes need a capability.** There are
three audiences, and the same endpoint returns less to an anonymous caller
rather than 401-ing. See §8.

---

## 2. Conventions

**Base path** `/api/v2`. **Content type** JSON throughout, except
`/api/v2/stream` (`text/event-stream`).

**Identity.** Machines are addressed by `asset_id` (`M0021`) — durable across
outlet moves and printed on the machine. Outlets by `plug_id` (int), strips by
`device_id`, circuits by `circuit_id`, operations by `operation_id`. Do not
assume `asset_id` matches `M\d+`; FlipFix owns the format and other prefixes
exist.

**Timestamps** are RFC 3339 with a real offset (`2026-09-01T21:10:20+00:00`).
Never a bare `Z` appended to a naive value.

**Errors** always take this shape:

```json
{"error": {"code": "machine_locked", "message": "…", "detail": {"lock_mode": "on"}}}
```

Branch on `code`, never on `message`. `detail` is present when there is
something actionable in it. Codes in use:

| code | meaning |
|---|---|
| `unauthenticated` | no session; log in (v1 returns a flat string here; v2 does not) |
| `forbidden` | logged in, lacks `control_power` |
| `bad_request` | malformed input; `detail` says what was expected |
| `unknown_machine` / `unknown_outlet` / `unknown_strip` / `unknown_operation` | no such thing |
| `ambiguous_assignment` | two live outlets claim one asset tag — a Kasa label typo |
| `machine_locked` | a lock forbids this direction |
| `relay_mismatch` | a lock asked for one way, the relay is the other (or unknown); `detail.relay` says which |
| `layout_changed` | a floor-map save based on a layout that is no longer the one saved; `detail.version` is the current one |
| `not_controllable` | outlet cannot be switched right now |
| `command_in_flight` | a conflicting command is mid-dispatch |
| `operation_in_progress` | a bulk operation is running |

---

## 3. Status vocabulary

Every machine and outlet carries the same status, derived server-side exactly
once. Do not re-derive it from `relay` and `draw_watts`.

| `status` | meaning | suggested colour |
|---|---|---|
| `unreachable` | device not answering — we know nothing current | grey |
| `off` | relay open | near-black |
| `no_draw` | relay closed, metered, drawing < 2 W | **orange — needs attention** |
| `powered` | drawing (or unmeasurable), activity unknown | blue |
| `attract` | drawing, waiting for a player | blue |
| `playing` | drawing, game in progress | green |
| `abandoned` | game in progress, player walked away | **yellow — needs attention** |

`powered` and `attract` are deliberately the same colour and different labels.
Both are the good, normal case; the distinction is that `attract` is a
measurement and `powered` is an honest "we can't tell". Machines that can't be
classified (low-draw tables, video games) are a permanent part of the collection,
not a backlog.

Supporting fields:

- `activity` — `attract | playing | abandoned | null`. Null whenever the machine
  isn't drawing, isn't reachable, isn't metered, or isn't calibrated.
- `activity_unknown_because` — `not_drawing | uncalibrated | unmetered |
  no_measurement | unreachable | null`. Always set when `activity` is null. Use
  it to say *why* rather than showing a blank.
- `relay` — `"on" | "off"`, or `null` when `status` is `unreachable`. The
  hardware fact. Use for the toggle's direction.
- `draw_watts` — float, or `null` when unmeasurable or `unreachable`. `null` is
  not zero.
- `status_since` — RFC 3339, when this status began. Exact for `off`,
  `no_draw` and `unreachable`; for drawing statuses it means "drawing since".

**`unreachable` reports nothing live.** `relay` and `draw_watts` are both `null`
for an unreachable machine or outlet, because the last values seen before the
device went quiet are indistinguishable from fresh ones once they are in the
live fields — a dead six-outlet strip would otherwise render as six machines
drawing ~120 W. `status_since` says how long ago we last heard anything. A strip
whose outlets are all unreachable reports `draw_watts: null` and counts them all
in `unmeasured_outlets`, rather than totalling stale readings.

**Invariant you can rely on:** a non-null `activity` always implies `status` is
one of `attract`/`playing`/`abandoned`. A payload contradicting that is a bug.

---

## 4. Reading the floor

### `GET /api/v2/floor` — the whole Tier-1 view in one request

This is what the UI should open on, and what it refetches after a stream gap.
No sparklines: it is refetched often and held all day on a tablet.

```json
{
  "counts": {"total": 31, "powered": 23, "playing": 6, "problems": 3,
             "unreachable": 0},
  "problems": [
    {"asset_id": "M0001", "name": "Blackout", "status": "no_draw",
     "since": "2026-09-01T21:10:20+00:00"}
  ],
  "infrastructure": [
    {"device_id": "…", "name": "Row 2", "kind": "unreachable_device",
     "since": "…", "affects": ["M0005", "M0006"]}
  ],
  "groups": [{"device_id": "…", "name": "Row 1", "machines": [ /* §5 */ ]}],
  "operation": null
}
```

`problems` is a **filter on status** (`no_draw` + `abandoned`), excluding
anything with a `pending_command`. It cannot drift from the tiles because it is
the same data. A machine five seconds into a reboot is genuinely `no_draw` and is
deliberately not listed.

`counts.unreachable` is machines whose `status` is `unreachable`. It is
deliberately **not** folded into `problems` — infrastructure and a machine
present-and-misbehaving are triaged differently — but it has to be somewhere: a
dead strip otherwise reads `{"powered": 0, "problems": 0}`, which is
indistinguishable from a closed museum. Always present, `0` on a healthy floor.

`infrastructure` is one entry per unreachable *device*, not per machine — a dead
six-outlet strip is one thing to go and look at. Anonymous callers get `[]`.
A device counts as unreachable when the collector cannot contact it, which
includes a strip still answering discovery but refusing its control port: the
collector parks a device whose every metered outlet read fails, or whose outlet
roster has not refreshed in `ROSTER_FAILURE_THRESHOLD` consecutive attempts,
rather than shipping the relay state it last managed to read. `since` is when
juice marked it — the collector's own park plus the 15 s absence budget — not
when the device died, so treat it as "how long ago we last heard anything"
rather than a precise outage duration.
On a tap-collected floor it can instead be a **single** entry about the
collector (`device_id` null, `name` `"tap collector"`, `affects` every
assigned machine on a silent device): juice has lost its collector, and nine
unreachable strips would be nine wrong diagnoses. Two kinds: `collector_offline`
— no tap is connected; `since` is when the last one left, or null if none has
connected since boot — during which `POST /api/v2/operations` and the
individual power/reboot endpoints answer 409 `not_controllable` without
minting a command; and `collector_silent` — a tap is connected but has sent
no live frame for 15 s (it suppresses them while catching up on backfill),
`since` the last frame; commands are accepted, the tiles do not move.

`groups` follows the operator's strip ordering. Anonymous callers get a single
unlabelled group so the ordering still matches what an operator sees.

### `GET /api/v2/infrastructure` — what juice can't reach

```json
{"infrastructure": [ /* the same entries as /floor's `infrastructure` */ ]}
```

The same list `/floor` carries, on its own. The stream sends it in `hello` and
whenever it changes (§5); this read is for a client that missed a frame (a
`seq` gap, or `resync_required`) and must read it again. Anonymous callers get
`[]`.

### `GET /api/v2/machines` and `/api/v2/machines/{asset_id}`

A machine object:

```json
{
  "asset_id": "M0001", "name": "Blackout", "year": null,
  "status": "no_draw", "activity": null,
  "activity_unknown_because": "not_drawing",
  "relay": "on", "draw_watts": 0.0,
  "status_since": "2026-09-01T21:10:20+00:00",
  "lock_mode": null, "pending_command": null,
  "plug_id": 1, "device_id": "…", "strip": "Row 1", "outlet": 1,
  "calibration": {"calibrated": true}
}
```

The last five keys are operator-only (§8). `lock_mode` is `null`, `"on"`
(pinned on) or `"off"` (pinned off, typically broken).

A locked machine also carries what the lock says (§6, "Locks"):

```json
"lock_mode": "off", "lock_message": "Left flipper coil out",
"locked_since": "2026-12-03T20:15:02+00:00", "locked_by": "dana@example.org"
```

`lock_message` is public: staff write it knowing the floor reads it. It is
null on a lock set without one. `locked_since` and `locked_by` are null on a
lock set before juice kept them, and `locked_by` is operator-only (§8); it is
`system` for a lock an overload shutdown set. All three are null when unlocked.

A machine that has moved outlets appears **once**, on its live outlet. Two
*online* outlets claiming one tag is a 409 `ambiguous_assignment` listing both —
fix the Kasa label rather than guessing.

### `GET /api/v2/floor-map` — where every game stands

The room as a grid, and every game's place in it: the hub's floor map
(`docs/app-v2/floor_map.md`). It includes FlipFix games juice has no outlet
for, which no other route mentions. It changes only when the layout is saved,
so read it once, and again when the stream sends a `floor_map` frame (§5)
with a `version` other than the one you hold. A save made while you weren't
listening sends you no frame, so read it again too on every `hello` and after
a gap in `seq`, though not on every other resync.

```json
{
  "columns": 6, "rows": 18,
  "places": [
    {"asset_id": "M0037", "column": 1, "row": 1,
     "name": "Duck Locker (Claw Machine)", "short_name": "Duck Locker"},
    {"asset_id": "M0025", "column": 1, "row": 2,
     "name": "The Sports Zone", "short_name": null}
  ],
  "version": "3f9a0c41d2b87e65",
  "unplaced": [
    {"asset_id": "M0011", "name": "The Incredible Hulk", "short_name": "Hulk"}
  ]
}
```

`column` and `row` count from 1, from the left and from the top; `places` is
in that reading order, one game per spot. `name` and `short_name` are
FlipFix's. Before juice has first reached FlipFix, a game on an outlet has
juice's own name and the rest have `null`; so can a game FlipFix no longer
knows. A game on an outlet but not placed is simply absent.

**Whether juice controls a game is not in this payload.** Join a place to the
machines (`GET /api/v2/machines`) by `asset_id`: a game there is a machine with
a status, which the stream's ticks keep current; one that isn't is a game juice
does not monitor. That changes whenever an outlet is relabelled. The stream
says nothing of it, so a client learns of it by reading the machines again,
as it does on every reconnect; it changes too rarely (a game moving) to need
more, and a flag in this payload, read once, would never learn of it at all.

`unplaced` is every FlipFix game with no place, by asset id, for an editor to
offer; it is empty before juice has first reached FlipFix. `version` names
this exact layout; a save carries it.

The same for every caller: where a game stands is not sensitive.

### `PUT /api/v2/floor-map` — save the layout

Operators only (`control_power`). The body is the **whole** layout, every
place, and the `version` of the read it was edited from:

```json
{"version": "3f9a0c41d2b87e65",
 "places": [{"asset_id": "M0037", "column": 1, "row": 1}, …]}
```

A game left out is taken off the map. The room's size is not the editor's to
change. The answer is **200 with the map** as a read now gives it, new
`version` included, and everyone on the stream is sent a `floor_map` frame
(§5). Refused, changing nothing:

- **409 `layout_changed`** when the layout now differs from the one `version`
  names: someone saved a change since that read. The current version is in
  `detail.version`. Read the map again; nothing is merged for you. A version
  names what the layout holds, not how often it was saved, so a save that
  left it as it was, or put it back as it was, doesn't count: nothing anyone
  saved would be undone.
- **400 `bad_request`** for a layout that cannot stand: two games on one spot,
  one game twice, a spot outside the room.
- **400 `unknown_machine`** for a game being placed that FlipFix doesn't know,
  or any game being placed before juice has reached FlipFix, with
  `detail.asset_ids`. A game already on the map may stay where it is (or
  move) whether FlipFix knows it or not.

---

## 5. The live stream

### `GET /api/v2/stream` — SSE

Every frame carries `seq` and `type`.

```text
data: {"seq":1,"type":"hello","epoch":"4efb68a9…","current_operation":null,"current_relabel":null,"infrastructure":[]}
data: {"seq":2,"type":"reading_tick","machines":[…]}
```

**`hello`** arrives first. `epoch` identifies the server process: a different
epoch on reconnect means sequence numbers restarted and you should full-resync.
It also carries `current_operation`, `current_relabel` (§6, "Outlets") and
`infrastructure` (§4's list of what juice can't reach) as they stand when you
join; all three are empty for anonymous subscribers.

**`reading_tick`** — one entry per machine:

```json
{"plug_id": 3, "asset_id": "M0003", "status": "playing", "activity": "playing",
 "activity_unknown_because": null, "status_since": "…",
 "relay": "on", "draw_watts": 220.0}
```

Join on `asset_id`. `plug_id` is present for operators only, like everywhere
else in v2 (§8) — an anonymous subscriber's ticks carry `asset_id` and no
`plug_id`.

**The cadence is not a clock.** A tick is published once per live frame from
the collector — ~1 Hz on a healthy floor, plus one the moment a command moves a
relay, plus one when the staleness sweep takes a device offline — and otherwise
not at all while the collector is disconnected or catching up on backfill. Do not infer anything from the gap between ticks — the 15 s heartbeat
below is the liveness signal, and a `seq` gap is the staleness signal.

**`command`** — see §6.

**`lock`** — a machine locked or unlocked, by anyone or by an overload
shutdown, with the same lock fields as the machine (§4). An unlock sends them
all null. Everyone receives it; `locked_by` is there for operators only.

```json
{"seq": 9, "type": "lock", "asset_id": "M0003", "lock_mode": "off",
 "lock_message": "Left flipper coil out",
 "locked_since": "2026-12-03T20:15:02+00:00", "locked_by": "dana@example.org"}
```

**`floor_map`** — the layout was saved (§4). It carries only the new
`version`: read `GET /api/v2/floor-map` again. Everyone receives it.

```json
{"seq": 12, "type": "floor_map", "version": "a81c55e07f3d2b90"}
```

**`strip`** — a strip was renamed (§7). It carries only its `device_id`:
read the strip again. Signed-in subscribers only.

```json
{"seq": 14, "type": "strip", "device_id": "8006B6174F…"}
```

**`assignments`** — a game was put on an outlet or taken off one, however it
happened: an outlet relabelled in the Kasa app, or by juice (§6, "Outlets"). It carries nothing:
read again whatever you show of the wiring (`/strips`, `/outlets`, and a
machine's `plug_id`, `strip` and `outlet`). Signed-in subscribers only. Sent
once per change of roster, and not when a roster changes no game.

```json
{"seq": 15, "type": "assignments"}
```

**`relabel`** — a game being put on an outlet or taken off one, or an outlet
with no game being named (`kind` `label`, with `asset_id` and `name` null)
(§6, "Outlets"), whole: as it starts, as each label is sent (which also shows the
one before it done), and as it ends. Replace what you hold by `relabel_id`.
Signed-in subscribers only, since it names who started it.

```json
{"seq": 16, "type": "relabel", "relabel": {"relabel_id": "9f2c…", "kind": "put",
 "state": "running", "asset_id": "M0003", "name": "Comet", "plug_id": 12,
 "shortened": false, "started_at": "…", "started_by": "dana@example.org",
 "writes": [
   {"plug_id": 4, "device_id": "8006…", "outlet": 1, "before": "Comet - M0003",
    "after": "Unused", "action": "unassign", "phase": "done", "error": null},
   {"plug_id": 12, "device_id": "8006…", "outlet": 3, "before": "Unused",
    "after": "Comet - M0003", "action": "assign", "phase": "pending", "error": null}]}}
```

**`resync_required`** — you fell behind and events were dropped. Refetch
`/api/v2/floor`.

**`infrastructure`** — the whole of §4's `infrastructure` list, each time it
changes: a strip goes quiet or comes back, the collector leaves, returns or
falls silent. Replace what you hold; an empty list means everything is
reachable. Juice looks once a second, so a change arrives within about a
second of being marked. Signed-in subscribers only, like `/floor`'s list.
With `hello`'s copy, a client can keep the list without ever reading `/floor`;
after a gap, it reads `GET /api/v2/infrastructure` again (§4).

**`calibration`** — a game's calibration session started, switched, stopped,
was cancelled or was discarded (§6, "Calibration"). It carries only the game:
read its calibration again. Signed-in subscribers only.

```json
{"seq": 17, "type": "calibration", "asset_id": "M0001"}
```

**Comment frames** (`: ping`) arrive every 15 s while idle. `EventSource`
ignores them; they exist so a proxy-killed connection stops looking merely quiet.

**Frames split.** A single event can arrive across two reads, mid-JSON, and one
read can carry several events. A non-`EventSource` client (a TUI, a script)
must buffer until the blank line that ends an event before parsing `data:` —
splitting on newlines as they arrive will hand JSON fragments to the parser.

### The client contract

```js
if (msg.type === "hello") {
  // Only `hello` carries `epoch`. Checking it on every frame compares
  // undefined against the known value on each reading tick and refetches
  // forever.
  if (knownEpoch && msg.epoch !== knownEpoch) refetchFloor();
  knownEpoch = msg.epoch;
  lastSeq = msg.seq;
  return;
}
if (msg.seq !== lastSeq + 1) refetchFloor();       // gap: events were dropped
if (msg.type === "resync_required") refetchFloor();
lastSeq = msg.seq;
```

Show a visible "stale" indicator while resyncing, and back off on repeated
resyncs — a client resyncing every second is what overflowed the queue.

Anonymous subscribers receive `hello`, `reading_tick`, `lock` (without
`locked_by`), `floor_map` and `resync_required` only. Command and operation
traffic names people, and so does a relabel; `infrastructure`, `strip` and
`assignments` are about the wiring, and `calibration` is an operator tool.

---

## 6. Writes and the command lifecycle

### `POST /api/v2/machines/{asset_id}/power` — body `{"on": true|false}`
### `POST /api/v2/machines/{asset_id}/reboot`

```json
202
{"command_id": "cb1643b4…", "kind": "turn_off",
 "expect": {"relay": "off"}, "timeout_ms": 23500,
 "stream": "/api/v2/stream",
 "terminal_phases": ["confirmed","failed","timed_out","refused","superseded"]}
```

Show *pending* immediately, then follow `command_id` on the stream:

```text
accepted → dispatching → retrying* → awaiting_relay → confirmed
                                                    ↘ failed | timed_out
```

`confirmed` is emitted only when a **fresh relay reading** matches `expect` —
never when the write returns. A reboot additionally requires evidence the cycle
happened (an observed off→on, or both legs acknowledged by the collector), so the pre-off
"on" cannot settle it prematurely.

`attempt` rises on retries; show "retrying, attempt 3" rather than an
unexplained spinner. `timeout_ms` is the server's, and a retry extends it — the
value on the latest event supersedes the one in the 202.

**Idempotency.** Repeating the *same* action while it is in flight returns the
**same `command_id`** with 202 and does not call the device again. A double-tap
is free.

**Conflicts.** An *opposing* action while a command is mid-dispatch returns
409 `command_in_flight` with the holder attached — render "Dana is rebooting
this. Watch?". Once the call has landed and it is merely `awaiting_relay`, an
opposing command is *allowed* and supersedes the first (which ends
`superseded`). That window is deliberately narrow so an operator can always cut
power to a machine that is smoking.

### Outlets

### `POST /api/v2/outlets/{plug_id}/power` — body `{"on": true|false}`

The same switch, addressed by outlet: for an outlet with no game on it (a
neon sign, a spare), and for one with a game. The answers, the command
lifecycle, idempotency and conflicts are the machine route's above; the
command's `plug_id` is this outlet.

- **An outlet with a game keeps the game's rules.** A lock refuses it (409
  `machine_locked`), and the command carries the game's `asset_id`, so the
  game's page and its Recent see it as if pressed there.
- **An outlet with no game** gives a command with `asset_id: null`, and a
  `power-events` row with `machine: null`.
- No reboot: an outlet with no game has nothing to reboot, and a game's
  outlet reboots through the game.
- Refusals: 400 `bad_request` (a `plug_id` that isn't a number, or `on` not a
  boolean), 404 `unknown_outlet`, 409 `not_controllable` (no tap connected,
  or an outlet tap does not report), `machine_locked`, `command_in_flight`.

### `PUT /api/v2/outlets/{plug_id}/game` — body `{"asset_id": "M0003"[, "replacing": "M0028"]}`
### `DELETE /api/v2/outlets/{plug_id}/game[?asset_id=M0003]`
### `GET /api/v2/outlets/{plug_id}/game/preview[?asset_id=M0003[&replacing=M0028]]`

Putting a game on an outlet, moving it there from wherever it is, and taking
a game off the floor. Both need `control_power`. The Kasa label is what
assigns a game, so these **write labels** through tap, and the assignment
follows from the label as it does when someone relabels in the Kasa app. The
client sends an outlet and an asset id; juice composes every label:

- **A game's label** is `<name> - <asset id>`: FlipFix's short name, else its
  name, without a leading "The" or anything in brackets (as the map's tiles
  show it), cut short, never the tag, to the 32 bytes an HS300 outlet keeps
  (`shortened` says it was), at the last whole word that fits. A name with a tag of its own in it is left out.
- **A freed outlet** is labelled `Unused`.
- **A move clears the old outlet first**, then labels the new one. If the
  second write fails the game is on no outlet, which is honest and fixed by
  trying again.

`PUT` puts the game on an outlet with no game; `DELETE` takes this outlet's
game off. Send `DELETE` the `asset_id` of the game you mean to free: if
another game has been put there since you looked, or none is there now, it
is refused (409 `outlet_changed`, with `detail.machine` naming the game there
now, if any) rather than freeing a game nobody confirmed. `PUT` with
`replacing` puts the game on an outlet that has one, the game named: its
label is overwritten in one write, so the outlet never reads `Unused` in
between. A different game there now is refused the same way (409
`outlet_changed`); an outlet with no game now is simply filled. Either answers **202** with `{"relabel": …}`, the `Relabel` the
`relabel` frame carries (§5): its `writes` in order, each `waiting`, then
`pending` with tap, then `done`, `failed` with an `error`, or `not_sent`
because one before it failed. The relabel's `state` is `running`, then `done`
or `failed`. On tap's ok juice applies the label itself, so `assignments`
follows each write without waiting for tap's roster. Nothing to do (the game
is already there; the outlet has no game) answers **200**
`{"ok": true, "already": true}`.

`preview` answers with what the same change would write now, and is refused
as it would be: with `asset_id`, putting that game here; without, taking this
outlet's game off. `{"writes": [...], "shortened": bool}`, each write without
`phase` or `error`; no writes is nothing to do. Show it before sending.

Refused before anything is written: 400 `bad_request` (no `asset_id`, or a
`replacing` that isn't an asset id), 400
`unknown_machine` (FlipFix doesn't know it), 404 `unknown_outlet`, 409
`outlet_taken` (another game is on it and no `replacing` was sent;
`detail.machine` says which: take it off first, or replace it), 409 `not_controllable` (no tap connected, or an outlet the change
writes can't be written now: its strip unreachable; `detail.plug_id`), 409
`relabel_in_flight` (one change runs at a time for the whole floor;
`detail.relabel` is the running one), 409 `command_in_flight` (a power
command holds an outlet the change writes).

Each write is a row in the audit log (§7): `assign` or `unassign`, with the
label written as `message`, and the relabel's id as `operation_id`, so a
move's two rows read as one.

### `PUT /api/v2/outlets/{plug_id}/label` — body `{"label": "East Neon"}`
### `GET /api/v2/outlets/{plug_id}/label/preview?label=East%20Neon`

Naming an outlet with no game: a sign, a display case, a power bar. Needs
`control_power`. The name is written as the outlet's Kasa label as typed,
trimmed; empty writes `Unused`. It is refused, not cut, when it is longer
than the 32 bytes an HS300 outlet keeps, and refused when it has an asset id
in it, which would put a game on the outlet (400 `bad_request` for both, the
message saying which). An outlet with a game is refused (409 `outlet_taken`,
`detail.machine`): its label is the game's. So is one whose label names a
game juice hasn't put on it yet, one FlipFix knows or, before FlipFix has
answered, any asset id: `outlet_taken` with no `detail.machine`, the message
saying to try again in a minute. It runs as the changes above do
and answers the same way: **202** `{"relabel": …}` with `kind` `label`, one
write with `action` `label`, and `asset_id` and `name` null; **200**
`{"ok": true, "already": true}` when the outlet is named so already. The
other refusals are those above. `preview` answers what it would write,
refused as it would be. Its audit row is a `label`, with the name as
`message` and no `machine`.

An outlet whose label changes but whose game does not sends no `assignments`
frame: read the strips again when a `relabel` ends.

### Locks

### `PUT /api/v2/machines/{asset_id}/lock` — body `{"mode": "on"|"off", "message": "…"}`
### `DELETE /api/v2/machines/{asset_id}/lock`

A lock pins a machine as it is: all on skips one locked off, all off one locked
on, power the other way is refused (`machine_locked`), and so is a reboot,
either way. Both answer **200 with the machine** (§4) as it now stands. There is
no command to follow: a lock moves no relay.

`mode` is the way the relay is *now*, as the client was shown it. If it isn't,
because someone switched it meanwhile, or juice has no current reading (the
machine is unreachable or has never been read), the lock is refused, 409
`relay_mismatch`, with `detail.relay` (`"on"`, `"off"` or `null`). To lock a
running machine off, turn it off, then lock it. A command in flight on the
machine is refused too (`command_in_flight`): the relay is about to move.

`message` is optional, at most 200 characters, trimmed; blank means none. It
is shown to **everyone** (§8). Locking a locked machine replaces its lock,
message, `locked_since` and `locked_by`.

`DELETE` unlocks whatever the relay, so a machine on a dead strip can be
unlocked; unlocking clears the message. Unlocking a machine that isn't locked
is a 200 that records nothing.

Each lock and unlock is a row in the audit log (§7), and a `lock` frame on the
stream (§5).

### Calibration

```text
GET    /api/v2/calibration                                   every game on the floor
GET    /api/v2/machines/{asset_id}/calibration               one game, with its recent segments
PUT    /api/v2/machines/{asset_id}/calibration/session       body {"label": "attract"|"playing"|"abandoned"}
POST   /api/v2/machines/{asset_id}/calibration/session/stop
DELETE /api/v2/machines/{asset_id}/calibration/session
```

Labelled data for juice's state detection (`docs/app-v2/calibration.md`):
someone says "this game is in attract / being played / abandoned, from now",
and juice keeps the readings that covered. It changes nothing about how a game
is classified today. All five need `control_power`, reads included.

A **session** is the one segment a game has running, at most one per game;
several games may run at once. It is the server's, and `started_at` is juice's
clock, so every device shows the same one: count a timer from it. `PUT` starts
one, or, if another label is running, ends that one **kept** and starts this
one at the same instant; putting the label already running is a 200 that
changes nothing. `POST …/stop` ends it kept; `DELETE` ends it **discarded**
(`cancelled`). Juice discards one itself when it has run for an hour
(`forgotten`) or its game has left the outlet it started on (`moved`). A
discarded segment stays in the list and counts for nothing.

Every write answers **200 with the game's calibration** as it now stands:

```json
{"asset_id": "M0001", "name": "Godzilla", "metered": true, "calibrated": true,
 "thresholds": {"abandoned_max_rsd": 2.5, "playing_min_rsd": 12.0},
 "seconds": {"attract": 600, "playing": 0, "abandoned": 0},
 "session": {"segment_id": 9, "label": "playing", "started_at": "…",
             "started_by": "dana@example.org"},
 "segments": [
   {"segment_id": 9, "label": "playing", "started_at": "…", "ended_at": null,
    "started_by": "dana@example.org", "seconds": 0, "measured": false, "discarded": null},
   {"segment_id": 8, "label": "attract", "started_at": "…", "ended_at": "…",
    "started_by": "dana@example.org", "seconds": 600, "measured": true, "discarded": null}
 ]}
```

`seconds` counts **kept** segments only. Once a segment's readings are copied
(`measured`, usually within a minute or two of its end; a tap outage can delay
it up to a day) it is the readings that drew power, so time with the relay off
or the strip unreachable does not count; until then it is the wall-clock length.
`thresholds` is the game's calibration today, in RSD % (how much its draw
wobbles); null when uncalibrated, and `abandoned_max_rsd` is null when the game
is never classified abandoned. `segments` is the 20 most recent, newest first.
`GET /api/v2/calibration` answers `{"machines": [...]}`, each with
`asset_id`, `name`, `metered`, `calibrated`, `seconds` and `session`, by name.

Refusals: 400 `bad_request` for any other label; 404 `unknown_machine` for a
game on no outlet; 409 `not_metered` to start on an outlet with no energy
meter; 409 `no_session` to stop or cancel with nothing running. Each change is a
`calibration` frame on the stream (§5).

### Bulk operations

```text
GET  /api/v2/operations/current               → {"operation": null}  (never a bare null)
GET  /api/v2/operations/preview?kind=all_on   → what a start would do now
POST /api/v2/operations                       → {"kind": "all_on"|"all_off",
                                                 "scope": {"device_id": "…"}}   → 202
POST /api/v2/operations/{id}/cancel
```

Omit `scope` entirely for a museum-wide operation. A present-but-not-an-object
`scope` is a 400 — a malformed scope must never become "the whole museum".

An operation, wherever it appears (`current`, the 202, a cancel, the 409
below, the stream's `hello` and `operation` frames), is one shape, by machine:

```json
{"operation_id": "9f2c…", "kind": "all_on", "state": "running",
 "started_at": "…", "started_by": "dana@theflip.museum",
 "targets":  [{"asset_id": null, "name": "Spare outlet"},
              {"asset_id": "M0006", "name": "Gorgar"},
              {"asset_id": "M0002", "name": "Comet"}],
 "current":  {"asset_id": "M0006", "name": "Gorgar"},
 "switched": [{"asset_id": null, "name": "Spare outlet"}],
 "failed":   [],
 "skipped":  [{"asset_id": "M0003", "name": "Blackout", "reason": "locked_off"}]}
```

`targets` is everything it will switch, in order: outlets with nothing on them
(`asset_id` null) all at once first, then machines one at a time, oldest
first. Progress is `switched` plus `failed` against `targets`. `switched` means
a reading showed the relay where it was asked, not just that the strip took
the command: each step's command (below) confirms it, and one that doesn't by
its deadline lands in `failed` with `"relay never confirmed"` (or `"switched by
another command meanwhile"`, when someone switched it from its page or an
overload shutdown did, mid-run). Those waits run
beside the later steps, and the operation ends only once every one has
settled, so a finished operation's `switched` and `failed` are the whole
story; a stopped one stays `running` until then too, so nothing else can start
while its relays are still moving. `state` is `running`, `complete` or
`cancelled`.

**Skipped, not failed.** A machine is left alone, and listed in `skipped` with
its `reason`, when it is `already_on` (on an all-on) or `already_off` (on an all-off), `locked_on` (on an
all-off) or `locked_off` (on an all-on), `playing` (on an all-off, so nobody's
game is interrupted), or has `no_reading` (on an all-off: not known to be on).

**Preview.** `GET /operations/preview?kind=` answers `{kind, targets,
skipped}` by the same rules a start applies, museum-wide, so a confirmation
can say exactly what will happen: "Turns on 29 machines, one at a time,
oldest first. Skips 2 locked off." It changes nothing, and the floor can change
between it and the start.

One operation runs at a time (the building is one power domain and the
inter-step stagger limits inrush). A second returns 409
`operation_in_progress` with the running operation as `detail.operation`,
enough to render "Dana started All On — 12 of 31. [Watch] [Cancel]".

**On the stream,** signed-in subscribers get an `operation` frame with the
whole operation when it starts, after each step, and when it ends (`state`
`complete` or `cancelled`); `hello.current_operation` is the running one, or
null. Bulk steps mint commands too, correlated by `operation_id`.

---

## 7. Collections and metrics

```text
GET /api/v2/outlets              GET /api/v2/outlets/{plug_id}
GET /api/v2/strips               GET /api/v2/strips/{device_id}
PUT /api/v2/strips/{device_id}/name
GET /api/v2/circuits
GET /api/v2/power-events         ?before=<event_id>&limit=<1..200>&asset_id=…&since=…&until=…
```

All signed in only; the schema types them (`Outlet`, `Strip`).

Outlets carry the same status vocabulary as machines, without `activity` (an
outlet has no game to classify, so its status is `off`, `no_draw`, `powered`
or `unreachable`), plus `alias`, the Kasa label that puts a game on it, and
`machine`, which is `null` when no game is on it. `outlet` is its place on the
strip, 1–6, and `null` on a plug with one outlet.

```json
{"plug_id": 7, "alias": "Comet - M0021", "status": "powered", "relay": "on",
 "draw_watts": 131.0, "status_since": "…", "has_emeter": true,
 "machine": {"asset_id": "M0021", "name": "Comet"},
 "device_id": "8006…", "outlet": 3}
```

Strips carry `outlets`, `draw_watts` and `unmeasured_outlets` — a strip with an
unmetered outlet does not report a total that silently omits it. `name` is
juice's name for the strip, else what the Kasa app calls it, else what is on a
plug with one outlet, else a short device id, so it is never empty; `named`
says whether it is one of the first two. `kasa_name` is what the Kasa app calls
it, as tap reports it, and `null` until tap has. `status` is `reachable` or
`unreachable`, with `since` when unreachable. `sort_order` is the old pages'
manual order; `/strips` lists by it, but a client may place strips another way.

```json
{"device_id": "8006…", "name": "Double row, back half", "named": true,
 "kasa_name": "Power Strip_98E1", "status": "reachable", "since": null,
 "circuit_id": 2, "sort_order": 7, "draw_watts": 875.0,
 "unmeasured_outlets": 0, "outlets": […]}
```

**`PUT /api/v2/strips/{device_id}/name`** — body `{"name": "…"}`, needs
`control_power`. juice's name for the strip, at most 100 characters once the
whitespace around it is trimmed; an empty name clears juice's, and the strip
goes back to its Kasa name. Answers 200 with the strip as it now stands, and
sends `strip` on the stream. 404 `unknown_strip`; 400 `bad_request` for a body
that isn't `{"name": text}` or a name too long. The Kasa app's own name is
never changed.

`power-events` is the audit log: `event_id`, `ts`, `action`, `source`, `result`
(`ok`/`error`/`refused`), `actor`, `error`, `operation_id`, `machine`, and for
an `action` of `lock`, `lock_mode` and `message` (null on every other row;
`unlock` rows carry neither). A `label` row is an outlet with no game
named, the name as `message`. An `assign` or `unassign` row (a label juice
wrote, §6 "Outlets") carries the label written as `message`, its relabel's
id as `operation_id`, and the relabel's game as `machine`, whatever the
outlet held at the time: an `assign` that failed left it holding nothing, and
the game's history still shows it. `asset_id` accepts any game FlipFix knows,
on an outlet or not. A lock's `source` is `individual`, or `overload`
for the lock an overload shutdown sets. A `source` of `fuse` or `stuck_load` is
a detector on trial: its rows are a `turn_off` with a `result` of `shadow`,
**nothing was turned off**, and `error` says what it noticed. It sends no stream
frame; Discord is how people hear at once.
`since` and `until` (ISO 8601 times with their offset) keep the events at or
after one and before the other: a graph's stretch of time.
Cursor-paginate on `next_before`; when it is `null` you have reached the end.
An oversized `limit` is a 400, never a silent clamp. `asset_id` filters by
machine, not by its current outlet: the events on whichever outlet it was on at
the time, so a machine moved onto an outlet doesn't inherit what was done to the
one before it. `machine` is the machine on the outlet at the time, or `null`.

### Power history — what the graphs draw

```text
GET /api/v2/machines/{asset_id}/power   ?start=…&end=…&step=<seconds>   anyone
GET /api/v2/strips/{device_id}/power    ?start=…&end=…&step=<seconds>   signed in
```

`start` and `end` are ISO 8601 times with their offset (`…Z`). `step` is the
bucket size, one of 1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600,
7200, 10800, 21600, 43200 or 86400 seconds, and at most 6000 buckets may be
asked for, counted from where the first one begins and with a part of one
counting: a 400 otherwise, never a clamp. Buckets are counted from midnight
Chicago standard time, so a day's bucket is a day at the museum (1 AM to 1 AM
in summer, when it is shut).

The answer says where its buckets are: bucket `i` begins `start + i * step`,
where `start` is the one asked for moved back to a bucket's start, to the
whole second. Nothing from before 1 July 2026 is counted, since none of it can
be trusted, though the first bucket can begin before it (a day's begins at
6 AM UTC). The arrays stop at
the bucket `now` is in. `detailed_from` is where minute detail begins: before
it, buckets of an hour or more come from hourly totals, without a status, and
shorter ones are empty.

```json
{"asset_id": "M0021", "start": "2026-12-20T18:00:00+00:00", "step": 60,
 "now": "2026-12-20T18:03:12+00:00", "detailed_from": "2026-09-20T21:25:00+00:00",
 "avg_watts": [131.2, 129.8, 180.4, 175.0],
 "peak_watts": [140.0, 133.1, 260.7, 249.9],
 "status": ["attract", "attract", "playing", "playing"]}
```

A game's history follows it between outlets. A stored minute or hour belongs
to the game whose time its middle falls in, so a move mid-minute gives that
minute to whichever game had most of it; raw readings belong to the game whose
time they fall in. `status` is what most of the
bucket was, in the status vocabulary (§3); for half a day or more, what most of
its time *on* was, so a day of attract and a night off reads `attract`.
`unreachable` is a bucket with no reading while the game was on an outlet, and
`null` one with nothing to say. Nothing in it names an outlet or a person, so
visitors get it whole.

A strip's answer has `device_id` and `outlets`, each with `plug_id`, `outlet`,
`alias`, `machine` (the game on it now, or `null`), `avg_watts` and
`peak_watts`, whatever game each outlet had. No statuses.

Under a minute, the buckets come from raw readings, kept 90 days, and a reading
stands for up to 90 s until the next, but not past its game's leaving: the old
collector wrote an idle outlet about once a minute. A minute or more comes from
a table of minutes kept for good; a bucket of an hour or more reaching back
before them takes the hours it can't get from them from hourly totals, each
weighed as sixty minutes. 503 `busy` when too many graphs are being drawn at once: try again.

### Metrics — one window convention

```text
GET /api/v2/metrics/energy        per machine, kWh, with daily breakdown
GET /api/v2/metrics/play-hours    per machine, plus measurable/unmeasurable counts
GET /api/v2/metrics/utilization   dense date × hour grid
GET /api/v2/metrics/cost          operator-only
GET /api/v2/metrics/peaks         ?by=circuit|strip
```

All take **the same window**:

```text
?window=30d          also 7d, 2w, 24h (hours must be a multiple of 24)
?from=2026-08-01&to=2026-08-31
```

Half-open `[from, to)`, anchored on local **America/Chicago** days, because
"Saturday" means the Saturday a human in the museum recognises. Windows over 365
days are a **400, not a clamp**. Sub-day hour windows are a 400 — everything is
day-anchored, so `1h` cannot be honoured and silently widening it would return
more than you asked for.

Every response echoes what it resolved to:

```json
"window": {"spec": "7d", "from": "2026-08-26", "to": "2026-09-02",
           "tz": "America/Chicago", "grain": "day", "days": 7, "hours": 168}
```

Use `hours` rather than `days * 24`: a local day is 23 or 25 hours twice a year.

`utilization` is dense — every day in the window × 24 hours, each cell carrying
`measured`. A `false` cell means no data, which is different from zero play.

`play-hours` reports `measurable_machines` and `unmeasurable_machines`. An
uncalibrated machine has no *measurable* play, which is not the same as zero;
without the counts a short list reads as the whole floor.

---

## 8. Auth and redaction

Three browser audiences, plus one machine principal:

| | sees |
|---|---|
| **anonymous** | the floor, machines, usage metrics, the stream's reading ticks |
| **authenticated** | all reads, including wiring, the audit log and cost |
| **`control_power`** | all of the above, plus every write |
| **service** | none of the above — a shared bearer token, for `/api/v2/ingest` only |

**`GET /api/v2/me`** says which of the three a caller is, in this table's words:

```json
{"audience": "control_power", "capabilities": ["control_power"],
 "name": "…", "email": "…"}
```

Anonymous callers get `{"audience": "anonymous", "capabilities": []}` with a
200, not a 401 — "anonymous" is the answer, not a refusal — and no `name` or
`email`. Ask this first, rather than inferring the audience from whether
`plug_id` came back on some other read.

Anonymous callers are not rejected from public-readable endpoints — they receive
the same object with operator-only keys **absent**: `plug_id`, `device_id`,
`strip`, `outlet`, `calibration`, `locked_by`, and any `actor`. Write endpoints
and operator-only reads return 401. A lock's `lock_message` is deliberately
public: it is the floor's answer to "why is this one off?".

This is deliberate and long-standing: the museum wants a logged-out page showing
what's on the floor. See `user_needs.md` §1.D. Note the redaction removes
top-level keys, and nested objects redact themselves — `pending_command` drops
its `actor` for anonymous callers.

Sessions are 30-day cookies. Expiry is absolute, not rolling. A lost session
should be **loud and one-tap recoverable**: the old UI's worst bug was that
losing one silently downgraded the page to read-only, so buttons appeared to do
nothing.

`/login` and `/logout` take an optional `next`, a path on this origin to return
to afterwards (`/login?next=/m/M0021`). Anything that is not a plain
absolute path (`//host`, a scheme, a backslash, a control character) is ignored
and the redirect goes to `/`.

**There is no non-browser path to a session.** Against real OAuth, `/login` is a
PKCE redirect into FlipFix; a script or a TUI cannot complete it. Read-only
clients can use the anonymous view; anything more needs a session cookie copied
out of a logged-in browser.

The one exception is machine-to-machine, and it is deliberately narrow.
`GET /api/v2/ingest` — the WebSocket the `tap` LAN collector streams readings
into — authenticates with `Authorization: Bearer <JUICE_INGEST_TOKEN>`, checked
in the auth middleware before any session lookup. A logged-in operator session
does **not** open it, and an unset token leaves the route unregistered rather
than merely refusing. Its frame protocol is not documented here because it has
exactly one client and its own normative spec: see the module docstring of
`tap/wire.py`, which juice mirrors in `juice/api/v2/tap_wire.py`. Its `live`
frame is what drives §5's `reading_tick`: readings land at the collector's
1 Hz and the tick is published on every frame, plus one within
`LIVE_PUBLISH_INTERVAL_S` (0.25 s) of a command moving a relay — tap sends
that frame at once. (The cloud recorder this replaced ticked every 6–9 s.)

### `GET` / `PUT /api/v2/fuse-limits` — for the command line

What the detectors on trial take as normal for each machine
(`juice/fuse_watch.py`). Service routes like the collectors': the same bearer
token, absent without one, and no browser session reaches them. `juice
fuse-limits` is the client. Both answer

    {"watching": true,
     "limits": [{"asset_id": "M0005", "play_w": 134.0, "margin": 1.15, "limit_w": 154.1,
                 "idle_w": 44.0, "steady_w": null, "set_at": "…Z", "note": null}],
     "uncovered": [{"asset_id": "M0037", "name": "Duck Locker"}]}

`limit_w` is worked out: `play_w` × `margin`, at least 40. A PUT sends
`{"limits": [{asset_id, play_w, margin, idle_w, steady_w}], "note": "…"}`: the
machines it names get new limits at once, all or (400) none; the rest keep
theirs. `uncovered` are games on the floor with no limits, which are not watched.

---

## 9. Building the client — a suggested order

1. `GET /api/v2/me` to label the UI and decide whether to offer a login; then
   `GET /api/v2/floor`, render `counts`, `problems`, `groups`. That is J3, the
   single largest piece of the interface.
2. Subscribe to `/api/v2/stream`; apply `reading_tick`, handle gaps by
   refetching floor. Delete any polling you were tempted to add.
3. Power and reboot with the 202 → command → `confirmed` cycle, including
   `retrying` and the conflict 409.
4. All-on / all-off with progress and explained skips. That is J1 and J2, ~90%
   of real usage.
5. Machine detail: `/machines/{asset_id}` plus `power-events?asset_id=…`, which
   answers both "who turned this off?" and "what has my colleague tried?".
6. Metrics.

Test against the seeded fixture, which has real problems in it:

```shell
uv run python -m tests.e2e.serve --port 8150 --interactive --with-problems
```

That gives ~31 machines with `no_draw`, `abandoned` and `unreachable` states
present and durations backdated, so the Problems section has something to
render. Without `--with-problems` the fixture is uniformly healthy and any
assertion about problems passes vacuously.
