# Outlet assignment

`TODO.md` item 5: a way to move a game from one outlet to another, take a game
off the museum floor, and put a game on an open outlet. This records the
research and a prototype from December 2026, so the plan for building it starts
here.

## Decided (December 2026)

1. **The app writes the Kasa label**, through tap, in the form every
   assigned outlet already has: `<short name> - <asset id>`.
2. **Anyone who can control power** may do it (`control_power`). If that
   causes problems, it gets a capability of its own.
3. **Taking a game off the floor** frees its outlet (labelled `Unused`) and
   offers to take it off the floor map too, ticked by default.
4. **Strips come first.** Before the assignment actions, the app gets strips
   as a concept of their own: a button beside Home and Games (Outlets), a list of
   strips, and a strip's page with its outlets. Moving, freeing and filling
   outlets then live on the strip's page. See "Strips" below.

The prototype is a throwaway page at
https://claude.ai/artifact/DLqE4woYPUuixtwL2VoxDv (private to its owner). It
uses the outlets and labels from the 2026-09-30 backup; relay and draw are
made up, and it can pretend a label write fails or a strip is unreachable.

## What is in the way

The documents disagree, and this item has to settle it (IA §8 gap 2):

- `docs/app-v2/README.md`: administrators, maintainers and front desk "will
  adjust outlet assignments".
- `domain_model.md` §2 and `user_needs.md` J7: "there is no manual
  assignment UI, by design". The Kasa outlet label (`Star Trip - M0009`) is the
  only thing that assigns a game: tap reads it, sends it in its `devices`
  frame, and `apply_devices` (`juice/collector_tap.py`) assigns the game whose
  asset tag it contains. The UI should "guide and verify the relabel, not offer
  a competing manual mapping".

## Recommendation: the app rewrites the Kasa label

Both can hold. The app's buttons don't keep an assignment of their own in
juice; they **write the outlet's Kasa label** through tap, and the assignment
follows from the label exactly as it does today when someone relabels in the
Kasa app. One source of truth, still the label, and the Kasa app always agrees
with juice.

The alternatives, and why not:

- **An assignment kept in juice, overriding the label.** Two sources that can
  disagree, a precedence rule, and the minute-cadence reconciliation from the
  store's aliases (`housekeeping_loop`) would have to learn to leave it
  alone. The Kasa app would show a label juice ignores. This is the competing
  mapping J7 warns about.
- **Guide only:** the app shows the label to type and checks the result. No
  change to tap, but the person switches to the Kasa app on a phone, types an
  asset tag by hand, and comes back. It doesn't meet "a way to manage".

### Is it possible

Yes, with a small change on each side.

- **The strips accept it.** Every device in `deploy/tap/bumper.toml` is
  `family = "iot"` (HS300 strips and EP10 plugs). An IOT outlet's label is
  written with `system.set_dev_alias` and the same `context.child_ids` tap
  already sends for the relay (`tap/kasa_iot.py` `set_relay`); python-kasa's
  `IotDevice.set_alias` is the same call. SMART devices would use
  `set_device_info` with a base64 `nickname` through `control_child`; none are
  deployed.
- **tap** gains one command kind, `set_alias {device_id, child_id, alias}`,
  beside `turn_on`/`turn_off` (`tap/wire.py`, `Uplink`'s command handler),
  followed by a roster refresh so the next `devices` frame carries the new
  label. The label stays an opaque string to tap: juice composes it, so tap
  still knows nothing of games or asset tags (`tap/__init__.py`).
- **juice** gains a write route, an operator action recorded in
  `power_events` like a lock, which sends the command through `TapControl`
  and is confirmed when the `devices` frame shows the new label, the way a
  power command is confirmed by the next reading.

### What it would be like

From the prototype:

- **A screen of its own under the gear menu, "Outlets"**, beside the floor
  map editor: every strip in its floor order, its six outlets, and what is on
  each. A game shows its name, relay and draw; an open outlet says "Open", or
  what it is labelled when the label means something ("West Neon", "Godzilla
  Display Case"). Single plugs are listed together at the end.
- **Tap a game**: Move to another outlet (a list of open outlets by strip), or
  Take off the floor.
- **Tap an open outlet**: every FlipFix game, with a search; choosing one
  already on an outlet moves it there. This is the floor map editor's empty-spot
  rule, so there is one way to think about both screens.
- **Every change is shown before it is sent** as the labels it writes,
  before → after (`Unused` → `Star Trip - M0009`). Then pending → done or
  failed, like a power command.
- **Taking a game off the floor** writes `Unused` to its outlet, and offers to
  take it off the floor map as well, ticked by default.
- **Warnings, not refusals**: the game is on and drawing ("turn it off before
  you unplug it"); the open outlet has a meaningful label that will be
  replaced, or something on it is drawing; the strip can't be reached (the
  button is disabled). The app can't see the cable, so it says "plug it in
  there as well".
- **A game on two outlets** (Star Trip in the backup: the tile wall row and a
  single plug) is a data error, fixed by hand in the Kasa app (decided
  December 2026). The app does not go out of its way for it: no flag and no
  "Choose one". The game's own routes still answer 409
  `ambiguous_assignment`.

### Rules the server keeps

- **Clear the old outlet first, then label the new one.** If the second write
  fails the game is on no outlet, which is honest and fixed by trying again;
  the other order leaves it on two, which juice refuses as ambiguous.
- **The label is `<short name> - <asset id>`**, the convention every
  assigned outlet already follows, with the name cut short, never the tag,
  when it is too long. The longest label today is 27 characters
  (`The Incredible Hulk - M0011`); the HS300 keeps 32 (measured on a spare
  outlet in December 2026: 33 is refused with err_code -41, "string is too
  long").
- **A freed outlet is labelled `Unused`**, the word most spare outlets already
  carry.
- Juice composes every label; the app sends an asset id and an outlet, never
  free text, so a typo can't assign the wrong game.

## Strips (the Outlets spoke)

The spoke was first called Strips; in December 2026 it became **Outlets**,
at `/outlets` and `/outlets/:device_id`, since what staff come to it for is
what is on each outlet. A strip is still a strip, and the API keeps
`/api/v2/strips`.

A second prototype, https://claude.ai/artifact/QN45E5NosJ9d6t3q67CkQV
(private to its owner), the app's shell with strips added. Agreed in
December 2026:

- **Outlets is a spoke in the bottom bar**, after Home and Games, at `/outlets`,
  for anyone signed in. A visitor's bar keeps two buttons: strips are wiring,
  which the app hides from visitors, and `GET /api/v2/strips` is signed-in
  only. This moves strips out from under Power & cost → Circuits (IA §2,
  depth 3–4) to depth 1; the IA changes with it.
- **The list** (`/outlets`) opens with **the floor map**, as on the hub,
  with each strip drawn as a line joining its games in outlet order. Tapping a
  game opens its strip; pointing at a strip's row darkens its games. Then
  every strip, then the single plugs ("Plugs of their own"), named by what is
  on them. Each row: a small map of the room with that strip's games dark;
  the name; "4 games · 2 open · 612 W"; and six small squares, one per
  outlet in order, coloured by status, dashed where there is no game. An
  unreachable strip is grey and says since when. A game on two outlets is
  flagged above the list.
- **No order to keep.** The list runs from the top of the map down, by each
  strip's first game (row, then column), so it follows the room and changes
  when games move. A strip with no game on the map has no place on it and
  goes last in the list, where scrolling finds it (decided December 2026). The `strips`
  table's `sort_order` is no longer needed for this screen.
- **A strip** (`/outlets/:device_id`): its name, which can be **renamed**
  there (juice's name, in the `strips` table); its status, draw and circuit;
  and **its name in the Kasa app** ("Power Strip_98E1"), which is what someone
  holding the Kasa app sees. Then its outlets 1–6, each with its number on a square in the status colour, the
  game's name (or "Open", or what the label says when it isn't a spare), the
  status and the draw. Under them, **where it is**: the floor map with this
  strip's games dark and numbered by outlet, joined by its line, the rest
  faded; tapping another game goes to that game's strip.
- **Tap an outlet**: a sheet. For a game: its name (to its page), status,
  On / Off / Reboot as on the game's page, then "This outlet": the Kasa label,
  Move to another outlet, Take off the floor. For an open outlet: status, On /
  Off (a neon sign is switched like a game), the label, and Put a game on this
  outlet. The move, put and take-off flows are the first prototype's.
- `GET /api/v2/strips` already has what the list and a strip's page show:
  name, reachable since, circuit, draw, unmeasured outlets, and every outlet
  with its label (`alias`), status and machine. Not every v2 route is typed
  yet (`api_v2.schema.json`); strips would need to be before the app uses it.

## Open questions

- **The strip's Kasa name** is the device alias tap already sends
  (`device_alias` in the `devices` frame, held in `state.strip_aliases`).
  `GET /api/v2/strips` uses it only as the fallback for `name` when juice has
  none, so it needs a field of its own. The prototype's are examples
  except the double row's back half.
- **FlipFix's location.** FlipFix keeps one ("Workshop", "Storage"); juice
  could set it when a game comes off the floor, but that is FlipFix's to own.
- **Relabelling an outlet that isn't a game's**, e.g. naming a spare
  "West Neon". Built as step 8, below.
- **History.** A move closes the old assignment and opens the new one, so
  past readings stay with the game that was plugged in at the time. Calibration
  and the overload baseline are per game and follow it; the overload window
  is per outlet and resets, as it does today (`_assign`).
- The prototype's notion of a strip that can't be reached is per strip; tap
  parks a strip that refuses its control port, and a label write to it would
  fail the same way a power command does.

## The build plan

Seven pull requests, in this order. Each is a slice in `app/CLAUDE.md`'s sense
(plan, test first, check, independent review, a person on a phone), and the
server always lands before the screen that uses it. Steps 1–2 give staff
strips with nothing changed about assignment; 3–4 switch any outlet on and
off, game or not; 5–7 add the label writes.

### 1. Server: strips, typed and named

- **Type the reads.** `Strip` and `Outlet` in `juice/api/v2/wire.py`, built
  in `collections.py` the way `floor_map.py` builds its own; `GET
  /api/v2/strips`, `/strips/{device_id}`, `/outlets` and `/outlets/{plug_id}`
  in `RESPONSES`; regenerate `api_v2.schema.json`. They are signed-in only,
  so they get their own strictly decoded, logged-in test beside the audit
  log's in `tests/test_api_v2_schema.py`, not a place in `_PATHS`.
- **The Kasa name.** A strip gains `kasa_name` (`state.strip_aliases`, which
  tap sends as `device_alias` right after it connects; `null` until it has).
  `name` stays as it is: juice's name, else the Kasa name, else what is on a
  single plug.
- **Rename.** `PUT /api/v2/strips/{device_id}/name` `{name}`,
  `@access(Access.CONTROL)`, through `store.set_strip_name` as v1's
  `handle_strip_name` does (at most 100 characters; empty clears juice's
  name and falls back to the Kasa name). 404 `unknown_strip`, 400
  `bad_request`. Answers with the `Strip`. No `power_events` row, as a floor
  map save has none; a log line.
- **Two stream frames**, both new in `StreamFrame` and `V2_EVENT_TYPES`,
  signed-in only (wiring), each a hint to re-read:
  - `strip` `{device_id}` on a rename: v1's `strip_name_change` projected,
    as `lock_change` is.
  - `assignments` `{}` whenever `apply_devices` changes any outlet's game.
    Today nothing says so: a relabel in the Kasa app reaches the app only on
    its next resync, and a game's `strip` and `outlet` go stale until then.
- `sort_order` stays in the payload for v1; the app ignores it.
- `api_v2.md` §4, §5 and §7.

### 2. App: the Outlets spoke, read-only, and rename

The agreed design ("Strips" above), without moving, freeing or filling.

- **Routes** `/outlets` and `/outlets/:deviceId` (`src/routes.tsx`), screens
  `Outlets.tsx` and `Strip.tsx`. NavBar gains Outlets for a signed-in session
  (it reads `useSession()`, lit under `/outlets/*`); a visitor's bar keeps two.
  A visitor who opens the address sees "Sign in to see the outlets", as the
  editor does.
- **Data.** `useStrips()` / `useStrip(id)` over TanStack Query, re-read on
  the stream's `strip` and `assignments` frames and on every resync
  (`useFloorStream`'s list gains `['strips']`). A game's status and draw come
  from the floor store by asset id (`useGameNow`), so they move with the
  hub's tiles. An outlet with no game gets no ticks (they are per game), so
  its status comes from the read, re-read every 15 s while the screen is open
  (a `refetchInterval`, not an effect on live data).
- **Domain** (`src/domain/strips.ts`, tested): a strip's place (its first game
  from the top of the map, then the left; none sorts last), the strips in
  floor order, which strip a game is on, a strip's line (its placed games in
  outlet order), its summary ("4 games · 2 open · 612 W"), and what an open
  outlet's label says (a spare's, or something else on it).
- **Components.** `StripsMap`: the hub's room drawn with `rowSizes`,
  `useTileRoom` and `FittedName`, as `EditorMap` shares them, tiles neutral
  (colour on this screen carries status only in the outlet squares and rows),
  one strip's games dark and numbered by outlet, and an SVG line per strip
  from the tiles' centres. `StripThumb` (the room in 30 × 72 px) and
  `OutletSquares` for the list's rows.
- **The outlet sheet**, for an outlet with a game: the hub sheet's body,
  taken out of `GameSheet` into a component that takes a `Game`, so the
  same status, lock note and `GameActions` appear. An open outlet's sheet
  shows its status and label; its On and Off come in step 4, the label
  actions in step 7.
- **Rename**: a sheet with one field; refusals shown as `whyNotSaved` shows
  them.
- Tests: Playwright first (list, map line, tap a game → its strip, rename,
  signed out, a strip unreachable from `--with-problems`), Vitest for
  `strips.ts` and the screens, axe; both addresses in `words.spec.ts` and the
  screenshots; a Strips section in `/_states`. The fixture's strips are
  named "Row 1"–"Row 8" and carry no Kasa name, which tests the `null` case;
  `seed.py` gives some of them one.
- Docs: IA §2 (strips at depth 1, `/outlets/:device_id` replacing
  `/power/strips/:device_id`) and §3 item 1's bar.
- **Built (December 2026), with what it left out:** the
  strip's circuit, since a strip carries only its id and nothing to call it;
  and a draw total that moves with the rows (it is the strip as last read,
  every 15 s, while the rows' games are live). The strip's page reads the
  same `GET /api/v2/strips` as the list, not `/strips/{device_id}`, so the two
  never disagree.

### 3. Server: switching any outlet

Juice can already switch an outlet with no game: the bulk operations do
("Spare outlet" in all on and all off), the command registry is keyed by
outlet (`CommandRegistry`, `plug_id`, with `asset_id` null), and the
stream's `command` frames already carry `plug_id`. What is missing is a
route.

- `POST /api/v2/outlets/{plug_id}/power` `{on}`, `@access(Access.CONTROL)`:
  the machine route's checks and lifecycle by outlet (`writes.handle_power`'s
  `_precheck` and `_delegate`, resolved by `plug_id` instead of asset id).
  202 `CommandAccepted` / 200 `AlreadyThere`; 404 `unknown_outlet`; 409
  `not_controllable`, `command_in_flight`. No reboot: an outlet with no game
  has nothing to reboot, and a game's outlet reboots through the game.
- **An outlet with a game is the same switch.** The route works on it too and
  keeps the game's rules: refused while the game is locked (409 `machine_locked`),
  and the command carries the game's `asset_id`, so the game's page, the hub
  and its Recent see it as if pressed there. One switch, two ways to reach it.
- The audit row names the outlet when there is no game; `power-events` rows
  for an outlet with no game have `machine: null`, as all on and all off's
  already do.
- `api_v2.md` §6: "Outlets", beside "Power".
- **Built (December 2026).** A double tap answers 202 with the same
  `command_id`, as the game's route does, not 200. Switching by outlet does
  not check for a game on two outlets, which is a data error.

### 4. App: On and Off for an outlet with no game

- The open outlet's sheet gets **On** and **Off**, with the same pending →
  confirmed / failed / refused as a game's, and its refusals' text.
- **The floor store keys commands by game today** (`takeCommand` drops a
  frame with no `asset_id`). It gains the outlet's commands, keyed by
  `plug_id`, beside the game's, and the domain's command lifecycle
  (`src/domain/commands.ts`) takes either key, so there is still one
  lifecycle, not two.
- An outlet with no game gets no ticks, so its status after a command comes
  from re-reading the strip when the command ends (`confirmed` or `failed`),
  as well as from the 15 s re-read.
- An outlet with a game keeps the game's buttons (`GameActions`), which go
  through the game's route; the app has no reason to use the outlet route
  for it.
- Tests: Playwright against `--interactive` (its `_FakePlug` switches any
  outlet), Vitest for the store and the lifecycle by outlet, the states
  gallery's open-outlet sheet in each phase.
- **Built (December 2026).** A command is filed under its game's asset tag,
  or under its outlet (`outletKey`) when there is none (`commandKey` in
  `src/domain/commands.ts`), so the store, its timers and the command lines
  are the game's. The outlet's command is the one heard on the stream, with
  no read to set against it (an `Outlet` carries no pending command), so one
  whose end was missed shows as lost rather than being corrected by a
  re-read. The strips are re-read when it ends (`outletCommandEnded`).
  A known edge: an open outlet relabelled to a game while its sheet is open
  and Off is pressed files the 202 under the outlet and the stream's frames
  under the game, so that line ends as lost. The relabel's `assignments`
  frame re-reads the strips and the sheet becomes the game's, with its own
  buttons, so nobody is left looking at it.

### 5. tap: writing a label

- `set_alias` beside `turn_on`/`turn_off` in `tap/wire.py`'s `command`, with
  an `alias` field. `PowerDevice.set_alias(child_id, alias)` in
  `tap/device.py`, `kasa_iot.py` (`system.set_dev_alias` with
  `context.child_ids`, as `set_relay` has it) and `kasa_smart.py`
  (`set_device_info` with a base64 `nickname`, for completeness; none are
  deployed), and `FakeDevice`. On success it patches the cached roster (a
  `note_alias` like `note_relay`), so the next sweep cannot put the old label
  back.
- **The new label reaches juice at once**, not on the 60 s roster check: a
  `Buffer` method upserts the outlet's row in its devices table, and an event
  wakes `Uplink._devices`, which re-sends the roster. Today a label written
  in the Kasa app takes 1–61 s.
- `tap alias HOST:CHILD_ID "text"` in `tap/cli.py`, beside `tap relay`.
- Tests in `tests/tap/` (`test_kasa_adapters.py`, `test_uplink.py`,
  `test_poller.py`), and `test_isolation.py` stays green: the label is
  still an opaque string to tap.
- **Then, by hand on bumper:** `tap alias` on a spare outlet to find the
  HS300's longest label, and `tap probe` to read it back. That figure goes in
  juice as `LABEL_MAX`.
- **Deploy tap before juice's step 6.** Either order is safe: an old tap
  answers `set_alias` with "unknown command kind", which juice reports at
  once as a failure; a new tap is never sent one by an old juice.

### 6. Server: moving, freeing and filling outlets

- **Routes**, `@access(Access.CONTROL)`:
  - `PUT /api/v2/outlets/{plug_id}/game` `{asset_id}`: put a game on this
    outlet, moving it from wherever it is.
  - `DELETE /api/v2/outlets/{plug_id}/game`: take the game off the floor,
    labelling the outlet `Unused`.
  - Taking the game off the floor map too is the app's second call, the
    existing `PUT /api/v2/floor-map`; the two stay separate.
- **`juice/outlet_labels.py`** (pure, tested): the label for a game
  (`<short name> - <asset id>`, FlipFix's `short_name` with "The" and
  brackets dropped as tiles drop them, cut in the name, never the tag, to
  `LABEL_MAX`), and the writes a change makes, the old outlets cleared first.
- **The writes run in the background**, one change at a time for the whole
  floor: two strips' worst cases (23.5 s each) don't fit a request. The route
  answers 202 with the change and its writes, and a `relabel` stream frame
  reports each step and the end: `pending`, then `done` or `failed` with the
  reason, as the prototype's log shows. Each write goes through
  `TapControl` with the power commands' retry rules (`call_with_retry`, the
  same `command_id` on a retry; writing a label twice is harmless).
- **On tap's ok, juice applies the label itself** (`_apply_entry` for that
  outlet), so the change shows without waiting for the roster, and the
  roster that follows agrees with it. An `assignments` frame goes out as for
  any relabel.
- **Refusals**, before anything is written: 401/403; 404 `unknown_outlet`;
  400 `unknown_machine` (not in FlipFix); 409 `not_controllable` (no tap, or
  the outlet's strip unreachable); 409 `relabel_in_flight` (another change
  is running, with who and what); 409 `command_in_flight` on any outlet the
  change writes.
- **Audit.** `power_events` rows with two new actions, `assign` and
  `unassign`, per outlet, with the actor, so a game's Recent shows "Dana moved
  Comet to Art row 2". `PowerEvent.action` gains both; the app's
  exhaustive switches will say where.
- **The fixture answers it.** `tests/e2e/serve.py --interactive` gets a fake
  that relabels through `apply_devices`; `replay.py --controllable` gets
  `set_alias` and an alias override, as it has relay overrides, so replayed
  sweeps don't put the recorded label back.
- `api_v2.md` §6 gains "Outlets"; `domain_model.md` §2 "Assignment" loses
  "no manual assignment UI, by design" and says what replaced it.
- **Built (December 2026), with what changed on the way:**
  - **An outlet with another game on it is refused** (409 `outlet_taken`,
    naming the game): putting a game there would silently take the other off
    the floor. Free it first.
  - **A preview route**, `GET /api/v2/outlets/{plug_id}/game/preview`, so
    step 7 can show the labels before anything is sent, refused as the change
    would be.
  - **`LABEL_MAX` is 32, counted in UTF-8 bytes**, since only plain letters
    were measured. A name with a tag of its own in it ("M1 Abrams") is left
    out of the label, which would otherwise assign the wrong game.
  - **Juice confirms a write from tap's ok and applies the label itself**
    (`collector_tap.apply_label`), so it never waits on tap's roster. That
    also covers an outlet tap's buffer has no row for yet, whose label
    reaches the roster only on its 60 s check.
  - **A move's two audit rows share the relabel's id** as `operation_id`,
    and the game's Recent shows them as one entry, "moved this to another
    outlet". The old pages' audit list leaves `assign` and `unassign` out.
  - **A label row names its game** (`power_events.asset_id`), not the
    outlet's game at the time, so an `assign` that failed, which leaves the
    game on no outlet, still shows on its page; `power-events?asset_id=`
    answers for a game on no outlet. The app re-reads a game's Recent when a
    `relabel` frame ends, since a failed write sends no `assignments`.
  - `tap alias` says a refused label in one line, not a traceback.

### 7. App: moving, freeing and filling, on a strip's page

The first prototype's flows, in the outlet sheet: Move to another outlet,
Take off the floor (with "Also take it off the floor map", ticked), Put a game
on this outlet (every FlipFix game, those on an outlet saying where). Every change shows the labels it will
write, before → after, then pending → done or failed from the `relabel`
frames. The warnings: the game is on, the outlet's label means something,
the name had to be shortened, the strip can't be reached (buttons disabled).
- **Built (December 2026), with what it decided on the way:**
  - The sheet steps through the outlet, a list (open outlets juice can reach,
    by strip in floor order; or every FlipFix game, from the floor map's
    `places` and `unplaced`, which together are all of them), the question
    from the preview route, and the change as its `relabel` frames tell it.
    Back from the question goes to the outlet.
  - **The floor's one change is in the floor store** (`relabel`, from the
    hello and the frames, `lost` when a new connection finds none running),
    and a strip's page shows it on a line of its own, whoever started it,
    until dismissed; closing the sheet on a change that ended dismisses it.
  - **Off the floor map** runs after the labels, from the press that sent
    them (`untilRelabelEnds`), and only when every write was done: a failed
    or lost change leaves the game on the map and says so. A save someone
    made in between (409 `layout_changed`) is read again and tried once more.
  - "The game is on" is from its relay, live; a game on a strip juice can't
    reach has Move and Take off the floor disabled, saying why, and the Move
    list leaves unreachable strips out.
  - **A cut name now ends at a whole word** (`juice/outlet_labels.py`), with
    no punctuation left hanging: the fixture's "Tales of the Arabian Nights"
    had become "Tales of the Arabian Nig". One word too long for the label
    is still cut inside it.
  - **A free names the game confirmed** (`DELETE …/game?asset_id=`), and
    juice refuses it (409 `outlet_changed`) if another game was put there,
    or none is there, since the question was asked.
  - Its end-to-end tests (`app/e2e/relabel.spec.ts`) rewrite the labels every
    other test reads, so they run as a project of their own after the rest,
    one at a time, and put back what they change.

### 8. Naming an outlet with no game

Added in December 2026, for the museum's signs: names only, no sign as a
thing of its own.

- **Server:** `PUT /api/v2/outlets/{plug_id}/label` `{label}` and
  `GET …/label/preview?label=`, `control_power`. The name is trimmed;
  empty writes `Unused`; over 32 bytes is refused, not cut, since someone
  chose it; a name with an asset tag in it is refused, since it would put a
  game on the outlet; an outlet with a game is refused (`outlet_taken`). It
  runs as a change of `kind` `label` (one write, `action` `label`), with
  `asset_id` and `name` null, and leaves a `label` audit row.
- **App:** an open outlet's sheet has **Name this outlet** beside Put a
  game: one field, starting from what the label says when it says
  something, then the usual question from the preview ("Name Row 6, outlet
  3 “East Neon”?", or "Mark … unused?") and the change as it goes. A
  naming moves no game, so no `assignments` frame follows it: the app reads
  the strips again whenever a change ends.

### 9. From the floor map to the outlets

Added in December 2026: adding a game to the floor map usually means
plugging it into something, and the two were separate screens with nothing
between them. The most common edit is replacing a game, the new one plugged
into the old one's outlet. So the editor's Review settles every outlet
change a save implies, before Save, and the sheet stays open while Save
carries them out. A map save is still a draft saved by hand, and the
outlet changes start only once it has saved.

**Server: replacing a game on its outlet.** `PUT /outlets/{plug_id}/game`
takes `"replacing": "M0028"` beside `asset_id`: the outlet's label goes
straight from the old game's to the new one's, one write, so it never reads
`Unused` in between. Bound like `DELETE`'s `asset_id`: refused with 409
`outlet_changed` (and `detail.machine`) if a third game is on the outlet now.
An outlet with no game now is simply filled, since that overwrites nothing
anyone confirmed. Without `replacing`, an outlet with a game is refused with
`outlet_taken` as before. `preview` takes `replacing` too. A new game that
is on another outlet moves, as any put does. Covered in `api_v2.md`.

**The editor.**

- **Replace…** beside Take off map, for a picked game. It opens the game
  picker for that game's spot ("Replace Pokemon (Premium) with…"); the game
  chosen takes the spot, moving there if it is already on the map, and the
  old one comes off. One step to undo.
- **Which games Review asks about** (worked out in `src/domain/`, from the
  draft and the strips): every game the draft puts on the map or moves, and
  every game taken off that is on an outlet. If a game taken off in the same
  draft stood at the spot an arriving game now holds, and is on an outlet,
  the two are a **pair**. Nothing is assumed about a game that is on an
  outlet: it keeps it unless Review is told otherwise. Every choice is in
  reach on the sheet, not behind another step.
- **Review's Outlets section**, one entry per game:
  - Arriving, a choice shown in full:
    - *No change*, the default: "Stays on Row 6 · outlet 2" for a game on
      an outlet, "Not plugged in" for one on none;
    - *Pokemon (Premium)'s outlet, Row 5 · outlet 4*, for a pair only, and
      its default when the arriving game is on no outlet;
    - *Another outlet…*, which opens the nearest-first list in the sheet
      itself (Plug in's list) and comes back with the outlet chosen and a
      *Change*.
    Two games can't choose the same outlet: one chosen in this Review is
    left out of the others' lists.
  - Taken off: today's *Also free its outlet* box, ticked. When its partner
    takes its outlet, no box but a line saying so ("Its outlet goes to
    Godzilla (Pro)"); the box comes back if the partner chooses otherwise.
  - The outlets unreadable: "The outlets can’t be read, so none will be
    changed. Change them from Outlets after saving." and no choices.
- **Save** keeps the sheet open and turns it into the progress list:
  "Map saved", then each outlet change, one at a time, each bound to its
  game: a replace (`replacing`), a put, a free. Each line is *waiting*,
  *changing*, *done*, *not done* with the reason and a link to its strip,
  or *not tried*; the first that fails or is refused stops the rest. While
  it runs the sheet can't be dismissed and Review can't start again;
  leaving the page (browser Back) asks first, and leaving starts no more.
  At the end, the arriving games left on no outlet, each with Plug in,
  and **Done**, which closes the sheet onto the saved map.
- A save that didn't take changes no outlets; the sheet says why, as now. A
  save found later to have landed (the answer lost, the map re-read) says
  the outlets weren't changed and Outlets' Loose ends lists them.
- Gone, for this: the "After saving" box above the map and the list kept
  in the tab.

**Kept from the first version of this step:**

- **Plug in** (`/outlets/plug-in/:asset_id`): the open outlets on strips
  juice can reach, the strip whose games stand nearest the game first,
  counted in spots of the map (rows and columns apart) to the strip's
  nearest game, which its heading names; strips with no game on the map
  after, and floor order for a game not on the map. Then step 7's question
  and progress. A game that has an outlet by then says where. From a game's
  sheet on the hub (a game juice doesn't monitor), Review's end, and Loose
  ends.
- **Loose ends** on Outlets: games on the map on no outlet, games on an
  outlet not on the map, labels naming a game FlipFix doesn't have, each
  with its fix. Collapsed to a line of counts until FlipFix says which games
  need no power (below).

**Done looks like:**

- Replace Pokemon (Premium) with The Sports Zone, Review: Pokemon's outlet
  is chosen for The Sports Zone. Save: "Map saved", "Row 5 · outlet 4:
  Pokemon (Premium) → The Sports Zone", Done; Row 5's page shows The Sports
  Zone on outlet 4 (e2e).
- Take a game off and put another elsewhere: Review frees the first and
  lists the second as not plugged in; *Another outlet…* picks Row 6 · outlet 2
  inside the sheet; Save does both.
- A refusal stops the rest and links to the strip; Back while it runs asks;
  a viewer can't reach any of it.

### Not in this plan

- Games that need no power: FlipFix is to say which, and then they leave
  Loose ends and the hub calls them something other than "Not monitored".
- Warning when a game moves far from its strip.
- Setting FlipFix's location when a game comes off the floor.
