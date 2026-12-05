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
   as a concept of their own: a Strips button beside Home and Games, a list of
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
  single plug) is flagged at the top with "Choose one", which clears the other
  label. Today that state is a 409 `ambiguous_assignment` with "fix the Kasa
  label" and nothing to fix it with.

### Rules the server keeps

- **Clear the old outlet first, then label the new one.** If the second write
  fails the game is on no outlet, which is honest and fixed by trying again;
  the other order leaves it on two, which juice refuses as ambiguous.
- **The label is `<short name> - <asset id>`**, the convention every
  assigned outlet already follows, with the name cut short, never the tag,
  when it is too long. The longest label today is 27 characters
  (`The Incredible Hulk - M0011`); the HS300's limit is believed to be 31 and
  must be measured on a spare outlet before building.
- **A freed outlet is labelled `Unused`**, the word most spare outlets already
  carry.
- Juice composes every label; the app sends an asset id and an outlet, never
  free text, so a typo can't assign the wrong game.

## Strips

A second prototype, https://claude.ai/artifact/QN45E5NosJ9d6t3q67CkQV
(private to its owner), the app's shell with strips added. Agreed in
December 2026:

- **Strips is a spoke in the bottom bar**, after Home and Games, at `/strips`,
  for anyone signed in. A visitor's bar keeps two buttons: strips are wiring,
  which the app hides from visitors, and `GET /api/v2/strips` is signed-in
  only. This moves strips out from under Power & cost → Circuits (IA §2,
  depth 3–4) to depth 1; the IA changes with it.
- **The list** (`/strips`) opens with **the floor map**, as on the hub,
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
- **A strip** (`/strips/:device_id`): its name, which can be **renamed**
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
  "West Neon". Out of scope here; the Kasa app still does it.
- **History.** A move closes the old assignment and opens the new one, so
  past readings stay with the game that was plugged in at the time. Calibration
  and the overload baseline are per game and follow it; the overload window
  is per outlet and resets, as it does today (`_assign`).
- The prototype's notion of a strip that can't be reached is per strip; tap
  parks a strip that refuses its control port, and a label write to it would
  fail the same way a power command does.
