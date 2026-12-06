# The floor map

The hub's "floor now" (IA §3 item 3) is a map of the museum room: every game
in the place it stands, coloured by status. It replaced the earlier plan of
tiles grouped by strip, because staff find a game by where it is, and strips
don't follow the rows (Stock Car's outlet is on the double-row strip, but the
game stands in the left-hand row).

This records what was decided while prototyping in December 2026, so the
plans for the steps in `TODO.md` start from it. The prototype is a throwaway
page at https://claude.ai/artifact/6goiyAfzE1AcgmY94c1xnX (private to its
owner). It predates the last round of decisions below, so where they disagree,
this document wins.

## Decisions

### The room

- The room is a grid **6 columns wide and 18 rows deep**, the top row of the
  layout table drawn at the top of the screen. The real room is a rectangle
  about twice as deep as it is wide.
- **Big enough to tap beats true to scale.** The map doesn't hold an exact
  aspect ratio. On a phone it uses the full width of the screen, and no layout
  rule may make it narrower to keep the room's proportions.
- **But on a screen bigger than a phone it stays taller than it is wide**
  (step 7): at least 900 px across and 500 px tall, the map is never wider
  than 0.9 of its height nor than 60rem, and centred, and a row with a game
  in it is never taller than 4.5rem. On a big screen the map stays a sensible
  size rather than filling the width. A phone, held either way, is never
  narrowed by it.
- **The map is never squeezed to make room for something else.** On a phone
  or a screen held upright, Needs attention sits above it and pushes it down;
  the page scrolls. People scan and scroll; a map shrunk to fit beside a list
  of problems loses its tap targets. The map on its own should fit within one
  screen's height on a phone and a tablet. That height is the screen's with
  the browser's address bar showing, which doesn't change as the page
  scrolls: Chrome slides the bar away and back, and a map sized to what is
  showing grew and shrank with it, jumping the page.
- **On a wide screen held sideways** (one of those, landscape: the front-desk
  tablet, a desktop), Needs attention, the counts and the key, and Open and
  close sit in a column beside the map, so the whole floor and what needs
  someone fit on one screen without scrolling. A long list of problems, or the
  summary of a run with many failed or skipped games, can make that column
  taller than the screen; then the page scrolls, and the map stays whole. The map is as tall as the screen allows and as wide as
  its limit allows; the column takes what is left, 20 to 36rem. A banner (a
  read error, a session that ended) still pushes the map down past the bar.
- **A tile's text follows the tile**, not the screen: as large as the map's
  width allows, but no larger than lets a name wrap onto two lines in its
  row. A whole name in two lines reads better from across a room than a
  bigger one cut short. On the tablet that is about 13 px, in 34 px rows: the
  price of seeing the whole floor and the problems at once there.
- **A game's sheet opens under the map's own column**, no wider than it, so a
  finger goes straight down from a tile to its buttons.
- An 18-row room cannot reach the app's 44 px minimum touch target on an
  iPhone SE (667 px tall; 18 × 44 = 792). The prototype drew rows with no game
  in them at about half height, which gives game rows about 36–40 px there.
  Expect to accept something under 44 px for row height on the smallest
  phones, and make the full width count instead.

### Tiles

- **A tile shows the game's name and nothing else**, but for a lock. Status
  is its colour.
- **A locked game's tile has a small lock in its corner** (December 2026), in
  the tile's own text colour, so its status still reads from across the room.
  A screen reader hears which way ("Junk Yard, Off, locked off"). Why it is
  locked waits in its sheet, which shows the lock's message to everyone,
  signed in or not, and who locked it to someone signed in.
- **Names are FlipFix's names**, the same as everywhere else in the app.
  FlipFix keeps a **short name** for many games ("Godzilla" for "Godzilla
  (Premium)", "Push-On" for "Push-On: The Prophets of the Extra-Life"), and a
  tile uses it. Either way a tile drops a leading "The" and anything in
  brackets ("Addams Family" for "The Addams Family (Coin Op)", "Centipede"
  for "Centipede (Arcade)"), unless that would leave two games on the map
  reading the same: then both keep their names ("Fireball" and "Fireball
  (Home)"). The sheet, the game's page, the Games list and a screen reader
  keep the whole name. A name **wraps** onto as many lines as the row has
  room for, up to three, and stays on one where it hasn't. A name that
  doesn't fit at the map's size takes **smaller text on its own tile**, down
  to 10 px: on a phone, "Centipede" is one word wider than its tile at 12 px,
  and was "Cent…ede" until December 2026. Only one that doesn't fit even then
  is shortened **in the middle** with an ellipsis, at 10 px so that as much of
  it shows as can, beginning and end ("Indiana Jones: The…Adventure"). These
  rules are plain functions in `src/domain/floorMap.ts` with tests; the map
  measures the text at each size in its own font. Beyond dropping "The" and
  brackets, a game that needs a shorter name gets it in FlipFix.
- **Games juice doesn't control are on the map too.** These are games in
  FlipFix with no juice outlet. Their tile is a plain neutral colour: not
  hatched, which was distracting, and not the grey of `unreachable`. "Not
  monitored" is **not a status**. The seven statuses stay as they are in
  `status_vocabulary.md`; these games simply have none.

### Tapping a game

- A tap opens a **half-screen sheet** over the map, not the game's page.
  It leaves the map usable: the open game is outlined, **tapping another game
  switches the sheet to it**, and a tap anywhere else, Escape or its close
  button closes it. There is no shade over the map. A link outside it (the
  bottom bar) goes where it leads. The sheet stands on the bottom bar rather
  than covering it, and the map's last rows scroll clear of it, and no
  further: the room left under the map is the sheet's own height. Closing
  it leaves the page where it is: not back where it was when the sheet
  opened, and not pulled up by the room going (that stays until it has
  scrolled out of view).
- **The open game is in the address** (`/?game=M0018`), so the phone's back
  gesture closes the sheet, coming back from the game's page finds it open,
  and a reload keeps it. Switching games replaces the address rather than
  adding to the history: back always returns to the map.
- The sheet shows the status and, when signed in, the **strip and outlet**.
  The user's word for the outlet was "plug"; the app says outlet
  (`app/CLAUDE.md`, one word per concept).
- **The game's name in the sheet links to its page** (`/m/:asset_id`).
- The sheet's buttons are the **On, Off, Reboot and Lock** (or Unlock) from
  the game's page, with the same command lifecycle, locks and refusals. Reuse that component; don't
  build a second one. They sit at the bottom of the sheet, within reach of a
  thumb (the game's page has them above the status). A press belongs to
  its game, not to the sheet: switch to another game mid-press and back,
  and the first is still sending, or says how it was answered, refusal
  included. A command carries on with no sheet open; the tile changes when
  a reading confirms it, and reopening the game says how a failed one ended.
- For a game juice doesn't control, the sheet says so and has no buttons.
  For now its name links nowhere: the app doesn't know FlipFix's addresses,
  and a link to FlipFix's page belongs with the app's other FlipFix links.

### Needs attention (step 5)

- Above the map, only when there is something: first what juice can't reach
  (a strip, or the collector once, "Can’t reach any strips"), since a dead
  strip darkens several games; then abandoned games, then games drawing
  nothing, each longest first. It pushes the map down; the page scrolls.
- Compact, as in the prototype: one grey row each with the name, a word or
  two ("Abandoned", "6 games") and the status's colour. One column on a
  phone, two or three across on a wider screen. No durations and no
  explanatory note: the people who act on it know what it means, and the
  sheet has the rest. A game being switched is left out, as `/floor`'s
  `problems` leaves it out.
- The map stands in a box, a grey floor inside dark walls, so it reads apart
  from the list above it.
- It shows as soon as the games are read, map or no map: a map that can't
  be read doesn't hide what needs someone (its games then link to their pages).
- Its games are picked in the app from the live statuses, so the list moves
  with the tiles. What juice can't reach comes from the stream: `hello` has
  it, an `infrastructure` frame each change, and after a missed frame the app
  reads `GET /api/v2/infrastructure` again, keeping it only if the stream has
  said nothing since the read began. Signed in only, as on `/floor`.
- A game's row opens its sheet, as its tile does; one with no place on the map
  goes to its page. Reboot is in the sheet: row, then Reboot, is the
  same two taps as the IA's button and its confirmation.

### Counts and key (step 6)

- Under the map: how many of juice's games are **on** ("24 on", no total:
  the relay; a game juice can't reach has none), **playing**, and
  **problems** (the games in Needs attention, so the two can't disagree), and
  **unreachable** only when there are any, kept apart from problems as
  `/floor`'s counts keep it. Counted in the app from the live statuses, so
  they move with the tiles. They count every game juice has an outlet for,
  on the map or not, as the Games page does.
- Only with the map: they sit under it, and a hub whose map can't be read
  shows the error in its place.
- Then a **key** to every colour a tile can be, Attract and Powered sharing
  one, and "Not monitored by juice". Those games are in the key and **not in
  the counts**: nobody acts on how many there are.

### Editing the map

Decided in December 2026, from a second prototype
(https://claude.ai/artifact/WGRM2v1KwLv6v5tgoNsfp3, private to its owner).

- **An editor screen of its own, under the gear menu**, for anyone signed in
  with `control_power`. Not part of the hub: editing is rare.
- The operations: **move** a game, **put** a FlipFix game in an empty spot,
  and **take a game off** the map.
- **Moving is drag only**: a mouse drags at once; a finger presses and holds
  first, so a swipe still scrolls. While dragging, the spot under the finger
  is outlined, and so is where every game in the way would end up.
- **A game in the way is pushed, not swapped.** The games in the way move one
  step each in the direction of the drag (its main direction, for a diagonal
  one), up to the first empty spot; the dragged game's old spot counts as
  empty. A, B and C in a column with a space below C: drag A onto B, and B and
  C move down one. A line that reaches the wall with no empty spot refuses the
  drop, and the preview says so before the finger lifts. No other direction is
  tried.
- **Tapping an empty spot** lists every FlipFix game, with a search; choosing
  one already on the map moves it there. That is also how to move a game
  without dragging. There is no separate list of games not on the map.
- **Taking a game off**: tap it, then "Take off map".
- **A draft, saved by hand**: changed tiles carry an orange dot, with a count,
  Undo and Discard; Review lists each change before → after, then Save. Every
  row is drawn full height, with the columns and rows labelled, so an empty
  spot is something to aim at.
- **Two people editing**: a save based on a layout that someone has since
  changed is refused, not merged. Every open map reads the layout again when one is saved.
- **Dragging when the whole room isn't on screen** (18 full-height rows don't
  fit a phone): the page scrolls near the top and bottom edges, and the spot
  under the finger is worked out from the map's position, so it stays right
  while the page moves under a still finger.
- **Replace, and the outlets in Review** (December 2026,
  `outlet_assignment.md` step 9). A picked game can be replaced: the game
  chosen takes its spot and it comes off the map. Review then asks about the
  outlets: each game put on or moved, whether its outlet changes (no change
  unless told; the outlet of the game it replaced is chosen for one on no
  outlet), and each game taken off that is on an outlet, whether it is
  freed (ticked). Save keeps the sheet open while the map saves and then
  the outlets change, one at a time, and it can't be closed until they are
  done; it ends with Plug in for any game left on no outlet.
- **Spot names are internal.** Storage addresses a spot by column and row, and
  only the editor shows them (A13).

### Where the layout lives

- **In juice**, for now: not FlipFix, and not a file in the app. Positions are
  keyed by FlipFix asset id.
- Juice already fetches the whole FlipFix roster every minute
  (`state.flipfix_machines`, name and year, in `juice/collector_tap.py`), so
  the names of games juice doesn't control are already in memory. Today
  `/api/v2` only reports games with an outlet.
- Where a game stands is not sensitive. A logged-out visitor sees the same
  map; only the sheet's strip, outlet and buttons are hidden.

## On the server (step 1, done)

1. **Positions** are in two tables, `floor_room` (the size) and `floor_places`
   (asset id → column and row, one game per spot), so `/api/backup` snapshots
   them with everything else. `juice/floor_layout.py` holds the types and the
   seed; `Store.floor_layout()` / `set_floor_layout()` read and replace it,
   refusing two games on one spot, one game twice and a spot outside the room.
2. **The seed** is the layout below, loaded once into a database that has
   never had one (`applied_migrations`: `seed_floor_layout_2026_12`), so a
   layout set since is never overwritten on a restart.
3. **`GET /api/v2/floor-map`** (`api_v2.md` §4) is a read of its own, not part
   of `/floor`: the app's floor store is fed by the stream and never reads
   `/floor`, and the layout changes too rarely to resend on every resync. Each
   place carries FlipFix's `name` and `short_name` (`juice/flipfix.py` now
   reads `short_name` too).
4. **It does not say which games juice controls.** The app joins each place
   to `GET /api/v2/machines` by asset id (`floorTiles`): a game there is a
   machine with a status, kept live by the stream's ticks like every list in
   the app; one that isn't is "not monitored". The machines are re-read on
   every reconnect, and a flag in a once-read map would go stale.
5. **Saving** (`PUT /api/v2/floor-map`, `api_v2.md` §4) replaces the whole
   layout, keeping the room's size. It carries the `version` it was edited
   from (a hash of the layout, so it needs no storage) and is refused once
   the layout saved is no longer that one. A save that changed nothing, or
   put the layout back as it was, doesn't count: nothing would be undone. A game being placed must be one FlipFix
   knows; one already on the map may stay whether it does or not. A save
   sends a `floor_map` frame on the stream, and the read lists the FlipFix
   games not on the map (`unplaced`) for the editor to offer.
6. Unchanged: status, the stream and the commands. A tile on the map is the
   same machine object the app already holds in its floor store.
7. **The e2e fixture** (`tests/e2e/seed.py`) puts its own games in the
   production room's 40 spots, in reading order, with nine games it has no
   outlet for (`UNMONITORED_GAMES`, which `serve.py` adds to its stand-in
   FlipFix roster). Its asset ids are its own, so the production seed would
   place the wrong games.

## The layout as of December 2026

Column A on the left, row 1 at the top; this is the seed in
`juice/floor_layout.py`, and a test holds the two together. Names are short
labels; asset ids are FlipFix's, checked against its roster on 2026-12-02. The
games marked † have no juice outlet.

| Row | A | B | C | D | E | F |
|---|---|---|---|---|---|---|
| 1 | Duck Locker M0037 | | | Pokémon M0026 | Addams Family M0017 | Centipede M0034 |
| 2 | Sports Zone M0025 † | | | | | |
| 3 | | | | | | |
| 4 | Push-On M0040 | | | Fireball M0048 † | | Bagatelle M0045 † |
| 5 | | | | Fireball Home M0051 † | | Ballyhoo M0001 † |
| 6 | Blackout M0013 | | | Aztec (EM) M0023 | | Trade Winds M0003 |
| 7 | | | | | | Derby Day M0005 |
| 8 | | | | | | Teacher's Pet M0007 |
| 9 | High Score M0033 † | Star Trip M0009 | | Space Cadet M0039 † | | Hokus Pokus M0008 |
| 10 | | | | | | The Getaway M0016 |
| 11 | | | | | | |
| 12 | Hyperball M0014 | | Lightning M0019 | Dr. Dude M0050 | | |
| 13 | Stock Car M0043 | | Twilight Zone M0029 | Comet M0021 | | |
| 14 | Revenge From Mars M0020 | | Cyclone M0022 | Roto Pool M0006 † | | |
| 15 | Add-A-Ball M0041 | | Star Trek M0010 | Indiana Jones M0028 | | |
| 16 | Medieval Madness M0027 | | Kicker M0042 | Monopoly M0044 | | |
| 17 | Eight Ball Deluxe M0015 | | Tempest M0035 | Ms. Pac-Man M0036 | | |
| 18 | Godzilla M0018 | | | Pachinko M0046 † | | |

Off the floor, though they had a juice outlet in the 2026-09-30 backup: The
Incredible Hulk (M0011, Workshop in FlipFix) and Aztec (SS) (M0032, Storage).
High Score and Pachinko are marked † from that backup; if either has an outlet
now, it is a juice game on the map with no change to the layout.

## Open questions

- **Games with an outlet but no place on the map.** They need to be findable
  and switchable. Are they listed under the map, only on the Games page, or
  is a missing position something the hub flags?
- **A game juice doesn't control: what does its sheet link to?** Nothing yet
  (step 3). FlipFix's page is the obvious candidate.
- **By location on the Games page** (IA §4) needed the strips' floor order,
  which nothing records (IA §8 gap 7). Map positions may answer it better:
  sort by row, then column.
- **Long FlipFix names.** Many end in "(Premium)" or "(Arcade Game)", which
  tiles now drop. On real tiles (December 2026) smaller text keeps every name
  whole on a 390 px phone. On narrower phones the longest are still
  shortened: in the fixture, "Tales of the Arabian Nights" at 360 and 375 px,
  and "Getaway: High Speed II" at 375 × 667. FlipFix short names would do
  better.
