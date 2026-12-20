# V2 App — Information Architecture and Navigation

The app calls them **games**: the word people at the museum use. The server,
its API and the domain documents say machine (`/api/v2/machines`,
`domain_model.md`); it is the same thing.

## 1. The model: hub and spoke

Apple's hub-and-spoke pattern has one home screen (the hub) that leads to a
set of self-contained areas (the spokes). You go out to a spoke, do one thing,
and come back. Spokes do not link sideways to each other; the way between two
spokes is through the hub.

It fits juice because the use is lopsided. About 90% of visits are opening,
closing, or checking the floor (`user_needs.md` §3, Tier 1). Those belong **on
the hub itself**, so the most common visit never leaves the home screen. The
less frequent work sits one level out, and expert work goes as deep as it
needs to, without cluttering the path that front desk staff use every day.

Two refinements to the pure pattern, both deliberate:

1. **Games are reachable from anywhere.** A game's name, wherever it
   appears (a problem row, an audit entry, a circuit's outlet list), links to
   that game's page. That is a link to an *object*, not a sideways jump
   between spokes, and it is what makes "find the game" fast. Search is on
   every screen for the same reason.
2. **Spokes get deeper for experts.** The front desk path is at most one level
   below the hub. Maintainer work goes to two levels, and administrators to
   three or four. Each level down is a narrower question about the same thing
   (the floor → a circuit → a strip → an outlet), never a new subject.

### Navigation rules

- **Home is always one tap away.** Navigation is a bar of controls along the
  bottom of every screen, within thumb reach; **Home** (a house icon) is always
  in it, in the same place. Nothing more than one *Back* from a spoke's top
  level.
- **Back goes up, not back in time.** The hierarchy is stable, so Back from a
  strip always goes to Outlets, however you arrived.
- **Every screen has a URL**, and games are addressed by `asset_id`
  (`/m/M0021`), never by outlet, so bookmarks survive a game moving.
- **Search is on every screen** and finds games by name or asset tag. On the
  hub it is a field; elsewhere it is an icon in the header.
- **One status vocabulary everywhere.** Every screen renders the seven
  statuses from `status_vocabulary.md` the same way, with the same colours.
- **Public is staff-minus.** Visitors see the same screens with actions,
  wiring, actor names and cost left out, plus more explanatory text. There is
  no second navigation for the public.

---

## 2. The map

```text
                              ┌──────────────────────────┐
                              │        HUB · Floor       │  /
                              │  search · needs attention│
                              │  open/close · floor now  │
                              └────────────┬─────────────┘
      ┌──────────────┬──────────────┬──────┴───────┬──────────────┬──────────────┬──────────────┐
      ▼              ▼              ▼              ▼              ▼              ▼              ▼
  Games           Outlets        Activity       Usage        Power & cost   Environment      About
  /games          /outlets       /activity      /usage        /power         /environment     /about
      │           (signed in)       │                            │
      ▼              ▼              ▼                            ├─ Energy by game
   Game           Strip          Operation                       ├─ Cost  (staff)
   /m/:asset_id   /outlets/       /activity/op/:id               └─ Circuits /power/circuits
      │           :device_id ◀──────────────────────────────┐          │
      ├─ History    /m/:id/history                          │          ▼
      ├─ Events     /m/:id/events                           │       Circuit  /power/circuits/:id
      ├─ Incidents  /m/:id/incidents (overload)             │          │
      └─ Wiring     /m/:id/wiring ──────────────────────────┴──────────┘
```

A strip has one address, `/outlets/:device_id`, whether it is reached from
Outlets, a game's wiring or a circuit. An outlet has no screen of its own: it
is a row of its strip, and opens a sheet there (`outlet_assignment.md`).

Depth by audience:

| Depth | Screens | Mainly for |
|---|---|---|
| 0 | Hub | Front desk, everyone |
| 1 | Games, Game, Outlets, Strip, Activity, Usage, Power & cost, Environment, About | Front desk (Game), maintainers (Outlets), public |
| 2 | Game history / events / incidents / wiring, Operation, Circuits | Maintainers, administrators |
| 3 | Circuit | Administrators |

---

## 3. The hub (`/`)

The screen staff open first, the screen the front-desk tablet shows all day,
and the screen the public lands on. Top to bottom, on a phone:

1. **Header.** "juice", a search field, and the sign-in state: **Sign in** for
   a visitor; once signed in, a gear button opening a menu with the person's
   name at the top, **Edit floor map** and **Calibration** for someone who
   can control power, **Old Juice version** (a plain link to v1 at `/old/`, which still has usage, air
   and the event log until the app does), and **Sign out** as its last item.
   A session that has *ended* (as opposed to a visitor who never signed in) gets a banner
   with a one-tap "Sign in again", because a silently expired session looks
   like broken buttons (`user_needs.md` §4.7).

2. **Needs attention.** Only appears when something is wrong, so an empty
   state means "all is well". In order of urgency:
   - **Turned off by juice.** Overload shutdowns, with when and a link to the
     incident. These stay listed until someone acknowledges them, because
     nobody was watching when it happened. *(README: "If a game has been
     automatically turned off, they should easily become aware of that too.")*
   - **Abandoned games.** Each row has the game name, how long, and a
     **Reboot** button with a confirmation. This is the one place an action
     appears outside a game's own page, because it is the most frequent
     daytime task and a detour would cost the front desk a tap every time.
     A note says the list only covers games juice can classify.
   - **No draw.** Outlet on, game drawing nothing: switched off at the
     game's own switch, or faulty.
   - **Infrastructure,** grouped separately: unreachable strips, the
     collector offline. One line per strip naming the games it affects.
   - **Locked games** as a single collapsed line ("3 games locked off"),
     expandable. They are not problems, but the next person needs to know
     they are deliberate.

3. **The floor now.** A map of the room: every game in the place it stands,
   coloured by status, including the FlipFix games juice doesn't control (in a
   neutral colour). Tapping a tile opens a half-screen sheet with the game's
   status, strip and outlet, and its On, Off and Reboot; the name in the sheet
   leads to the game's page, and the strip and outlet (signed in) to the
   strip's page, as they do on the game's page. A game juice doesn't monitor
   (on no outlet) has **Plug in** in its sheet, for someone who can control
   power. Headline counts (on, playing, problems) and a
   colour key sit below the map. On the tablet this is the bulk of the screen
   and must be readable from three feet away. The decisions behind it, and the
   room's layout, are in `floor_map.md`.

4. **Spokes.** A list of the six spokes, each with a one-line live summary
   ("Activity · Dana rebooted Godzilla 3 min ago", "Environment · 71°F, CO₂
   640 ppm"), so the hub hints at what is inside before you tap.

5. **Open and close.** The museum's daily power control, at the bottom of the
   hub for staff who can switch games: **Turn all on** and **Turn all off**.
   On a wide screen it ends the column beside the map. Rules that come from
   the constraints:
   - **Neither runs on one tap.** Each opens a confirmation sheet that says
     what will happen: "Turns on 31 games, one at a time, oldest
     first. Skips 2 locked off." (Figures illustrative.) For all-off it lists the games currently
     in play, which will be skipped, so nobody's game is interrupted by
     accident. The confirmation is the safeguard; its button is an ordinary
     one, not a press-and-hold.
   - **A running operation replaces the buttons** with its progress: "Turning
     on · 12 of 31 · started by Dana 40 s ago", with **Stop** (not "Cancel":
     it stops the run between games, and turns nothing back). Games light up
     on the floor map in sequence, which shows the gradual turn-on (and looks
     good doing it). Tapping it opens the Operation screen.
   - **When it finishes,** a summary stays on the hub until dismissed, with
     one easy tap: what came on, what failed, what was skipped and why. "3
     games didn't come up" must not disappear when the progress bar does.
     "Came on" counts only games a reading showed switched, not those whose
     strip merely took the command. The summary shows only on the device that
     started the run (other devices see the progress, then the buttons again),
     and stays there through other runs and a reload until dismissed.

---

## 4. The spokes

### Games (`/games`) — find one game

For the front desk rebooting by name and for maintainers looking for a
specific game. Search at the top (auto-focused), then the full list with
two arrangements:

- **By name** (A–Z, the default), status shown on each row.
- **By location:** grouped by strip, in the order the strips sit on the floor,
  for "the one by the window" or "the third one on that row".

Beside the count, a **Sort** menu orders the list (and a search's matches):
**A–Z** (the default); **Status**, trouble first: Unreachable, Abandoned, No
draw, Playing, Attract, Powered, Off, A–Z within each, re-sorting live as
statuses change; or **Year**, oldest first, a game with no year last. The
sort is in the address (`?sort=status`, `?sort=year`; A–Z leaves it out), so
Back from a game returns to it. By location, when built, is a grouping, not
a fourth sort.

A filter row narrows by status (playing, off, locked, problems). Every row
leads to the game.

### Game (`/m/:asset_id`) — one game, now

The second most important screen. A maintainer can do everything they need
here, and the front desk can reboot from it.

1. **Status** in large type, with how long it has been that way, and the
   reason when juice cannot say more ("uncalibrated — play time not
   measurable"). For someone signed in, where it is plugged in ("Strip Row 1
   · outlet 3"), leading to the strip's page.
2. **Actions:** On, Off, Reboot, and **Lock**. A command in progress shows
   *pending → confirmed / failed*, with the retry count, and disables the
   buttons; a reboot while the game is in play asks first. Lock pins the
   game the way its outlet is now ("Lock Junk Yard off?"), with an optional
   message of up to 200 characters; to lock a running game off, turn it off
   first. It waits for a relay juice can vouch for, so it is greyed out
   while a command is under way and while juice can't reach the game. A
   locked game's On, Off and Reboot are replaced by **Unlock**, one tap with
   no question: the server refuses a reboot of a locked game in either
   direction, and power in the direction the lock forbids. With the status,
   the lock says which way, by whom and when ("Locked off by Dana · 2 min
   ago"), and its message. The message is for everyone; who locked it, only
   for someone signed in.
3. **Who did what recently:** the last few power events with actor and time
   ("Dana turned this off 2 min ago"), so two people converging on one game
   can see what has been tried.
4. **Power:** a live graph of the game's draw, a second a pixel to begin
   with, that pinches, drags and flicks back through everything since July;
   a bar along its bottom in the status colours, and, signed in, what was done
   to the game written up its side. Beneath it, the time on the left and the
   watts then on the right, with Live and "•••" (spans, earlier and later,
   a day by its date) between. `power_graphs.md` has the decisions.
5. **Links one level down:** History, Events, Incidents (only when there have
   been any), Wiring.

Level 2 below the game, for maintainers:

| Screen | Answers |
|---|---|
| **History** `/m/:id/history` | Power and play over 24 h / 7 d / 30 d / 1 y; total energy, hours in play, typical draw |
| **Events** `/m/:id/events` | The full audit log for this game, paginated |
| **Incidents** `/m/:id/incidents` | Each overload shutdown: the draw against baseline and threshold, the FlipFix report filed, whether it recurred |
| **Wiring** `/m/:id/wiring` | Its outlet, strip and circuit, with links into Power & cost; the alias that assigns it; any assignment conflict |

### Activity (`/activity`) — what has been happening

The museum-wide audit log: power events from people and from juice, newest
first, filterable by game, person, source (manual / bulk / juice) and
result. A bulk run is one collapsed entry that opens its **Operation** screen
(`/activity/op/:id`), which lists every game in the run with its outcome
and skip reason. Staff only, since it names people; visitors get the spoke
without actor names.

### Usage (`/usage`) — when is The Flip busy

Play hours per game and the busy grid (day of week × hour), over a chosen
window. Public, and the spoke pinball fans will spend longest in, so it
carries the most explanation: what "playing" means, and why some games
cannot be measured. Each game row links to its page.

### Power & cost (`/power`) — usage, cost, capacity

For administrators.

- **Level 1:** energy over time and by game; **cost** by game and over
  time (staff only), with a monthly view meant to be compared against the
  electricity bill.
- **Circuits** (`/power/circuits`): every circuit with its peak against its
  breaker rating, for planning additions and moves.
- **Circuit** → **Strip**: each level shows the same things narrower (draw,
  peak, what is plugged in). A circuit's strips lead to the strip's own page
  under Outlets (`/outlets/:device_id`), whose outlets show their label and
  the game on each.
- **Assignment health**, at the Circuits level: untagged outlets drawing
  power, games on two outlets, outlets that have gone quiet. This is the
  web form of `juice doctor`.

### Outlets (`/outlets`) — the wiring, signed in only

For maintainers and administrators: where each strip is, what is on each of
its outlets, switching outlets that have no game, and moving games between
outlets. A button in the bottom bar for anyone signed in; a visitor never
sees it, since strips are wiring. The design is in `outlet_assignment.md`
("Strips").

- **Outlets** (`/outlets`): **Loose ends** first, when there are any: where
  the map and the outlets disagree (a game on the map on no outlet, a game on
  an outlet not on the map, a label naming a game FlipFix doesn't have),
  summed up in a line and opened for the list, each with what fixes it. Then
  the floor map with each strip drawn as a line
  through its games, then every strip from the top of the map down, then the
  plugs with one outlet. No order to keep: a strip is placed by its games.
- **Strip** (`/outlets/:device_id`): whether juice can reach it, what the Kasa
  app calls it, a live graph of its outlets' power stacked with their total
  (as a game's graph, without the status bar or events; not for a plug with
  no meter), its outlets in order, each beside its colour on the graph and,
  when the graph is away from now, saying what it drew then, and where it is
  on the map. An outlet
  opens a sheet: the game on it with the game's own buttons, or what the
  outlet is when it has none, with On and Off. Under either, **This outlet**:
  its Kasa label, and for anyone who can control power, Move to another
  outlet and Take off the floor (a game's), or Put a game on this outlet and Name this
  outlet (an open one's: a sign's name, say). Each shows the labels it will write, before → after, and
  what to watch for, then how each write went. Rename, for anyone who can
  control power.
- **Plug in** (`/outlets/plug-in/:asset_id`), for anyone who can control
  power: a game on no outlet, and the open outlets juice can reach, strip by
  strip, the strip whose games stand nearest it first ("Row 5 · near
  Defender"), then the strips with no game on the map. Choosing one asks the
  usual question and shows the change as it goes. Opened from a game's sheet
  on the hub, the editor's saved sheet, and Loose ends; Back returns there.

### Environment (`/environment`)

Current conditions per sensor (temperature, humidity, CO₂, particulates,
noise) and their history. Public. One level only.

### About (`/about`)

What The Flip is, what juice does, what the colours mean, and links out. The
public's starting point for "what am I looking at?". Staff will rarely visit;
it costs them nothing to have it at the bottom of the hub.

### Edit floor map (`/floor-map/edit`) — where the games stand

Rare, and only for someone who can control power, so it is reached from the
gear menu and not the bottom bar. The room as on the hub, without status
colours, every row full height and every spot a target, the columns lettered
and the rows numbered. Drag a game to move it; games in the way are pushed
along, or the drop is refused at the wall. Tap an empty spot to put any
FlipFix game there (one on the map moves), and a game to replace it or take
it off. Changes are a draft, with an orange dot on each changed tile, Undo,
Discard, and a Review listing each before Save. Review also settles the
outlets: for each game put on or moved, no change, the outlet of the game it
replaced, or another open outlet chosen from a list in the sheet, nearest
first; for each game taken off that is on an outlet, "Free its outlet",
ticked, unless the game replacing it takes it. Save keeps the sheet open: the
map saved, then each outlet change as it goes, the first that fails stopping
the rest, and nothing closes it until they are done; then **Plug in** for any
game left on no outlet, and Done. Leaving with a draft, or while outlets
change, asks first.
Decisions and their reasons are in `floor_map.md`, "Editing the map".
Opened signed out, or without power control, it says so and shows no map.
A session that ends while it is open leaves it open, the draft with it,
and the banner to sign in again; the draft is kept in the tab for after
(or the screen says this browser won't keep it).

---

### Calibration (`/calibration`) — labelling data for state detection

From the gear menu, for someone who can control power
(`docs/app-v2/calibration.md`). Every game on the floor with the minutes of
labelled power data juice holds for it under Attract, Playing and Abandoned; a
dash for a game with no meter, which can never have any. The games still
missing a label (a 0 in their row) come first, as the ones to go and label,
then the rest; each by name. Under a game's name,
the session running on it and its clock, or why it can't be labelled
("No meter") or isn't classified yet ("Uncalibrated"). The label headers
stand on their side so the names keep the width. The whole row opens the
game's calibration, which links on to the game's page: here the name does
not, an exception to the rule that a name links to its game.

### Calibrate a game (`/calibration/:asset_id`)

What juice sees the game doing now (its status, live), and how it tells, in
plain words behind "How juice tells". Three Start buttons: Attract, Playing,
Abandoned, green, under "Start collecting data for:". While a session runs, its label and a clock ticking each second,
with Stop, Discard, and Switch to each other label; and "Not counting" while
the game draws no power or juice can't reach it. The minutes held for each
label, and the recent sessions with what became of each (kept, or
discarded and why). A game with no meter says there is nothing to label.


## 5. Tasks, mapped

How many taps from the hub each task in the README takes. Depth 0 means it is
done on the hub.

| Who | Task | Where | Depth |
|---|---|---|---|
| Front desk | Turn everything on in the morning | Hub → confirm sheet | 0 |
| Front desk | Turn everything off at night, without interrupting games | Hub → confirm sheet (lists games in play) | 0 |
| Front desk | Notice abandoned games and reboot them | Hub, Needs attention → Reboot | 0 |
| Front desk | Find a game by name and reboot it | Hub search → Game → Reboot | 1 |
| Front desk | Notice a game juice turned off | Hub, Needs attention | 0 |
| Maintainer | Find a game by name or location | Hub search, or Games → by location | 1 |
| Maintainer | Turn it off / on, reboot it, lock it | Game | 1 |
| Maintainer | Look at its history, graphs, stats, events | Game → History / Events / Incidents | 2 |
| Administrator | Power used, overall and by game | Power & cost | 1 |
| Administrator | Cost by game and over time | Power & cost | 1 |
| Administrator | Environmental conditions, now and over time | Environment | 1 |
| Administrator | When is The Flip busy? | Usage | 1 |
| Administrator | Circuits and strips, for planning moves | Power & cost → Circuits → Circuit → Strip | 2–3 |
| Administrator, maintainer, front desk | Adjust outlet assignments | Outlets → Strip → Outlet | 2–3 |
| Public | Poke around | Hub → any spoke; About for explanation | 0–2 |

---

## 6. Public and signed-in views

Signing in is the only distinction (README: "Only logged-in users can take
action. Beyond that we don't need roles yet."). What changes:

| | Public | Signed in |
|---|---|---|
| Hub: Needs attention | Shown, without actions | With Reboot buttons |
| Hub: Open and close | Hidden | Shown |
| Floor map | The same map; the sheet has no strip, outlet or buttons | The map, and the full sheet |
| Game actions, lock | Hidden | Shown |
| Actor names (who did what) | Hidden | Shown |
| Cost | Hidden | Shown |
| Wiring, circuits, strips, outlets | Hidden | Shown |
| Explanatory text | Expanded by default | Collapsed, one tap away |

A hidden spoke is left off the hub's list rather than shown locked.

---

## 7. Devices

- **Phone** is the design target: one column, thumb-sized targets, everything
  above reachable with one hand.
- **Front-desk tablet** shows the same hub, with the floor map larger and
  Needs attention beside it rather than above. It is left on all day, so it
  must recover on its own from a dropped connection and a lost session. A
  dedicated kiosk layout is an open question (`user_needs.md` §7).
- **Laptop** uses the same screens; level-2-and-deeper administrator screens
  can use the width for side-by-side charts. No separate navigation.

---

## 8. Gaps against what exists

Things this map needs that `/api/v2` does not provide yet. Each is a decision
or a server change to make before building the screen that depends on it.

1. **Lock and unlock.** Closed: `PUT` / `DELETE /api/v2/machines/{id}/lock`
   (`api_v2.md` §6, "Locks"), with who, when and an optional public message,
   a `lock` stream frame, and lock rows in the audit log, used by the Game
   screen and its sheet (§4 "Game" item 2).
2. **Outlet assignment.** The README says administrators, maintainers and
   front desk will adjust assignments. Today assignment is driven entirely by
   the Kasa outlet alias, and `user_needs.md` J7 deliberately says the UI
   should guide and verify a relabel rather than offer a competing manual
   mapping. **Decided (December 2026): both.** The app writes the Kasa label
   through tap, so the label stays the only thing that assigns a game
   (`outlet_assignment.md`); a strip's outlet sheet moves, frees and fills.
3. **Per-game draw history.** There is no v2 endpoint for a game's
   readings over time (finding 8 in `api_v2_findings.md` on the
   `proto/ui-v2` branch), which History and Incidents both need.
4. **Overload incidents.** Nothing in v2 reports a shutdown's trailing draw,
   baseline and threshold, or the FlipFix report it filed. The hub's "Turned
   off by juice" list can be built from power events with `source: overload`;
   the Incidents screen cannot be built yet.
5. **Acknowledging an auto-off.** Keeping "Turned off by juice" on the hub
   until someone acknowledges it needs somewhere to store the
   acknowledgement, shared between operators.
6. **Environment.** `/api/v2` has no air endpoint.
7. **Where games stand.** The floor map needs each game's place in the room,
   and the FlipFix games juice doesn't control, and nothing records or serves
   either today. Decided: juice keeps the layout; editing comes later
   (`floor_map.md`). "By location" may sort by map position instead of strip
   order.

---

## 9. Open questions

- **Is reboot from the hub too easy?** Putting Reboot on abandoned-game rows
  saves the most common daytime task a tap, but a confirmation is the only
  thing between a misread row and a live game ending.
- **How long does "Turned off by juice" stay on the hub?** The bulk
  operation summary stays until dismissed (decided); whether auto-offs work
  the same way is open.
- **Do operators think in floor areas** (front room, back row) rather than
  strips? If so, "by location" should group by area. (The hub answers this
  with a map; see `floor_map.md`.)
  (`user_needs.md` §7.)
- **Does Environment earn a spoke,** or is it a line on the hub? Depends on
  whether anyone checks it before the room feels stuffy (`user_needs.md` J14).
- **"I'm on it."** Is the recent-events list on a game enough for two
  people converging on one problem, or is a shared marker worth building?
  (`user_needs.md` J6.)
