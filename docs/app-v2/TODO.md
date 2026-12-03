# To Do list for the new web interface

The floor map. Decisions and background are in `floor_map.md`; each step still
gets its own plan before it is built (`app/CLAUDE.md` §1).

1. **The floor layout lives in juice.** Juice records where every game stands,
   starting from the current layout in `floor_map.md`. We will add editing later.
2. **The floor map on the hub.** Every game in its place, including the
   FlipFix games juice doesn't control. Juice's games are coloured by status and
   update live; the others are a plain neutral colour. Tiles show the FlipFix
   name, shortened in the middle when it doesn't fit. On a phone the map uses
   the full width. Logged out sees the same map.
3. **Tap a game to open it.** A half-screen sheet with the game's status, and
   its strip and outlet when signed in. Tapping the name goes to the machine
   page. A game juice doesn't control says so.
4. **Power from the sheet.** On, Off and Reboot, the same buttons and the same
   pending → confirmed / failed as the machine page.
5. **Needs attention above the map.** Problems and unreachable strips, listed
   above the map only when there are any. They push the map down rather than
   shrinking it; the page scrolls.
6. **Counts and key below the map.** On, playing, problems, and a colour key
   that includes "not monitored by juice".

## Later

- **"Turned off by juice" in Needs attention** (IA §3 item 2): overload
  shutdowns, kept until someone acknowledges them. Needs the server first:
  `/api/v2` has no list of shutdowns to acknowledge.
- **"N machines locked off" in Needs attention** (IA §3 item 2): one collapsed
  line, so the next person knows the locks are deliberate.
- **How long a game has been abandoned.** `status_since` for a drawing status
  is when it started drawing (`api_v2.md` §3), so an abandoned row says
  "Drawing power for 3 h" for a game walked away from two minutes ago, and the
  list sorts by that. The IA asks for how long it has been abandoned: the
  server would have to say when the activity last changed.
