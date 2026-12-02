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
