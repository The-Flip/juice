# To Do list for the new web interface

The floor map. Decisions and background are in `floor_map.md`; each step still
gets its own plan before it is built (`app/CLAUDE.md` §1).

1. ~~Move the all-off/all-on interface to the bottom of the home screen for those
   who can see it.~~
2. ~~Add the ability to lock and unlock games. Locking will allow for an optional message.
   Unlocking will remove the message. Both locking and unlocking should appear on the
   list of actions, with message included for the lock. On the home screen, add a lock
   icon to the corresponding button.~~
3. ~~Prototype an editor for the home screen, so that machines can be moved visually.~~
   Decisions in `floor_map.md` § "Editing the map".
4. ~~Build that editor, making it available under the gear menu.~~ #143 (server), #145 (screen).
   Tried on a real phone.
5. ~~Add a way to manage game/plug assignments:~~ #146–#154.
   * move a machine from one plug to another
   * remove a machine from the museum floor
   * add a machine to an open plug
   Decided and prototyped in `outlet_assignment.md`: strips first, then the
   assignment actions on a strip's page.
6. ~~The tests.e2e.serve data is confusingly different from production in terms
   of machines and locations. Let's get a fresh backup of production and sync
   things up, while keeping all the useful test case distinctions.~~
7. ~~Soon I want to improve machine state detection. For that we'll need good labeled
   data for a bunch of machines.~~ #159. Planned in `calibration.md`.
   * I'd like to add a calibration item to the gear  menu.
   * It will list machines on the floor with 3 columns, each of which indicates
      the number of minutes of calibration data collected for one kind of
      calibration:
     * attract
     * playing
     * abondoned
   * A tap or click It will bring up a calibration interface for that machine
      showing the current details and give 3 start buttons: attract, playing, abondoned.
   *
   * If you press one of those, a stop button appears. If you press it or switch to
      a different mode, the calibration data is recorded. There's also a cancel
      in case the calibration attempt wasn't good.
   * When collecting, it should also how a timer that updates 1/s.

## Later
- **Fix the flaky tests** - see "Junk Yard in app/e2e/actions.spec.ts". Junk
  Yard's tests are Duck Locker's now. One cause is gone: the seed switched
  plugs of their own off for a random six hours, so the first test failed when
  the fixture was seeded in that window. Watch whether they still flake.
- **A plug with no Kasa label is "Device E2ESINGL…" on Outlets.** The server
  falls back to the device id (`named: false`), and the app shows it as the
  name; production has one such plug. "Device" is a word the app avoids.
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
- Tile names read "Blackout , No draw" in Chrome: the hidden status text is its own block to Chrome.
