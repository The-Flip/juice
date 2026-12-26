# Calibration labelling

`TODO.md` item 7. juice's state detection is to be improved, and that needs
labelled data: someone tells juice "this game is in attract / being played /
abandoned, from now", and juice keeps the readings that covered. This item
**collects** that data. Using it — re-deriving thresholds, a better
classifier, replacing `auto_calibrate` — is the work it feeds, not this.

## Background

A game's calibration today is two cut-offs on one number, the **RSD**
(relative standard deviation: how much the draw wobbles over its last ~30
readings, as a percentage of the average). Abandoned barely wobbles, attract
wobbles a little, play wobbles a lot because solenoids fire.
`calibrations(machine_id, idle_max_rsd, play_min_rsd)` holds the cut-offs,
derived unlabelled from the last hour of readings by `auto_calibrate` (v1's
`handle_calibrate`). v2 reports only `calibrated: bool`. Nothing stores labels.

RSD is a classifier detail. **It does not appear on a screen**; the cut-offs
appear only in plain words behind a collapsed "Details".

## Decided (December 2026)

1. **The three labels are `attract`, `playing`, `abandoned`** — the
   vocabulary's words (`status_vocabulary.md`). "Idle" is the retired name for
   abandoned.
2. **The open session lives on the server.** Start, stop, switch and cancel
   are writes; `started_at` is juice's clock. A reload, a phone that slept, or
   a second device all see the same session and the same timer. The app ticks
   the timer once a second from `started_at`, through the injected clock.
3. **Switching closes and keeps** the open segment and opens the next, in one
   transaction. **Stop** keeps. **Discard** (the API's cancel) marks the segment discarded (never
   deletes it); discarded segments count for nothing.
4. **A forgotten session is discarded.** One still open after 60 minutes is
   closed as discarded by the minute's housekeeping; so is one whose game
   leaves the outlet it started on, even for a moment and back (the
   `assignments` history, not only the floor now), or turns up on another
   outlet while the old one's strip is out of reach. A "playing" label left
   running overnight would poison exactly the data this collects.
5. **Several games may calibrate at once**, one open session per game — start
   attract on a whole row and walk away.
6. **Time counts kept segments, drawing time only** (≥ `OFF_WATTS`). Relay
   off, or strip unreachable, is not labelled data. Until a segment's samples
   are copied (below), its wall-clock length stands in.
7. **Who:** anyone who can control power (`control_power`), as for Edit floor
   map. Logged out there is no menu item and the routes answer 401.

## Storage

    calibration_segments(segment_id, machine_id, plug_id, label,
                         started_at, ended_at, started_by,
                         discarded_at, discard_reason, samples_copied)
    calibration_samples(segment_id, ts, watts, relay_on)

Raw `readings` are pruned at 90 days, so a label pointing at a time range
would lose its data. A closed, kept segment's readings are **copied** into
`calibration_samples` by the rollup worker, each minute, once it has been closed for
60 s — readings arrive on their own channel and can lag, or land later still
in a backfill after a tap outage. 10 minutes at 1 Hz is 600 rows. The backup
carries both tables, which is the export for now. A copy tells the stream, as
a change of session does: measured, a segment's minutes can change.

**A known limit: two clocks.** A segment's bounds are juice's clock, and the
readings copied into it are stamped by tap's. A tap whose clock is off by *n*
seconds moves *n* seconds of readings across each boundary, into or out of the
label. Both run NTP, and a live frame more than 120 s off is dropped and
logged, so in practice that is well under a second of a ten-minute segment.
Not corrected; the samples keep their own timestamps, so a future trainer can
trim a margin at each end if it ever matters.

## API

`api_v2.md` §6, "Calibration", is the contract: the floor's games with their
kept `seconds` per label and any running `session`; one game's, with its
`thresholds` and recent `segments`; `PUT` / `POST …/stop` / `DELETE` on its
`session`; and a `calibration` frame on the stream. The app shows minutes;
the wire carries seconds.

## Screens

- **Gear menu → Calibration** (`/calibration`): the floor's games, three
  minute columns (Attract, Playing, Abandoned); a running session shows its
  label and timer. Games with a 0 under any label first, then the rest, each
  by name (the API sends them by name; the app orders them). Unmetered games listed greyed, with a dash for each label
  and the reason ("No meter"). The minute headers stand on their side. The
  whole row opens the game's calibration screen, whose title links on to the
  game's page.
- **`/calibration/:assetId`**: what juice thinks the game is doing now
  (Attract / Playing / Abandoned / Powered) and whether it is calibrated —
  the check that matters while labelling; three Start buttons; while running,
  Stop, Discard and Switch to the other two, with an mm:ss timer ticking each
  second; a warning while it is not counting ("not drawing", "can't reach");
  recent segments.

## Slices

1. **Server**: tables, store, the five routes with `@access`, the SSE event,
   the minute's copy and the 60-minute discard, `api_v2.md`, `wire.py`,
   `api_v2.schema.json`. Tests: switch is atomic; cancel is excluded; the copy
   waits for late readings; the cap; the game moving outlet; retention leaves
   samples alone.
2. **App, list and gear item.** Playwright first: logged in, gear → Calibration,
   the floor's games at 0/0/0; logged out; empty.
3. **App, game screen.** Start, the timer ticking (fake clock), switch, stop
   (minutes rise), cancel (they don't), reload mid-session, not drawing, a
   refused start.
4. **Seed** a few labelled segments in `tests/e2e/seed.py` (`CALIBRATED`):
   Monopoly kept under all three labels, Godzilla under two with one session
   discarded and one forgotten, the kept ones in the trailing 1 Hz hour. The seed copies the
   kept ones' readings itself, since the fixture server runs no housekeeping.

Each slice gets its `app-reviewer` pass before it is done.
