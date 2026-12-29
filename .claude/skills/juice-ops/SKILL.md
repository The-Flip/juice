---
name: juice-ops
description: Operational runbooks for juice — FlipFix OAuth admin setup, obtaining Qingping cloud API credentials, recovering after moving a machine to a different outlet, pulling production data to dev, and what to watch on the tap collector in production.
---

# juice operational runbooks

One-time setup procedures and occasional recovery runbooks. Everything here is
external-system work (FlipFix admin, the Qingping developer portal, the Kasa app)
or a scripted operation — none of it is derivable from this codebase.

## FlipFix Admin Setup

Juice uses FlipFix as its OAuth2/OIDC provider. To wire up a new deployment:

1. **Create OAuth Application** at `/admin/oauth2_provider/application/`:
   - Name: Juice Dashboard
   - Client type: Confidential
   - Grant type: Authorization code
   - Redirect URIs: `http://localhost:8000/callback` (dev) / production URL
   - Skip authorization: Yes
   - Algorithm: RS256

2. **Create Capability** at `/admin/oauth/appcapability/`:
   - Application: Juice Dashboard
   - Slug: `control_power`
   - Name: Control Power
   - Description: Turn pinball machines on and off

3. **Grant Capability** at `/admin/oauth/appcapabilitygrant/`:
   - User: (each user who should control power)
   - Capability: Control Power

The resulting credentials go in `OAUTH_CLIENT_ID` / `OAUTH_CLIENT_SECRET`, with
`OAUTH_PROVIDER_URL` pointing at the FlipFix base URL.

## Recovering after moving a machine to a different outlet

Machine → outlet assignment is driven entirely by the Kasa outlet alias, so a move
is fixed by relabelling, not by editing juice.

1. In the Kasa app, rename the **new** outlet to include the machine's asset tag, e.g.
   `Star Trip - M0009`.
2. tap notices the relabel on its next device sweep and re-sends its `devices` roster;
   juice's roster projection assigns the machine to the new outlet. The machine's stale
   copy on the old (now-offline) outlet is hidden automatically — `handle_machines` drops
   an offline duplicate when the same machine also appears on an online outlet.
3. Verify on the dashboard, or on tap's status page (`http://bumper:8010`, or its
   `/api/status` JSON), which lists every outlet with the alias tap read from the device.
   `uv run juice doctor --db <copy>` against a fresh `make backup` shows the old
   outlet under "Machines on more than one outlet" until its assignment is closed.

## Air collection on bumper (airtap)

Air data comes from the **LAN**, not the Qingping cloud: the `airtap` collector on bumper
reads each monitor over SSH once a minute and POSTs to juice's `/api/v2/air/ingest` (gated
by `JUICE_INGEST_TOKEN`, the same secret tap uses). Deploy/operate it like tap:

    make deploy-air HOST=bumper ACTION=install     # also status | logs | restart | stop | pull

Secrets come from the deploy shell's environment (or repo-root `.env`): `AIR_UPLINK_URL`
(juice's ingest URL), `AIR_UPLINK_TOKEN` (= `JUICE_INGEST_TOKEN`), and `AIR_SSH_PASSWORD`
(the monitors' root password). The monitors run a read-only rootfs, so an ssh key can't be
installed — airtap authenticates by password into one multiplexed SSH master per board.
`airtap probe <ip>` reads one monitor and prints what it got. See `airtap/README.md`.

The Qingping **cloud** poll is retired; `serve` no longer uses `QINGPING_APP_KEY/SECRET`.
Those remain only for the manual `uv run juice air-discover` diagnostic below.

## Getting the Qingping App Key / Secret (cloud diagnostic only)

`QINGPING_APP_KEY` / `QINGPING_APP_SECRET` are the **OAuth App Key/Secret** for Qingping's
cloud-to-cloud API. One pair covers the whole account (all bound monitors), not one per
device. Only `air-discover` uses them now. To obtain them:

1. **Qingping+ account with monitors bound.** Install the **Qingping+** app, create an
   account, and add each monitor to it so it reports to the Qingping cloud. A device in
   **HomeKit mode** is *not* reachable via the cloud API — keep it in Qingping+ mode.
2. **Register as a developer** at https://developer.qingping.co/ using that same account.
3. **Apply for cloud-API access.** On the console find *Access management* / *permission
   apply* (https://developer.qingping.co/personal/permissionApply) and request the OAuth /
   cloud-to-cloud ("device access") permission. This can need approval — if the option
   isn't visible, email **support@qingping.co** with your account + device MACs.
4. **Copy the credentials** from the *App information / Access management* page: App Key →
   `QINGPING_APP_KEY`, App Secret → `QINGPING_APP_SECRET`. Put them in `.env`/`.envrc`.
5. **Verify:** `uv run juice air-discover` — it mints a token against `oauth.cleargrass.com`
   and lists each monitor. An auth error here almost always means the cloud-API permission
   (step 3) hasn't been granted yet, not a code problem.

> Portal docs are mostly behind login and the exact menu labels shift between revisions, so
> step 3 is the part most likely to look slightly different than written.

## Pulling production data to dev

Both scripts read `JUICE_PROD_URL` (e.g. `https://juice.theflip.museum`) and
`JUICE_BACKUP_TOKEN` from `.env`. See `CLAUDE.md` for what `GET /api/backup` does and
why the token is a credential.

- `make backup` → `scripts/backup-prod.sh`: pulls a timestamped snapshot to
  `data/backups/` and verifies it opens. `make backup DAYS=2` keeps only the
  last two days of raw readings (everything else whole): use it to diagnose
  assignments or the roster, since a full copy is many GB.
  Full copies only with the museum closed: one froze production for 38 s on
  2026-12-20, since the copy is staged on the volume the live database writes to.
- `make archive` → `scripts/archive-readings.py`: keeps every raw reading in
  `data/archive/readings-YYYY-MM.parquet` (UTC months), with the other tables
  beside them. Run it nightly: it pulls the days since the last run, adds what
  is new, checks the result against juice's own hourly counts, and deletes the
  backup it pulled. It refuses a catch-up of more than 7 days unless told
  `DAYS=N`, and `FROM=data/backups/juice-<ts>.duckdb` archives a backup already
  here. juice does not know about the archive: if this stops for longer than
  `JUICE_RAW_RETENTION_DAYS`, production prunes readings nobody has saved.
- `make pull-prod` → `scripts/sync-prod-to-dev.sh`: pulls and replaces the
  local dev `juice.duckdb` (keeping `juice.duckdb.bak`). Refuses to overwrite
  a DB held open by a local `juice serve` unless `--force`.

## The daily performance check

juice measures its own speed (`juice/perf.py`) into the `perf_hourly` table,
which the nightly archive on alfred carries off with the rest. At 5:00 AM
`~/projects/theflip/juice-archive-alert.py perf` there judges the last 24 hours
and emails only if a limit is broken or measurements are missing. By hand:

    uv run juice perf-report --tables data/archive/tables/2026-12
    uv run juice perf-report --db data/backups/juice-<ts>.duckdb --hours 48

The report details only what broke; `--full` details every limit.

It exits 0 when all is well, 1 when a limit is broken, 2 when measurements are
missing or more than 3 hours old. "Worst hour" is where to look in the Railway
log.

| Limit | What it usually means |
|---|---|
| Freeze, none over 2 s | Heavy work on the event loop, or the disk held up by a full backup. The log says `event loop stalled` |
| Requests, 95% within 1 s a route | That route's queries; `make perf` and `tests/perf/` are the tools |
| Power command, 95% within 1.5 s | tap or a strip retrying: `tap control:` lines, then `make deploy-tap ACTION=status` |
| Gap in live readings, none over 5 s | A freeze, or the connection to bumper; overload protection is blind past 10 s |
| Saving readings, average under 250 ms | Disk, or a pinned transaction (the last row) |
| Every-minute update, none over 30 s | A query reading the whole table, or a tap catching up after an outage, which is normal |
| First update after a start, none over 100 s | It reads a database not yet in memory, so 45 s is normal; more is the row above |
| CPU, average under 3 | The same, or something new running all the time |
| Unfinished transactions, none over 50 MB | A connection left on an undrained result: `Store.settle` |

A full backup (no `DAYS=`) freezes juice, so expect an email after one.

## The tap collector in production

juice has one collector: the tap daemon on bumper, streaming readings, roster,
live state and power control over `/api/v2/ingest`. Production cut over on
2026-09-16; the TP-Link cloud path and its rollback were removed afterwards, so
there is nothing to flip. `serve` refuses to start without `JUICE_INGEST_TOKEN`.
Read the tap sections of `CLAUDE.md` for the design; this is what to watch.

**Health, in this order:**

- bumper is up and connected: `make deploy-tap ACTION=status` shows every
  strip `online` and `uplink: … connected=True`, with `lag` a few rows, not
  thousands.
- Railway log at boot: `tap collector: N plugs, M assigned, K FlipFix machines;
  waiting for a tap`, then `ingest: tap bumper … connected` and `tap control:
  bumper can now take commands`. bumper reconnects within seconds of a
  redeploy; until it does, and for the first 15 s after boot in any case,
  `/api/v2/floor` carries one `collector_offline` entry and the machines read
  `unreachable` — the honest state, not a fault. If tap connects but has a
  backlog to send first, the entry reads `collector_silent` instead (tap sends
  no live frames while more than 5 minutes behind); commands work in that
  state, the tiles do not move.
- Every 5 min two summary lines sit together: `ingest: tap bumper | … rows/s |
  commit avg …` (tens of ms; `pinned` flat near zero) and `tap live: N frames,
  M applied, … dropped for skew, … superseded, … rows for unknown outlets, …
  devices offline; gaps p50 … p99 … max …; N ever over the 10s overload bound
  (cumulative); M outlet absences`. A non-zero skew count or a growing
  unknown-outlet count is the first thing to chase.
- A power command logs `tap control: <id> ok from bumper in N ms`; a few
  hundred ms is normal.

**Overload protection.** `JUICE_OVERLOAD_PROTECTION` was set to `shadow` for
the cutover and back to `live` on 2026-09-17 12:37Z, after a full open→close
day on tap with every command answered. Detection runs from tap's 1 Hz live
frames; its window refuses to fire across a hole wider than 10 s
(`overload.MAX_GAP_S`), a bound picked from a LAN measurement plus headroom
for the WAN — one the real path cannot meet would refuse every window and
silently disarm protection. The coverage evidence is on the `tap live:` line:
the `gaps …` tail (p99 well under 10 s, over-bound count not climbing; absences
are parked devices and do not count) and the frame count per 5-minute window
(299 is 1 Hz; 293–295 is a window holding one of the ~50/day Railway-edge
reconnects, each ~1–2 s of missed frames; the cutover ran 32 h at 298–299 with
0 skew before the flip).

**The fuse watch (on trial).** Alerts go to Discord and the game's history; it
switches nothing off. A stuck load is posted again every 10 minutes while it lasts
and once when it is over; only the first makes a history row. A game with no
limits is not watched. To see and change
limits on production, with `JUICE_PROD_URL` and `JUICE_INGEST_TOKEN` set:

    uv run juice fuse-limits show
    uv run python scripts/fit-fuses.py --out limits.json   # from data/archive, ~1 min
    uv run juice fuse-limits push limits.json --note "why"
    uv run juice fuse-limits set M0003 --play 95 --note "new coils"
    uv run juice fuse-limits set --all --margin 1.3        # fewer alerts

Read the "highest moments" the fit prints before pushing: a fault nobody noticed
looks like hard play there. Add it to `FAULTS` in the script and fit again.
Changes apply at once, and old limits stay in the table. To review the trial,
compare the `fuse` and `stuck_load` rows of `power_events` with FlipFix.

**Env vars that no longer do anything**: `JUICE_COLLECTOR`, `JUICE_TAP_SHADOW`,
`JUICE_INGEST_SKIP_TO`, `KASA_USERNAME`, `KASA_PASSWORD` (tap has its own copy
of the Kasa credentials in `deploy/tap/`). Remove them from Railway when
convenient; juice ignores them (click reads the environment only through a
declared option, and these have none).

**What a clock problem looks like**: commands refused as `expired` ("check the
clock on the tap box") long before the live projection's 120 s skew guard
trips. Fix the time on bumper; nothing on juice's side is wrong.
