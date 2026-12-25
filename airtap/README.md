# airtap — the LAN air-monitor collector

airtap reads the museum's Qingping air monitors over the local network once a
minute and ships the readings to juice. It is the air-side sibling of `tap`
(which does the same for Kasa power strips) and it **replaced juice's Qingping
cloud poll**: the monitors keep recording to their own local database and expose
live sensor values over sysfs even when their path to Qingping's cloud is dead,
so the LAN is a strictly better source.

Like `tap`, airtap **imports nothing from `juice`** (enforced by
`tests/airtap/test_isolation.py`); its only coupling is the small JSON body it
POSTs, whose shape juice duplicates on its side.

## What it reads, and the two cadences

Each monitor is a Rockchip/BusyBox board running a Qt app, dropbear SSH, and a
local SQLite database (`/userdata/etc/Snow2.db`). airtap reads two things per
minute over one multiplexed SSH connection:

- **sysfs nodes** — live, every minute: temperature & humidity (SHTV4),
  PM1/2.5/10 (pm9500), light (OPT3004), noise (a mic-derived level file), and
  battery (`/sys/class/power_supply/battery/capacity`).
- the database's newest **per-metric** rows (`table_co2e_data`,
  `table_tvoc_data`, `table_temp_data`, `table_humi_data`, …, joined on their
  shared timestamp) — the firmware-**calibrated** metrics, updated every ~15 min:
  CO₂ and tVOC come from here (direct CO₂ is only intermittently valid; tVOC
  sysfs is a raw signal needing Sensirion's gas-index algorithm), and so does the
  calibration reference below.

  > airtap deliberately does **not** read `table_host_cache_data`. That table is
  > the device's *pending-upload-to-the-Qingping-cloud queue*: it fills at each
  > 15-min mark and the device empties it the moment it reaches the cloud. A
  > cloud-connected board therefore holds ~no rows there, so reading it lost
  > CO₂/tVOC on every minute between the marks (and the self-heal recovered
  > nothing). The per-metric tables are retained ~24 h regardless of cloud sync.

It builds one `air_readings`-shaped row per monitor per minute. **light and pm1
are read and buffered but not sent to juice yet** (juice has no column for them);
adding them later is one field in `airtap/readings.py:JUICE_FIELDS` and a column
in juice.

### Calibration

The SHTV4 temperature/humidity read ~2 °C / %RH above the calibrated database
values. airtap learns a per-device offset (`db − sysfs`, relearned at each fresh
15-min per-metric row) and adds it, so the 1-minute series is continuous with, and
anchored to, the calibrated 15-minute values rather than stepping ~2 °C. PM and
noise need no offset (they already match the database). The offset lives in
memory, so a restart starts with none; rather than ship ~2 °C of uncalibrated
sysfs until the next fresh mark, a cold start primes each field from the latest
*retained* mark at once (even one older than the freshness window — any
calibration beats none), and the next fresh mark refreshes it.

## Robustness

- **Multiplexed SSH** (OpenSSH `ControlMaster`): one persistent connection per
  board, reopened transparently if it drops. Every read is bounded by
  `ConnectTimeout`, `ServerAlive*` and an outer `asyncio.wait_for`.
- Monitors are read **concurrently**; one slow or dead board only loses its own
  row for that minute.
- The scheduler is aligned to the wall-clock minute and **non-overlapping** — a
  long cycle skips to the next boundary rather than stacking.
- **Durable local buffer** (`airtap/buffer.py`, SQLite): a row is marked `sent`
  only after juice acknowledges it (2xx), so a juice deploy or a network blip
  loses nothing. juice dedupes on `(ts, mac)`, so a replay after a lost ack is
  harmless.
- **Gap self-heal**: on startup and every few hours, airtap pulls the last
  ~24 h of calibrated 15-min rows from each board's own per-metric tables, so a
  window missed while airtap or the box was down recovers from the board's own
  history (battery, a live sysfs value, is not in those rows, so recovered rows
  carry no battery).

## SSH auth — password into a multiplexed master

airtap authenticates by **password** (`AIR_SSH_PASSWORD`). A key is not an
option: these boards run a **read-only squashfs rootfs**, so `/root/.ssh` can't
be created (confirmed on bumper, 2026-12-22 — `mkdir: Read-only file system`),
their stock dropbear reads `authorized_keys` only from there, and
`/etc/default/dropbear` is read-only too. Nothing airtap can write survives, so
a key can never be installed.

dropbear only takes a password on a tty, so airtap opens **one persistent master
connection per board** by driving the password through a pty once
(`ssh -M -N -f`, host key recorded `accept-new` into a per-device
`known_hosts`). Every per-minute read then reuses that master's socket with
`BatchMode=yes` — no handshake, no auth, and it fails fast (ssh exit 255) if the
master has died, at which point airtap reopens it and retries. The master
persists 15 minutes idle, so a crashed airtap leaves nothing lingering.

> Standing security item (not fixed here): the boards ship with default root
> creds and an open dropbear on the museum LAN.

## Running

    uv run airtap --config airtap.toml probe 192.168.2.72   # one-shot diagnostic
    uv run airtap --config airtap.toml run                  # the collector

`airtap.toml.example` documents every setting. Secrets (`AIR_UPLINK_TOKEN`,
`AIR_SSH_PASSWORD`) come from the environment.

## Deploying on bumper (beside tap)

    make deploy-air HOST=bumper ACTION=install     # also: status | logs | restart | stop | pull

`scripts/deploy-air.sh` provisions a `airtap` service user (uid 10003), writes
`/home/airtap/.env` from `AIR_UPLINK_URL`/`AIR_UPLINK_TOKEN`/`AIR_SSH_PASSWORD`
in the deploy shell, syncs the source and `deploy/airtap/bumper.toml`, and brings
the container up with host networking.
The juice side is the token-gated `POST /api/v2/air/ingest` route, which exists
only when `JUICE_INGEST_TOKEN` is set (the same shared secret tap uses).
