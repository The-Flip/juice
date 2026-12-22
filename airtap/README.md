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
  PM1/2.5/10 (pm9500), light (OPT3004), noise (a mic-derived level file).
- the database's newest **`table_host_cache_data`** row — the firmware-
  **calibrated** metrics, but only updated every ~15 min: CO₂, tVOC and battery
  come from here (direct CO₂ is only intermittently valid; tVOC sysfs is a raw
  signal needing Sensirion's gas-index algorithm), and so does the calibration
  reference below.

It builds one `air_readings`-shaped row per monitor per minute. **light and pm1
are read and buffered but not sent to juice yet** (juice has no column for them);
adding them later is one field in `airtap/readings.py:JUICE_FIELDS` and a column
in juice.

### Calibration

The SHTV4 temperature/humidity read ~2 °C / %RH above the calibrated database
values. airtap learns a per-device offset (`db − sysfs`, relearned at each fresh
15-min database row) and adds it, so the 1-minute series is continuous with, and
anchored to, the calibrated 15-minute values rather than stepping ~2 °C. PM and
noise need no offset (they already match the database).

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
  ~24 h of calibrated 15-min rows from each board's own database, so a window
  missed while airtap or the box was down recovers from the board's own history.

## SSH auth — key first, password self-heal

airtap authenticates with an **ed25519 key** (`AIR_SSH_KEY`). The public half is
installed on each board the first time airtap reads it: key auth is refused, so
airtap logs in once with `AIR_SSH_PASSWORD` over a pty, appends the key to
`~/.ssh/authorized_keys`, and retries. The password is the recovery credential,
never the steady-state one.

> **Reboot caveat to verify on bumper.** These boards may not persist
> `~/.ssh/authorized_keys` across a reboot (overlay/read-only rootfs). That is
> fine *by design* — the self-heal re-installs the key the next time key auth
> fails — but confirm the behaviour on first deploy, and note where the key
> lands. (Standing security item: the boards ship with default root creds and an
> open dropbear on the museum LAN.)

## Running

    uv run airtap --config airtap.toml probe 192.168.2.72   # one-shot diagnostic
    uv run airtap --config airtap.toml run                  # the collector

`airtap.toml.example` documents every setting. Secrets (`AIR_UPLINK_TOKEN`,
`AIR_SSH_PASSWORD`, `AIR_SSH_KEY`) come from the environment.

## Deploying on bumper (beside tap)

    make deploy-air HOST=bumper ACTION=install     # also: status | logs | restart | stop | pull

`scripts/deploy-air.sh` provisions a `airtap` service user (uid 10002), writes
`/home/airtap/.env` from `AIR_UPLINK_URL`/`AIR_UPLINK_TOKEN`/`AIR_SSH_PASSWORD`
in the deploy shell, generates the SSH keypair on first run, syncs the source and
`deploy/airtap/bumper.toml`, and brings the container up with host networking.
The juice side is the token-gated `POST /api/v2/air/ingest` route, which exists
only when `JUICE_INGEST_TOKEN` is set (the same shared secret tap uses).
