# tap

A standalone collector that polls Kasa/Tapo smart plugs **over the LAN**,
buffers every reading to disk, and streams them to a server over a WebSocket.

`tap` imports nothing from `juice`. It knows about hosts, devices, outlets,
watts, volts and amps. It does not know what a machine, an asset tag or a
pinball table is — an outlet alias is an opaque string it copies verbatim.
`tests/tap/test_isolation.py` enforces that.

## Why it exists

juice used to read power through the TP-Link **cloud**, which had three
problems: it needed the WAN for data that never leaves the building; it could
not read newer SMART/KLAP hardware at all (the P316M, EP25, KP125M); and its
poll loop walked devices sequentially over a session with no timeout, so one
hung device stalled every other device for minutes. tap replaced it in
production on 2026-09-16 and the cloud path has since been deleted from juice.

## Running it

```bash
uv sync --extra tap
cp tap.toml.example tap.toml          # edit; or run with no config at all
uv run tap run --buffer-dir ./data/buffer
```

Then open <http://127.0.0.1:8010/>. With no `[uplink].url` configured it runs
standalone: polls, buffers, and shows you what it has. That is a complete,
useful mode — the uplink is additive.

Other commands:

```bash
uv run tap probe 192.168.2.134     # one sweep, with timings
uv run tap devices                # LAN discovery + the resulting roster
uv run tap bench                  # how much headroom the buffer has on this disk (never a live --buffer-dir)
uv run tap relay 192.168.2.134:<child_id> --off   # the server-is-down escape hatch
uv run tap alias 192.168.2.134:<child_id> "Blackout - M0013"   # label an outlet, and read it back
uv run tap status                 # fetch a running tap's status as JSON
```

Credentials come from `KASA_USERNAME` / `KASA_PASSWORD`. The same TP-Link
account works for both device families on the LAN; no separate Tapo login.

## The measurements this is built on

Taken against a real P316M. They are why the code looks the way it does:

| | |
|---|---|
| `Device.update()` (python-kasa's normal path) | **812 ms** — never used |
| `get_child_device_list` | 76 ms — relay state and aliases for all outlets |
| `control_child` → `get_emeter_data` | **14 ms** per outlet |
| `control_child` → `get_energy_usage` | 67 ms — cumulative counters we don't need |
| A six-outlet sweep | ~120–200 ms once the roster is off the critical path |
| Buffer | ~30 bytes/row, ~3.7 GB for 30 days at 48 metered outlets |

The buffer figure is measured, not estimated, and it was wrong here until it
was. An eight-hour run against the P316M above wrote 110 bytes/row — 456 MB/day
and 13.7 GB over a 30-day window at 48 outlets, three times what this table
claimed. The row layout was right about varint-encoded integers and wrong about
everything else: `(device_id, child_id)` is 82 characters of hex, and it was
written on every row. Interning plug identity per day file (the `plugs` table)
brought it to 29.6 bytes/row measured the same way.

That same run is the source of the cadence numbers this design is really for:
27,116 sweeps at a p50 interval of **1001 ms** (p95 1002, p99 1003), 99.2%
coverage, against the cloud recorder's 6–9 s.

### The HS300 is three to five times slower, and that is a floor

The museum fleet — eight HS300 strips and an EP10, 49 metered outlets — sweeps
far slower than the P316M this design was tuned against. Measured over 114 s
with all nine devices polling at once:

| | P316M | HS300 |
|---|---|---|
| outlet listing | 76–91 ms (`get_child_device_list`) | **61 ms** (`get_sysinfo`) |
| per-outlet meter read | **14 ms** | **111 ms** |
| a six-outlet sweep | 120–200 ms | **~670 ms** (p95 ~1050 ms) |

The listing is *faster* than the P316M's, so this is not the network and not
RTT. It is `emeter.get_realtime` specifically — about eight times slower per
call — issued six times in a row.

Neither obvious escape works, and both were tried against the hardware:

- **The strip will not batch.** A single `get_realtime` naming all six
  `child_ids` in its `context` answers with one reading, `slot_id: 0`, and
  silently ignores the rest. juice's cloud collector read one child at a time
  for the same reason.
- **Fan-out buys nothing.** Spreading the six reads over 1/2/3/4 connections
  measures 675 / 626 / 646 / 639 ms. The firmware serialises internally however
  many sockets you address it through — and it holds only five before resetting
  the sixth, the same eviction the P316M shows at a slightly higher limit.

So ~630–670 ms for a six-outlet HS300 sweep is a hardware floor, not a tuning
problem. Connections are already reused (`XorTransport._connect` returns early
when a writer exists), so there is no setup cost left to shave either.

**What it costs is about 7% of the cadence.** Each strip completed ~106 sweeps
in 114 s (~0.93 Hz), and the eight of them do not interfere: the same strip
probed *alone* runs slower (p50 ~870 ms) than it does with eight siblings
polling, so device count is not the variable — one task per device is doing
exactly what it was built to do. The gap is that a sweep p95 of ~1050 ms sits
just above the 1 s interval, so a sweep occasionally overruns and delays its own
successor. The buffer is not implicated: it took 47.7 rows/s against a 49/s
target, and `emeter_total_ms` accounts for essentially the whole sweep. If the
strips ever need real headroom, the lever is a longer interval for the IOT
family, not a faster sweep.

**Connecting to an IOT device drags in `tzdata`.** python-kasa runs a full
`update()` inside `Device.connect()`, and its Time module turns the firmware's
timezone *index* into a `ZoneInfo` on every connect. The museum's strips report
index 13 — `CST6CDT`, one of tzdata's "backward" aliases. Trimmed system tz
databases (Debian slim, Alpine, and at least one developer laptop) ship
`America/Chicago` and drop those aliases, so the lookup raises
`ZoneInfoNotFoundError`, the exception escapes `connect`, and every device is
parked OFFLINE after three failures — indistinguishable from the outside from a
credentials or hardware fault, while `tap devices` goes on listing all of them
happily because discovery never calls `update()`. 19 of the 110 indices the
firmware can report are affected. `tzdata` is therefore a hard dependency of the
`tap` extra, and `tests/tap/test_timezone_data.py` resolves all 110 to keep it
one.

Three hardware facts shape the design:

- **The firmware rejects `control_child` inside `multipleRequest`** (every
  sub-request returns `error_code: -1001`), so outlets are read one at a time.
- **The energy meter refreshes about once a second.** Polling faster returns the
  identical value eight or ten times. 1 Hz is the hardware's rate, not a
  compromise. Among outlets that are actually drawing, consecutive readings a
  second apart differ ~86% of the time, so 1 Hz genuinely resolves change.
- **The strip stalls as a unit.** When one call is slow, calls in flight on
  *other connections* are slow too: 92% of the time against an 8.6% base rate.
  So spreading a sweep over several connections buys nothing for reliability,
  and the device evicts established sessions once about six are open — which is
  its own reason not to. An HS300 evicts at five, and (see above) does not go
  any faster for the extra sockets either.

## Design notes

**One task per device.** This is the whole answer to "one device must not slow
the others": there is no shared loop. Each device has its own task, its own
connection, and its own `asyncio.timeout` budget — 5 s, deliberately *above*
the 1 s interval, for the reasons under "A sweep is never cancelled to meet the
clock" below.

**Day-partitioned SQLite.** The hard part of a 30-day rolling buffer is not
writing it, it is expiring it, and neither SQLite nor DuckDB gives back disk
from a `DELETE` without rewriting the file. One file per UTC day makes retention
`os.unlink` — constant time, complete reclamation, and it still works on a file
too corrupt to open, because the decision is made from the filename. It happens
at 07:00 UTC, while the museum is closed, and reads none of the files it keeps: a
full scan of them holds the writer for over a minute, which the watchdog takes
for a wedged buffer. What a scan learns (row count, time range, last sequence) is
saved in `meta.sqlite`, so a start scans only the files whose last sequence has
moved since: none after a clean stop, today's after a crash. Writes go
through a single-worker thread pool, so a slow disk never stalls a poller.

**The uplink is a cursor tailing the buffer.** There is no separate backfill
path: caught up, the walk produces one small batch a second; after an outage it
produces large batches of old rows. Same code, same ordering, same acks. The
server is the authority on durability — it replies to `hello` with the cursor it
has actually stored, and tap rewinds to it.

That authority includes **`resume_from: null`**, which is an instruction and not
an absence of one: it means "from the start of tap's buffer". A juice restored
from a backup taken before this tap first connected holds no cursor for it and
answers null; a tap that kept its own cursor there would sit on exactly the rows
that juice is missing with nothing ever asking for them. So tap resets to the
start of the buffer and persists the reset, rather than treating null as "no
opinion".

That resend **can duplicate rows**, and this is the one place juice's
"a duplicate is impossible to *send*" rule does not hold. The cursor check in
`commit_ingest_batch` is `cursor <= stored`, and `resume_from: null` means
there is no `stored` by construction; `readings` carries no unique index to
catch the rest. So a tap resending into a juice that has forgotten it will
insert rows that juice may already hold from before the backup. That is the
deliberate trade: a duplicated hour is visible and fixable, a permanent hole in
the history is neither.

The cursor is a **global sequence assigned at commit time**, not a timestamp and
not a per-file rowid. That matters more than it sounds: ordering by day would
lose a sweep that starts at 23:59:59.9 and commits after a faster device has
already pushed the cursor into the next day, and a single future-dated row from
a bad clock would strand everything written after it, permanently. A sequence
handed out by the one thread that writes is monotonic in insertion order, so
nothing can ever land behind the cursor whatever its timestamp says.

The durable cursor advances only over a **contiguous** run of acked batches.
With four batches in flight, acking whichever arrives last would skip the ones
still outstanding — and since the cursor is persisted, no later connection would
ever send those rows again.

`readings` and `live` are separate message types for a reason. Feeding backfill
into a server's live state would replay days of history through overload
detection at wire speed and fire shutdowns for events that ended on Tuesday.

**Lag is measured from the acked cursor, and measured even when nothing can be
sent.** It used to be recomputed only after a send or an empty read; with the
window full — an ack outage, exactly when lag starts growing — the number froze
at its last value (120 s of withheld acks reported as `lag_seconds: 1.6`
throughout). One consequence of the number being honest: an ack stall longer
than `live_max_lag_s` (the server's, 300 s by default) now suppresses live
frames like any other backlog would, and the server reports its collector
silent — which, five minutes into its own writer not answering, it is. The
watchdog reads the lag too: a configured uplink disconnected for five minutes,
or a lag above 30 s that has stopped falling for two minutes (direction, not
distance from an earlier low — a reconnect starts a second backlog above the
first one's), is a warning on the status page. Only ever a warning — a restart
does not fix a server that is down.

**The roster forgets.** `devices` rows are never deleted, but an outlet unseen
for `ROSTER_MAX_AGE` (7 days, measured from the buffer's newest reading rather
than the clock, so a tap that was down for a month comes back with the roster
it had) leaves the roster that is *sent*. A replaced strip would otherwise ride
in every roster frame forever, and after cutover the roster is the server's
only input. The server's projection is additive, so an outlet forgotten early
is re-learned on its next sweep and nothing is unassigned meanwhile.

**A label tap writes is in the roster at once.** juice assigns games by
outlet label, and can ask tap to write one (`set_alias`, beside `turn_on` and
`turn_off`). The label is an opaque string here as everywhere: juice composes
it. Once the strip accepts it, tap patches its cached roster (`note_alias`, as
`note_relay` does for a switch), writes it into the buffer's `devices` table,
and wakes the uplink to send the roster now rather than at its next minute's
check: juice confirms the command by seeing the label. A sweep begun before
the write read the old label and can be committed after it, so the buffer
keeps the written one over any sweep stamped earlier (`Buffer.set_alias`);
without that the label would go old, new, old, new, and the game with it. A
label written in the Kasa app still arrives with the next sweep and the
minute's check.

**Backing off a parked device escalates: 1s, 2s, 5s, 15s, then 60s.** It used
to be a flat 60 s, and eleven hours of real polling showed what that cost.
Sweep losses were perfectly bimodal — 130 single misses, 6 doubles, and 5 holes
of exactly 63 sweeps, nothing in between. The 63-sweep holes were not outages:
three timeouts in a row tripped the offline threshold, tap parked the device for
a minute, and the first re-probe succeeded **every time, all five times**. 315
sweeps were lost to the backoff against 142 to the timeouts that triggered it,
so 69% of all lost data was self-inflicted. A minute is the right patience for a
device that has been unplugged and the wrong patience for a three-second blip;
escalating is both.

Two deliberate consequences. A device that flaps — one good sweep between
outages — now cycles about every four seconds instead of every sixty, so it is
polled far harder than before. That is the point (it is more data), and at a
dozen devices on a LAN it is not a load worth damping, but it is a real change
in behaviour toward visibly sick hardware. And the wait is a gap *after* the
attempt rather than a slot the attempt sits inside: netting the tick's own cost
off the delay, which is right for steady 1 Hz polling, collapsed every step
below the 15 s connect budget to zero and gave a genuinely dead device four
back-to-back reconnects instead of an escalating wait.

**Small errors recover in place; major flaws exit.** A sweep timeout, an offline
device, a dropped connection, a full write queue — all recover, all counted, all
visible on the status page. An unwritable buffer, a corrupt database, a wedged
write path or a stalled event loop exits non-zero and lets the supervisor
restart a clean process, which rebuilds its state from the buffer on disk.

**Exactly two log lines per outage**, one entering and one leaving. At 1 Hz
across a dozen devices, a per-tick log line is a million lines a day.

**A failure below the offline threshold is reported when the device recovers**,
rate-limited to one line a minute with the suppressed count riding along. That
gap was found the same way as the buffer sizing: eight hours of real polling
dropped 132 sweeps and logged exactly one of them, because the other 131 never
crossed the threshold and the DEBUG line for them is invisible at the default
level. Reporting on recovery rather than on the failure is what keeps an outage
at two lines — a device on its way offline never recovers to trigger it.

**The outlet roster rides in the idle time, not in the sweep.** A sweep reads
meters only; `get_child_device_list` — relay state, aliases, protection status —
runs after it, in whatever is left of the second, and its result serves the next
sweep. If there is no room the previous roster carries over, so relay state and
alias go stale by a sweep or two while power stays live. That is the right way
round: juice decides on power.

Measured over 20 minutes on a real P316M, 1,195 sweeps: the roster costs p50
98 ms against p50 18 ms for an outlet's meter, so inside the sweep it was ~40%
of the work for one call in seven. Outside it, the sweep runs p50 159 ms, every
sweep completes, no reading waits more than 2.2 s to be replaced, and the roster
is skipped 0.67% of the time — never more than three sweeps stale.

The margin is a *fraction* of the interval, not a constant, so a configured
sub-second interval cannot silently disable the refresh forever. And because a
frozen roster does not fail a sweep — power keeps flowing, every reading looks
current — `ROSTER_STALE_THRESHOLD` consecutive misses log a rate-limited
warning, `roster_skips` / `roster_failures` / `roster_age` are on the status
page, and a relay tap switches itself is written straight into the cache rather
than waiting to be told about it.

**But a roster that never refreshes is a device we have lost, and that is an
outage.** The trade above is stale relay state *while power stays live*. In
September 2026 five museum strips stopped accepting the legacy protocol on TCP
9999 while still answering discovery and ping. The refresh was refused, every
emeter read failed and was swallowed into a null — and the sweep still
*succeeded*, so the device stayed ONLINE, kept shipping a full live row per
outlet carrying a relay nobody had verified in hours, and the server reported
nothing wrong at all. The museum opened twice with twenty machines dark. Two
rules close it, and both are needed:

- **A sweep that measured nothing is not a success** (`measured_nothing`). Every
  metered outlet null means every round trip failed; only cached fields came
  back. It goes through the ordinary failure path, so `OFFLINE_FAILURE_THRESHOLD`
  governs and one blip still rides out — ~3 s to park. A measured *zero* is a
  measurement, so an all-off strip is never mistaken for a lost one.
- **`ROSTER_FAILURE_THRESHOLD` consecutive refresh *failures* park the device.**
  Failures only: a skip is a refresh we chose not to attempt and must never park
  anything. This is the only rule that can see a **meterless** device — an EP10
  issues no meter read at all, so it would otherwise sweep "successfully" forever
  off a frozen roster.

The buffer keeps none of a frozen relay: a hollow sweep goes down the failure
path, and a failed sweep is never submitted, so the blips that ride out are
simply absent and `record_gap` marks the park. Nothing has to rewrite rows after
the fact — the buffer is append-only and the gap row is how it says "we do not
know".

A meterless device whose control port accepts a connection but whose refreshes
keep failing will **cycle**: the reconnect probe fetches a fresh roster and ends
the streak, then `ROSTER_FAILURE_THRESHOLD` failures later it parks again. Each
cycle is two log lines and a gap row, and juice sees it unreachable and back.
That is deliberate — every reconnect really did read the device — and the
cycling itself is the signal to go and look at it.

One consequence worth knowing about: a **total** LAN partition used to produce
hollow-but-successful sweeps, so `last_ok` kept advancing and the watchdog never
fired. Now every device parks, no sweep succeeds, and `NO_SWEEP_FATAL_SECONDS`
restarts the process roughly every 3.5 minutes until the network comes back.
That is the honest reading of "no device has been read for 120s" and it is
cheap — state rebuilds from the buffer on disk — but it is a restart loop during
a router outage, and `test_every_device_parked_eventually_exits` pins it so
nobody removes it by making a hollow sweep look successful again.

**A sweep is never cancelled to meet the clock.** `[polling].sweep_budget_seconds`
defaults to 5 s, well above the 1 s interval — the config used to *refuse* that
arrangement and now permits it deliberately — because cancelling throws away every outlet that had
already answered. The strip seizes for ~0.6 s every ten seconds or so and
occasionally for 2 s: measured, an 0.8 s budget turned those into whole
discarded sweeps — 60 readings lost in ten minutes where letting them finish
lost none. Sweeps still cannot pile up, because `run` polls one at a time and an
overrunning sweep simply delays its own successor. What the budget is left doing
is bounding a device that has genuinely hung.

**Every sweep is timed in three parts** — the outlet listing, the sum of the
per-outlet meter reads, and the slowest single one — because the interesting
question about a slow sweep is *which kind* of slow. With `n` outlets, a slowest
read near `total / n` is a uniformly inflated sweep (network or firmware); one
near `total` is a single outlet stalling (a plug). `duration_ms` alone cannot
separate those, and neither can the phase a timeout dies in: production showed
six consecutive timeouts landing at `emeter[3/6]`, `[5/6]`, `[5/6]`, `[6/6]`,
`[6/6]` and `[3/6]` — always the back half, never outlets 1 or 2, which is
what a budget running out looks like rather than a specific outlet hanging.

Measured against the real P316M over 40 sweeps, with three outlets drawing:
the listing costs p50 91 ms and the six outlet reads p50 17 ms each, so the
listing alone is about 40% of a median 222 ms sweep. No outlet is reliably
slower than another — every one of them spikes to 90-150 ms occasionally, and
whichever catches a spike owns that sweep. That is why the slowest-outlet share
runs p50 0.22 against a uniform baseline of 1/6, with p95 0.53: on this
hardware a share near 0.5 is ordinary noise and only something near 0.9 is a
genuine stall.

**A cancelled sweep records which round trip it was on.** The budget cancels
from outside, so the `TimeoutError` that reaches the poller carries no message
at all — `last_error` read `"TimeoutError: "` for all 132. The adapters now
leave the phase (`get_child_device_list`, `emeter[3/6]`) on the device for the
poller to attribute the failure to, because "the connect is slow" and "outlet 5
hangs" want different fixes. Failed attempts are also timed into their own
percentiles: folding them into the success latency would flatter a fleet that
fails fast, and dropping them — the old behaviour — censored the slow tail out
of the very p95 you would use to size the budget.

## Deployment

`Dockerfile.tap` and `compose.tap.yml` in the repo root. Pick a profile — there
is no default, because silently choosing a networking mode for you is how you
end up debugging why discovery finds nothing:

```bash
mkdir -p ./data/tap && sudo chown -R 10001:10001 ./data/tap   # tap runs as UID 10001
docker compose -f compose.tap.yml --profile host   up -d      # discovery works
docker compose -f compose.tap.yml --profile bridge up -d      # pinned devices only
```

**LAN discovery is a UDP broadcast and does not cross Docker's default bridge.**
Host networking makes discovery work but has no port mapping and does not exist
on Docker Desktop for macOS. Bridge networking works anywhere but needs every
device pinned in `tap.toml` — a supported configuration, not a degraded one.

Flash wear is worth a thought: ~125 MB/day of sustained small writes at 48
metered outlets will destroy a microSD card in months. Use an SSD.

### The museum box

`bumper` runs tap for the museum. `make deploy-tap` (`scripts/deploy-tap.sh
bumper`) installs it, updates it, and is safe to run again: with nothing
changed the rsync is a no-op, the image build is a cache hit and the running
container is left alone; a changed `tap.toml` recreates it (a single-file bind
mount pins the old inode, so nothing short of that would reach the process).
It deploys the **working tree**, and stamps what it shipped:

```bash
make deploy-tap                    # install or update; prints the status when healthy
make deploy-tap ACTION=status      # what is deployed, restarts, devices, buffer, uplink
make deploy-tap ACTION=logs        # docker logs -f
make deploy-tap ACTION=restart     # or stop
make deploy-tap ACTION=pull DAYS=2026-09-13   # logs + a snapshot of that buffer day → pulls/bumper/
```

Everything lives in the home directory of a `tap` service user (uid 10001 —
the same uid the image runs as, so files the container writes are owned by a
real named user on the host and nothing ever needs a chown):

    /home/tap/app/        synced source and deploy/tap/compose.yml
    /home/tap/tap.toml    deploy/tap/bumper.toml, committed — no secrets in it
    /home/tap/.env        KASA_* and TAP_UPLINK_*, from the deploying shell's environment
    /home/tap/buffer/     one SQLite file per UTC day, 30 days
    /home/tap/logs/       tap-YYYY-MM-DD.log, one per UTC day, 365 days
    /home/tap/DEPLOYED    git sha (+dirty), time, deployer

The deploying user needs passwordless sudo on the box (the script provisions
the user as root and writes the home as `tap`) and docker-group membership; it
is added to the `tap` group, so `less /home/tap/logs/tap-<day>.log` works over
plain ssh. The status page is deliberately on the museum LAN,
<http://192.168.2.213:8010/> (read-only; the relay is a CLI on purpose) — the
`[web] host` line in `bumper.toml` is what opens it up. `docker logs` is rotated (5 × 20 MB) and is only the
convenience copy; the day files are the record (stamped in UTC, like their
names), and `[tap] log_dir` is what turns them on. Secrets go to `.env` from
the deploying shell; a shell that lacks a pair the box already has is refused
rather than silently dropping it (`DEPLOY_TAP_UNSET=1` to mean it).

bumper sits on the fleet's subnet, so it uses host networking and discovery
finds everything. The known strips are **pinned as well** in `bumper.toml`:
discovery adds and refreshes, but a discovered device that stops answering is
dropped from the roster after three rounds, whereas a pinned one stays and reads
OFFLINE. On a box meant to run unattended for months a dead strip should be a
visible row, not an absence. It runs standalone until an uplink is configured
(`TAP_UPLINK_URL`/`TAP_UPLINK_TOKEN` in the deploy environment, then
`make deploy-tap` again); the server's cursor decides where upload starts, so
whatever is still in the buffer — the last 30 days — is uploaded rather than
lost. Standalone for longer than that, and the oldest days are pruned before
any server sees them. Docker only *reports* health — tap exits on
anything fatal and is restarted, and `status` shows a 503 as unhealthy, but a
container that is up and not polling will not be restarted for you.

## Known gaps

- ~~**The IOT adapter is unverified against real hardware.**~~ Verified against
  nine devices on the museum LAN — eight HS300 strips and an EP10, 49 outlets.
  The call shapes were right, and the identity question this gap was really
  about is settled: a local `get_sysinfo` returns the same 40-hex `deviceId` the
  cloud reported, with `00`..`05` child ids, so local readings land on the same
  plugs as the cloud-era history rather than forking. What first contact did find was the
  `tzdata` trap and the sweep latency above, neither of which was a call shape.
- `energy_wh` means different things on different families (lifetime on an
  HS300, likely a period counter on the P316M). tap ships the raw integer and
  builds nothing on it.
