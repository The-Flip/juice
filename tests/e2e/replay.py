"""Replay a day of production readings through tap's real uplink into juice.

`tap` cannot be deployed to the museum for a few days, so the only honest
source of realistic ingest traffic is production's own history. This reads a
chosen day out of a `make backup` snapshot, reshapes it into what tap would
have collected, and pushes it through the **real** `tap.buffer.Buffer` and
`tap.uplink.Uplink`. Nothing below the device seam is faked, so the receiver is
exercised against the actual client's cursor, ack, window and reconnect
behaviour rather than against a convenient stub.

Two reshapings are needed, and both are deliberate rather than incidental:

**Relay state has to be inferred**, because juice's `readings` table has never
had a column for it. The cloud recorder's own write conventions are the key:
relay off writes all zeros, on-but-unmetered writes all NULLs, and on-and-metered
writes real values. So an all-zero row means off and everything else means on --
`watts > 0` would be wrong, because on 2026-09-02 5% of rows are a live outlet
drawing nothing, and calling those "off" would invent thousands of state changes.

**The cadence has to be raised to 1 Hz.** Production recorded at a p50 of 6.7 s
because the cloud recorder polls devices sequentially; tap polls at 1 Hz. Held
values fill the gaps, which is what makes this a ~4.2M row day rather than a
215k row one -- and that volume is the entire point of the exercise.

    uv run python -m tests.e2e.replay --source data/backups/juice-....duckdb \
        --day 2026-09-02 --url http://127.0.0.1:8099/api/v2/ingest --token devtoken

Work on a copy of the target database, never on `juice.duckdb` itself.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import logging
import sys
import time
from collections import defaultdict
from collections.abc import Iterator
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from datetime import time as clock
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb

from tap.buffer import Buffer
from tap.config import Config, UplinkConfig
from tap.device import DeviceState, OutletReading, Sweep
from tap.health import Health, OutletHealth
from tap.uplink import Uplink

log = logging.getLogger("replay")

# Past this, an outlet is treated as having stopped reporting rather than as
# holding steady. Production's p99 gap is 61 s, so this changes almost nothing
# in normal operation -- but without it a plug that went offline for six hours
# would be replayed as six hours of invented steady draw, and the "an outlet
# disappears from its strip's sweep" path would never be exercised at all.
DEFAULT_MAX_HOLD_S = 300

# tap's own retention would delete the replayed day file by filename before it
# was ever sent.
BUFFER_RETENTION_DAYS = 3650

# Windows are given in museum time, not UTC. "9am to 9pm on a Saturday" is a
# statement about when the doors were open; expressed in UTC it is 14:00 to
# 02:00 and lands on two different dates, which is a good way to replay the
# wrong twelve hours. Same zone juice buckets its local-day metrics in.
LOCAL_TZ = ZoneInfo("America/Chicago")

# Backfill-only backpressure. tap's submit queue holds 600 sweeps and silently
# drops the oldest when it overflows -- correct for a 1 Hz collector that must
# never block its poll loop, fatal for a replayer that can produce a day of
# sweeps in under a second. Live mode does not use this: there the writer task
# keeps up unaided, and forcing a commit on a timer would batch the stream into
# lumps that look nothing like what tap really sends.
#
# Counted in *sweeps submitted*, not replayed seconds. Each second submits one
# sweep per device, so a second-based budget silently scales with the device
# count; and `upsample()` skips seconds where every outlet has exceeded
# `max_hold_s`, so a modulo of replayed seconds can step straight over its own
# trigger and delay the flush past the queue's capacity. Overflow is not an
# error here -- `Buffer.submit()` drops the oldest sweep and counts it -- so it
# would surface only as a replay that quietly delivered fewer rows than it read.
FLUSH_EVERY_SWEEPS = 300

# A long live run is otherwise silent between its first and last line, which
# leaves nothing to read afterwards when the question is "how did it go".
PROGRESS_EVERY_SECONDS = 300


@dataclass(frozen=True, slots=True)
class Sample:
    """One outlet reading, in tap's units."""

    second: int
    device_id: str
    child_id: str
    relay_on: bool
    power_mw: int | None
    voltage_mv: int | None
    current_ma: int | None
    energy_wh: int | None
    # What the outlet was labelled and whether its hardware meters, from the
    # `plugs` row. A real tap reads both off the device; these go out in the
    # `devices` frame and a juice projecting that frame writes them back into
    # `plugs` -- so they must be the truth, or a replay against a DB copy
    # blanks every alias and marks every outlet metered.
    alias: str = ""
    has_emeter: bool = True


def derive_relay_on(watts, voltage, amps, total_kwh) -> bool:
    """Was the relay closed, per the cloud recorder's write conventions?

    The cloud recorder wrote all zeros for a relay that is off, all NULLs for
    an outlet that is on but has no meter, and real values otherwise. So:

    - every metered field zero  -> off
    - everything NULL           -> on, unmetered
    - anything else             -> on

    Note this is *not* `watts > 0`. On 2026-09-02, 5% of rows read 0 W with
    live voltage -- a machine switched on at the outlet and off at its own
    switch. Those are on.
    """
    if watts is None and voltage is None and amps is None and total_kwh is None:
        return True
    return not (not watts and not voltage and not amps)


def to_milli(value: float | None) -> int | None:
    """Units to milli-units. None stays None -- it means unmeasured, not zero."""
    return None if value is None else int(round(value * 1000))


# Where `replay` leaves the timestamp shift it applied, for `verify` to pick up.
# The two are separate process invocations and the shift is taken from the wall
# clock at replay time, so verify has no way to recompute it.
ANCHOR_SIDECAR = "replay-anchor.json"


def record_anchor_shift(buffer_dir: Path | str, day: str, shift: int) -> None:
    """Leave the applied shift beside the buffer for a later `--verify`."""
    path = Path(buffer_dir)
    path.mkdir(parents=True, exist_ok=True)
    (path / ANCHOR_SIDECAR).write_text(json.dumps({"day": day, "shift": shift}))


def verify_window(
    begin: datetime, end: datetime, buffer_dir: Path | str, day: str
) -> tuple[datetime, datetime]:
    """The window `verify` should query, following any anchor shift `replay` left.

    Every failure mode here means "no shift": a missing sidecar is the ordinary
    unanchored case, and a stale one from an earlier run of a *different* day
    must not silently move this day's window -- a verify that quietly checks the
    wrong twelve hours is worse than one that reports nothing was ingested.
    """
    try:
        raw = (Path(buffer_dir) / ANCHOR_SIDECAR).read_text()
        recorded = json.loads(raw)
        shift = int(recorded["shift"]) if recorded.get("day") == day else 0
    except OSError, ValueError, KeyError, TypeError:
        return begin, end
    if not shift:
        return begin, end
    offset = timedelta(seconds=shift)
    return begin + offset, end + offset


def resolve_window(day: str, start: str | None, end: str | None) -> tuple[datetime, datetime]:
    """UTC bounds for a local-clock window on `day`.

    With no `--start`/`--end`, the whole UTC day, which is what the earlier
    runs used. With them, local times on that local date -- and an `end` at or
    before `start` means it runs past midnight into the next day.
    """
    date = datetime.strptime(day, "%Y-%m-%d").date()
    if start is None and end is None:
        begin = datetime.combine(date, clock(0, 0), tzinfo=UTC)
        return begin, begin + timedelta(days=1)

    def local(value: str, default: clock) -> datetime:
        parsed = clock.fromisoformat(value) if value else default
        return datetime.combine(date, parsed, tzinfo=LOCAL_TZ)

    begin = local(start, clock(0, 0))
    finish = local(end, clock(0, 0))
    if finish <= begin:
        finish += timedelta(days=1)
    return begin.astimezone(UTC), finish.astimezone(UTC)


def load_window(source: str, begin: datetime, end: datetime) -> list[Sample]:
    """Every recorded reading in a UTC half-open range, in tap's shape."""
    con = duckdb.connect(source, read_only=True)
    try:
        con.execute("SET TimeZone='UTC'")
        rows = con.execute(
            """
            SELECT r.ts, p.device_id, p.child_id, r.watts, r.voltage, r.amps, r.total_kwh,
                   p.alias, p.has_emeter
            FROM readings r
            JOIN plugs p USING (plug_id)
            WHERE r.ts >= ? AND r.ts < ?
            ORDER BY r.ts
            """,
            [begin.replace(tzinfo=None), end.replace(tzinfo=None)],
        ).fetchall()
    finally:
        con.close()

    return [
        Sample(
            second=int(ts.replace(tzinfo=UTC).timestamp()),
            device_id=device_id,
            child_id=child_id,
            relay_on=derive_relay_on(watts, voltage, amps, total_kwh),
            power_mw=to_milli(watts),
            voltage_mv=to_milli(voltage),
            current_ma=to_milli(amps),
            # Wh, not kWh: tap ships the device's raw integer counter.
            energy_wh=None if total_kwh is None else int(round(total_kwh * 1000)),
            alias=alias or "",
            has_emeter=True if has_emeter is None else bool(has_emeter),
        )
        for ts, device_id, child_id, watts, voltage, amps, total_kwh, alias, has_emeter in rows
    ]


def upsample(
    samples: list[Sample], *, max_hold_s: int = DEFAULT_MAX_HOLD_S
) -> Iterator[tuple[int, list[Sample]]]:
    """Yield `(second, samples)` at 1 Hz, holding each outlet's last value.

    An outlet appears only once it has reported, and drops out again after
    `max_hold_s` without a fresh reading -- reproducing what a sweep of a strip
    with one unreachable outlet actually looks like.
    """
    by_second: dict[int, list[Sample]] = defaultdict(list)
    for sample in samples:
        by_second[sample.second].append(sample)
    if not by_second:
        return

    last: dict[tuple[str, str], tuple[int, Sample]] = {}
    for second in range(min(by_second), max(by_second) + 1):
        for sample in by_second.get(second, ()):
            last[(sample.device_id, sample.child_id)] = (second, sample)
        live = [s for seen, s in last.values() if second - seen <= max_hold_s]
        if live:
            yield second, live


def to_sweeps(second: int, samples: list[Sample]) -> list[Sweep]:
    """Group one second's outlets into one Sweep per strip.

    A `Sweep` is one device observed at one instant (`tap/device.py`), which is
    also what juice's `hourly_strip_peak` relies on to reconstruct simultaneous
    draw: it groups on an exact timestamp.
    """
    by_device: dict[str, list[Sample]] = defaultdict(list)
    for sample in samples:
        by_device[sample.device_id].append(sample)

    ts = datetime.fromtimestamp(second, UTC)
    return [
        Sweep(
            device_id=device_id,
            ts=ts,
            # Per device on the wire, per plug in the table; a strip's outlets
            # all meter or none do, so "any" and "all" agree on real hardware.
            has_emeter=any(s.has_emeter for s in outlets),
            outlets=[
                OutletReading(
                    child_id=s.child_id,
                    alias=s.alias,
                    relay_on=s.relay_on,
                    power_mw=s.power_mw,
                    voltage_mv=s.voltage_mv,
                    current_ma=s.current_ma,
                    energy_wh=s.energy_wh,
                )
                for s in outlets
            ],
        )
        for device_id, outlets in by_device.items()
    ]


def note_health(
    health: Health, sweeps: list[Sweep], overrides: dict[tuple[str, str], bool] | None = None
) -> None:
    """What the poller writes into `Health` after a good sweep (`tap/poller.py`).

    `Uplink._live_rows` reads *only* this -- never the buffer -- so without it a
    replay sends readings and no `live` frames at all, and a `--mode live` run
    exercises nothing the dashboard shows. Mirrors the poller's update rather
    than replacing the outlet dict, for the same reason it does: an outlet the
    upsampler has dropped stays listed with its last values until the device
    itself goes, which is what a real strip with one dead outlet looks like;
    a device absent from the second altogether is parked OFFLINE, as the
    poller would after three failed sweeps.
    """
    present = {sweep.device_id for sweep in sweeps}
    for device_id, entry in health.devices.items():
        if device_id not in present:
            # A strip that has dropped out of the recording is a strip tap
            # could not reach: the poller parks it, and `_live_rows` stops
            # reporting it, which is how the server learns it has gone.
            entry.state = DeviceState.OFFLINE
    for sweep in sweeps:
        entry = health.device(sweep.device_id)
        entry.state = DeviceState.ONLINE
        entry.last_ok = sweep.ts
        for outlet in sweep.outlets:
            live = entry.outlets.get(outlet.child_id)
            if live is None:
                live = OutletHealth(child_id=outlet.child_id)
                entry.outlets[outlet.child_id] = live
            live.alias = outlet.alias
            live.voltage_mv = outlet.voltage_mv
            forced = (
                None if overrides is None else overrides.get((sweep.device_id, outlet.child_id))
            )
            if forced is None:
                live.relay_on = outlet.relay_on
                live.power_mw = outlet.power_mw
                live.current_ma = outlet.current_ma
            else:
                # A relay the server has thrown since: the recording says what
                # it said then, the live frame says what the button did.
                live.relay_on = forced
                live.power_mw = outlet.power_mw if forced else 0
                live.current_ma = outlet.current_ma if forced or outlet.current_ma is None else 0


class ReplayRelays:
    """Answers the server's `command` frames the way a strip would, minus the
    strip: `set_relay` flips the outlet in `Health`, so the next live frame
    reports the new relay state and the server's command lifecycle confirms
    it -- the whole round trip a dashboard button takes, against a recording.
    The replayed *readings* are untouched; this is about the present tense.

    `set_alias` does what the real poller does with a label: puts it in the
    buffer's roster at once (`Buffer.set_alias`), and the uplink re-sends it.
    The replayed sweeps then carry it instead of the recorded label
    (`relabelled`), or the next roster would put the old one back.
    """

    def __init__(self, health: Health, buffer=None) -> None:
        self._health = health
        self._buffer = buffer
        self.thrown: list[tuple[str, str, bool]] = []
        # (device_id, child_id) -> relay state the server asked for, which the
        # replayed sweeps must stop overwriting.
        self.overrides: dict[tuple[str, str], bool] = {}
        # (device_id, child_id) -> label the server wrote, likewise.
        self.labels: dict[tuple[str, str], str] = {}

    def relabelled(self, sweeps: list[Sweep]) -> list[Sweep]:
        """The sweeps with every label the server has written in place of the recorded one."""
        if not self.labels:
            return sweeps
        return [
            replace(
                sweep,
                outlets=[
                    replace(o, alias=self.labels.get((sweep.device_id, o.child_id), o.alias))
                    for o in sweep.outlets
                ],
            )
            for sweep in sweeps
        ]

    def find(self, device_id: str):
        entry = self._health.devices.get(device_id)
        if entry is None or entry.state is not DeviceState.ONLINE:
            return None
        relays = self

        class _Poller:
            async def set_relay(self, child_id: str, on: bool) -> None:
                outlet = entry.outlets.get(child_id)
                if outlet is None:
                    raise KeyError(f"no outlet {child_id} on {device_id}")
                outlet.relay_on = on
                if not on:
                    outlet.power_mw = 0
                    if outlet.current_ma is not None:
                        outlet.current_ma = 0
                relays.overrides[(device_id, child_id)] = on
                relays.thrown.append((device_id, child_id, on))
                log.info(
                    "replay: relay %s/%s -> %s", device_id[:12], child_id, "on" if on else "off"
                )

            async def set_alias(self, child_id: str, alias: str) -> None:
                outlet = entry.outlets.get(child_id)
                if outlet is None:
                    raise KeyError(f"no outlet {child_id} on {device_id}")
                outlet.alias = alias
                relays.labels[(device_id, child_id)] = alias
                if relays._buffer is not None:
                    await relays._buffer.set_alias(device_id, child_id, alias, datetime.now(UTC))
                log.info("replay: label %s/%s -> %r", device_id[:12], child_id, alias)

        return _Poller()


async def _drain(buffer: Buffer, health: Health, timeout: float) -> None:
    """Wait until everything buffered has been acked.

    The uplink reports its durable cursor through `Health`; when that reaches
    the buffer's high water mark, juice has committed every row we submitted.
    """
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        high = await buffer.high_water()
        if health.uplink.acked_cursor == high:
            return
        await asyncio.sleep(0.5)
    log.warning("timed out waiting for the uplink to drain")


async def replay(args: argparse.Namespace) -> int:
    begin, end = resolve_window(args.day, args.start, args.end)
    log.info(
        "loading %s .. %s (local %s .. %s) from %s",
        begin,
        end,
        begin.astimezone(LOCAL_TZ).strftime("%a %H:%M"),
        end.astimezone(LOCAL_TZ).strftime("%a %H:%M"),
        args.source,
    )
    samples = load_window(args.source, begin, end)
    if not samples:
        log.error("no readings in that window in %s", args.source)
        return 1
    outlets = len({(s.device_id, s.child_id) for s in samples})
    log.info("%d recorded readings across %d outlets", len(samples), outlets)

    # Where the replayed day lands in wall-clock time.
    #
    # `start` is what a live run wants: the first replayed second becomes now,
    # so tap reports ~zero lag and behaves like a collector streaming the
    # present. With the recorded timestamps it reports days of lag, suppresses
    # its live frames and runs its whole backfill path -- correct behaviour, but
    # not what a steady-state observation is trying to look at.
    #
    # `end` puts the *last* second at now, which is the shape of a tap that has
    # been offline and is catching up.
    shift = 0
    if args.anchor == "start":
        shift = int(datetime.now(UTC).timestamp()) - min(s.second for s in samples)
    elif args.anchor == "end":
        shift = int(datetime.now(UTC).timestamp()) - max(s.second for s in samples)
    if shift:
        log.info("anchor=%s: shifting timestamps by %+d seconds", args.anchor, shift)
    # Recorded even when zero, so a later --verify against a reused buffer dir
    # reads this run's answer rather than an earlier anchored one's.
    record_anchor_shift(args.buffer_dir, args.day, shift)

    buffer = Buffer(args.buffer_dir, retention_days=BUFFER_RETENTION_DAYS)
    await buffer.open()
    config = Config(
        tap_id=args.tap_id,
        uplink=UplinkConfig(url=args.url, token=args.token, enabled=True),
    )
    health = Health()
    relays = ReplayRelays(health, buffer) if args.controllable else None
    uplink = Uplink(config, buffer, health, relays)
    # The Buffer does NOT start its own writer; production does it in
    # tap/supervise.py. Without this task nothing ever drains the submit queue,
    # so rows reach disk only when something calls flush() -- which silently
    # turns a 1 Hz stream into whatever the flush interval happens to be, and
    # overflows the 600-sweep queue under any real load.
    writer = asyncio.create_task(buffer.run())
    task = asyncio.create_task(uplink.run())

    submitted = 0
    since_flush = 0
    started = time.monotonic()
    first_second: int | None = None
    try:
        for second, live in upsample(samples, max_hold_s=args.max_hold):
            if first_second is None:
                first_second = second
            sweeps = to_sweeps(second + shift, live)
            if relays is not None:
                sweeps = relays.relabelled(sweeps)
            for sweep in sweeps:
                buffer.submit(sweep)
                since_flush += 1
            submitted += len(live)
            # Only paced replay feeds the live frame: a backfill's "now" is
            # days ago, and a real tap suppresses live frames while it is that
            # far behind. Leaving Health empty here is that suppression.
            if args.mode == "live":
                note_health(health, sweeps, relays.overrides if relays else None)

            elapsed_replay = second - first_second
            # Backfill submits a day of sweeps in seconds, far faster than the
            # writer commits, so it needs a brake. Live mode must NOT have one:
            # letting the writer drain continuously is what makes the uplink
            # send production-shaped batches instead of one lump per interval.
            if args.mode == "backfill" and since_flush >= FLUSH_EVERY_SWEEPS:
                await buffer.flush()
                since_flush = 0
            if elapsed_replay and elapsed_replay % PROGRESS_EVERY_SECONDS == 0:
                up = health.uplink
                log.info(
                    "progress: %6d submitted | %5.0fs replayed | %5.0fs wall | "
                    "acked=%s lag=%s rows / %ss | batches sent=%d acked=%d "
                    "nacked=%d poisoned=%d | reconnects=%d%s",
                    submitted,
                    elapsed_replay,
                    time.monotonic() - started,
                    up.acked_cursor,
                    up.lag_rows,
                    None if up.lag_seconds is None else round(up.lag_seconds),
                    up.batches_sent,
                    up.batches_acked,
                    up.batches_nacked,
                    up.batches_poisoned,
                    up.reconnects,
                    f" | last_error={up.last_error!r}" if up.last_error else "",
                )

            if args.mode == "live":
                # Wall-clock pacing: one replayed second per real second.
                target = started + (second - first_second) / args.speed
                delay = target - time.monotonic()
                if delay > 0:
                    await asyncio.sleep(delay)

            if args.limit and submitted >= args.limit:
                break

        await buffer.flush()
        log.info("submitted %d readings in %.1fs", submitted, time.monotonic() - started)
        await _drain(buffer, health, timeout=args.drain_timeout)
    finally:
        uplink.stop()
        task.cancel()
        writer.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        with contextlib.suppress(asyncio.CancelledError):
            await writer
        await buffer.close()
    return 0


def verify(args: argparse.Namespace) -> int:
    """Check what actually landed, asserting on values rather than vibes."""
    begin, end = resolve_window(args.day, args.start, args.end)
    begin, end = verify_window(begin, end, args.buffer_dir, args.day)
    day = begin.replace(tzinfo=None)
    con = duckdb.connect(args.db, read_only=True)
    try:
        con.execute("SET TimeZone='UTC'")
        window = [day, end.replace(tzinfo=None)]
        total, first, last = con.execute(
            "SELECT count(*), min(ts), max(ts) FROM readings WHERE ts >= ? AND ts < ?", window
        ).fetchone()
        dupes = con.execute(
            """
            SELECT count(*) FROM (
                SELECT ts, plug_id FROM readings WHERE ts >= ? AND ts < ?
                GROUP BY ts, plug_id HAVING count(*) > 1
            )
            """,
            window,
        ).fetchone()[0]
        with_relay = con.execute(
            "SELECT count(*) FROM readings WHERE ts >= ? AND ts < ? AND relay_on IS NOT NULL",
            window,
        ).fetchone()[0]
        cloud_era_relay = con.execute(
            "SELECT count(*) FROM readings WHERE relay_on IS NOT NULL AND ts < ?", [day]
        ).fetchone()[0]
        unmetered_on = con.execute(
            "SELECT count(*) FROM readings WHERE ts >= ? AND ts < ? AND relay_on AND watts IS NULL",
            window,
        ).fetchone()[0]
        cursors = con.execute("SELECT tap_id, buffer_id, cursor FROM ingest_cursors").fetchall()
    finally:
        con.close()

    # Replaying into a copy of production means the day already holds the
    # cloud-era rows it was recorded from. Those SHOULD have a null relay --
    # the recorder never knew it -- so the two populations are counted apart
    # rather than summed.
    cloud_era_in_window = total - with_relay
    print(f"rows in {args.day}:        {total}")
    print(f"  span:                   {first} .. {last}")
    print(f"  ingested by tap:        {with_relay}   (relay_on recorded)")
    print(f"  pre-existing cloud-era: {cloud_era_in_window}   (relay_on null, as expected)")
    print(f"  on but unmetered:       {unmetered_on}")
    print(f"  (ts, plug_id) dupes:    {dupes}")
    print(f"  cloud-era relay_on set: {cloud_era_relay}  (must be 0)")
    print(f"  ingest cursors:         {cursors}")

    ok = True
    if dupes:
        print("FAIL: duplicate (ts, plug_id) rows -- the cursor design is not holding")
        ok = False
    if not with_relay:
        print("FAIL: nothing was ingested for this day")
        ok = False
    if cloud_era_relay:
        print("FAIL: rows predating the replay have relay_on set")
        ok = False
    if cursors and with_relay:
        # A fresh buffer numbers rows from 1, so the cursor is exactly the
        # number of rows tap believes it delivered. If juice stored fewer, it
        # acked something it did not commit -- the one bug this whole design
        # exists to prevent.
        delivered = max(int(c) for _, _, c in cursors)
        print(f"  cursor vs stored:       {delivered} vs {with_relay}")
        if delivered != with_relay:
            print("FAIL: the acked cursor and the stored row count disagree")
            ok = False
    print("OK" if ok else "FAILED")
    return 0 if ok else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--source", help="Production backup to replay from.")
    parser.add_argument("--day", required=True, help="Day to replay, YYYY-MM-DD.")
    parser.add_argument(
        "--start", default=None, help="Local (America/Chicago) start time, e.g. 09:00."
    )
    parser.add_argument(
        "--end",
        default=None,
        help="Local end time, e.g. 21:00. At or before --start means the next day.",
    )
    parser.add_argument("--url", default="http://127.0.0.1:8099/api/v2/ingest")
    parser.add_argument("--token", default=None, help="JUICE_INGEST_TOKEN of the target server.")
    parser.add_argument("--tap-id", default="replay")
    parser.add_argument("--buffer-dir", default="./data/replay-buffer")
    parser.add_argument(
        "--mode",
        choices=("live", "backfill"),
        default="live",
        help="live: one replayed second per wall-clock second. "
        "backfill: fill the buffer unpaced and let the uplink drain it, which is "
        "what a tap reconnecting after an outage actually does.",
    )
    parser.add_argument("--speed", type=float, default=1.0, help="Live-mode multiplier.")
    parser.add_argument(
        "--controllable",
        action="store_true",
        help="Answer the server's command frames by flipping the outlet in the "
        "live frame, so dashboard power buttons round-trip against the replay "
        "(live mode only; the recorded readings are not changed).",
    )
    parser.add_argument("--max-hold", type=int, default=DEFAULT_MAX_HOLD_S)
    parser.add_argument("--limit", type=int, default=0, help="Stop after N readings.")
    parser.add_argument("--drain-timeout", type=float, default=300.0)
    parser.add_argument(
        "--anchor",
        choices=("none", "start", "end"),
        default="none",
        help="Where the replayed day lands in wall-clock time. "
        "none: keep the recorded timestamps. "
        "start: the first replayed second is now (a live collector). "
        "end: the last replayed second is now (one catching up).",
    )
    parser.add_argument("--verify", action="store_true", help="Inspect a target DB and exit.")
    parser.add_argument("--db", help="Target DuckDB, for --verify.")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )

    if args.verify:
        if not args.db:
            parser.error("--verify needs --db")
        return verify(args)
    if not args.source:
        parser.error("--source is required unless --verify")
    return asyncio.run(replay(args))


if __name__ == "__main__":
    sys.exit(main())
