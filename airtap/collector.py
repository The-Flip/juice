"""The collector: read every monitor once a minute, buffer what juice wants.

The loop is aligned to the wall-clock minute and **non-overlapping** — a cycle
that overruns skips to the next boundary rather than stacking. Devices are read
**concurrently**, each with its own timeout, so one slow or dead monitor only
loses its own row for that minute, never the others'.

It carries the calibration state: a per-device temperature/humidity offset,
relearned from the device database whenever a fresh 15-min row appears
(`airtap.readings.learn_offset`). On startup, and periodically after, it also
pulls the last `backfill_hours` of calibrated 15-min rows from each board's own
database, so a gap while airtap or the box was down heals from the board's
retained history.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Protocol

from airtap.buffer import Buffer
from airtap.config import Config
from airtap.readings import (
    Offset,
    Reading,
    db_juice_row,
    learn_offset,
    parse_db_line,
    parse_gather,
    to_juice_row,
)

log = logging.getLogger(__name__)

# Re-run the device-database backfill this often, to heal any window airtap
# missed while the loop was alive but a device was briefly unreachable.
_BACKFILL_INTERVAL_S = 6 * 3600

# How recent a calibrated DB row must be, relative to the minute being read, to
# learn the temp/humidity offset from it. The per-metric read returns the latest
# *retained* 15-min row, which can be up to ~15 min old; learning `db − sysfs`
# against it when it predates the sysfs reading would bake a drifted bias into
# the offset. In steady state airtap sees each row the minute it is written
# (~1 min old) and learns once per row, so this only gates the stale row a
# restart lands on mid-window: those minutes ship uncalibrated (offset unlearned)
# until the next fresh mark, rather than carrying a wrong offset. co2/tvoc still
# carry forward from the retained row regardless — only offset learning is gated.
_OFFSET_MAX_AGE = timedelta(minutes=5)


def _offset_to_take(
    learned: float | None,
    current: float | None,
    learned_from: datetime | None,
    db_ts: datetime,
    fresh: bool,
) -> float | None:
    """The correction to take for one field this cycle, or None to keep what we have.

    Take it when the row offers this field (`learned` is not None) and we have
    not already taken this row's value for it (`learned_from != db_ts`), provided
    either the row is fresh (steady-state learning) or the field has no offset
    yet (`current is None` — cold-start priming, where a stale mark still beats
    raw). Returning None leaves the field's current offset untouched.
    """
    if learned is None or learned_from == db_ts:
        return None
    if fresh or current is None:
        return learned
    return None


class _Readable(Protocol):
    """The device surface the collector needs (airtap.device.Device satisfies it)."""

    @property
    def mac(self) -> str: ...
    @property
    def name(self) -> str: ...

    async def gather(self) -> str: ...
    async def backfill(self, since_unix: int) -> str: ...


class Collector:
    def __init__(self, cfg: Config, buffer: Buffer, devices: Sequence[_Readable]) -> None:
        self._cfg = cfg
        self._buffer = buffer
        self._devices: Sequence[_Readable] = devices
        self._offsets: dict[str, Offset] = {}
        # Per device, the DB timestamp each field's offset was last learned from.
        # Tracked per field (not one timestamp for the pair) so a field already
        # learned from a row is not relearned against a later minute's sysfs
        # value, while a field missing on that row stays eligible to learn later.
        self._learned_ts: dict[str, dict[str, datetime]] = {}
        # Bound even the password self-heal path so one board can't stall a cycle.
        self._read_budget = cfg.ssh.command_timeout + 35.0

    async def run(self) -> None:
        if not self._devices:
            log.warning("Air collector: no devices configured; nothing to do")
            return
        log.info(
            "Air collector: %d monitor(s), every %.0fs", len(self._devices), self._cfg.poll_seconds
        )
        if self._cfg.backfill_hours > 0:
            await self.backfill(self._cfg.backfill_hours)
        last_backfill = time.monotonic()
        while True:
            ts = _now_minute()
            ok = await self.collect_once(ts)
            if ts.minute == 0:
                dropped = self._buffer.prune(self._cfg.retention_days)
                if dropped:
                    log.info(
                        "Air buffer: pruned %d row(s) past %dd", dropped, self._cfg.retention_days
                    )
            log.info(
                "Air cycle %s: %d/%d read, pending %d",
                ts.strftime("%H:%MZ"),
                ok,
                len(self._devices),
                self._buffer.pending_count(),
            )
            if time.monotonic() - last_backfill >= _BACKFILL_INTERVAL_S:
                await self.backfill(self._cfg.backfill_hours)
                last_backfill = time.monotonic()
            await self._sleep_to_next_minute()

    async def collect_once(self, ts: datetime) -> int:
        """Read all monitors concurrently; buffer each success. Returns #read."""
        results = await asyncio.gather(
            *(self._read_one(d, ts) for d in self._devices), return_exceptions=True
        )
        ok = 0
        for dev, res in zip(self._devices, results, strict=True):
            if isinstance(res, BaseException):
                log.warning("Air %s: read failed: %s", dev.name, res)
                continue
            if res.db_read_failed:
                # The sysfs metrics are fine, but the per-metric DB query failed
                # (missing table, failed copy, …): co2/tvoc are NULL this minute.
                # Surface it rather than let the gap pass silently, as it used to.
                log.warning(
                    "Air %s: per-metric DB read failed; co2/tvoc NULL this minute", dev.name
                )
            self._ingest(dev.mac, res)
            ok += 1
        return ok

    async def _read_one(self, dev: _Readable, ts: datetime) -> Reading:
        text = await asyncio.wait_for(dev.gather(), timeout=self._read_budget)
        return parse_gather(ts, dev.mac, text)

    def _ingest(self, mac: str, r: Reading) -> None:
        """Update the offset from the DB row, then buffer the calibrated row.

        co2/tvoc need no carry-forward state here: the per-metric tables airtap
        reads are retained ~24 h on the board, so the "latest row" is present on
        every minute between the 15-min marks and the device's own retention
        carries the value forward. (The earlier host_cache source emptied on a
        cloud-connected board, which is why those fields had to be read from the
        retained tables instead.)

        Offset learning is gated by freshness (`_OFFSET_MAX_AGE`), so a stale
        retained row never biases an offset that is already good — with one
        exception: the first time a field is seen, any calibration beats shipping
        raw, so a cold start (a deploy/restart that lands mid-window) primes each
        field from the latest retained mark at once rather than reading ~1-2 C
        uncalibrated until the next fresh mark. The next fresh mark refreshes it
        either way. Each field is learned at most once per DB row, independently:
        a correction already taken from a row must not be recomputed against a
        later minute's sysfs value (that would pin the output back to the stale
        DB value instead of tracking real change), yet a field the row did not
        yield (SHT failed, or the column was absent) stays eligible to learn on a
        later minute while the row is current. Merge, not replace, so a cycle that
        learns nothing keeps the last good offset.
        """
        learned = learn_offset(r)
        if learned is not None and r.db_ts is not None:
            done = self._learned_ts.setdefault(mac, {})
            current = self._offsets.get(mac, Offset())
            fresh = r.ts - r.db_ts <= _OFFSET_MAX_AGE
            take = Offset(
                temperature=_offset_to_take(
                    learned.temperature,
                    current.temperature,
                    done.get("temperature"),
                    r.db_ts,
                    fresh,
                ),
                humidity=_offset_to_take(
                    learned.humidity, current.humidity, done.get("humidity"), r.db_ts, fresh
                ),
            )
            if take.temperature is not None:
                done["temperature"] = r.db_ts
            if take.humidity is not None:
                done["humidity"] = r.db_ts
            self._offsets[mac] = current.merge(take)
        self._buffer.append(r, to_juice_row(r, self._offsets.get(mac, Offset())))

    async def backfill(self, hours: int) -> int:
        """Pull each board's last `hours` of calibrated 15-min rows; buffer new ones."""
        since = int(datetime.now(UTC).timestamp()) - hours * 3600
        results = await asyncio.gather(
            *(self._backfill_one(d, since) for d in self._devices), return_exceptions=True
        )
        total = 0
        for dev, res in zip(self._devices, results, strict=True):
            if isinstance(res, BaseException):
                log.warning("Air %s: backfill failed: %s", dev.name, res)
                continue
            total += res
        log.info(
            "Air backfill: %d new row(s) across %d monitor(s) over %dh",
            total,
            len(self._devices),
            hours,
        )
        return total

    async def _backfill_one(self, dev: _Readable, since: int) -> int:
        text = await asyncio.wait_for(dev.backfill(since), timeout=self._read_budget)
        new = 0
        for line in text.splitlines():
            r = parse_db_line(dev.mac, line.strip())
            if r is None:
                continue
            if self._buffer.append(r, db_juice_row(r)):
                new += 1
        return new

    async def _sleep_to_next_minute(self) -> None:
        period = self._cfg.poll_seconds
        now = time.time()
        # Next boundary after now; a cycle that overran a boundary just lands on
        # the following one (no stacking, latest slot wins).
        delay = period - (now % period)
        if delay < 0.001:
            delay = period
        await asyncio.sleep(delay)


def _now_minute() -> datetime:
    return datetime.now(UTC).replace(second=0, microsecond=0)
