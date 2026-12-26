"""Buffer correctness: ordering, day rolls, retention, overflow, crash safety.

The buffer is the one component where the storage engine *is* the correctness
question, so these tests use real SQLite in a tmp_path rather than a fake.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import os
import sqlite3
import subprocess
import sys
import textwrap
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from tap.buffer import CLOCK_FLOOR, Buffer, make_cursor, parse_cursor
from tap.device import OutletReading, Sweep
from tap.errors import FatalError


def _sweep(ts: datetime, device_id: str = "DEV1", n: int = 2, watts: int = 1000) -> Sweep:
    return Sweep(
        device_id=device_id,
        ts=ts,
        outlets=[
            OutletReading(
                child_id=f"{device_id}{i:02d}",
                alias=f"outlet {i}",
                relay_on=True,
                power_mw=watts,
                voltage_mv=119_000,
                current_ma=8,
                energy_wh=3,
            )
            for i in range(n)
        ],
    )


# Relative to today, not a fixed date: the buffer prunes day files past its
# retention on open, so a hard-coded day silently empties every reopen test once
# it is a month old. Noon two days back keeps BASE + 1 day in the past and
# BASE - 2 * ROSTER_MAX_AGE well inside the 30-day retention.
BASE = (datetime.now(UTC) - timedelta(days=2)).replace(hour=12, minute=0, second=0, microsecond=0)
DAY = BASE.strftime("%Y%m%d")
NEXT_DAY = (BASE + timedelta(days=1)).strftime("%Y%m%d")
# Either side of the midnight that ends BASE's day.
MIDNIGHT = (BASE + timedelta(days=1)).replace(hour=0)


@pytest.fixture
async def buf(tmp_path):
    b = Buffer(tmp_path / "buffer", retention_days=30)
    await b.open()
    yield b
    await b.close()


async def _rescan(b: Buffer) -> None:
    """Learn every day file's stats from the files, with none saved."""
    await b._run(b._meta.execute, "DELETE FROM day_stats")
    await b._run(b._load_day_stats)


class TestCursors:
    def test_zero_padded_so_string_order_is_seq_order(self):
        assert make_cursor(9) < make_cursor(10)
        assert make_cursor(999) < make_cursor(1000)

    def test_roundtrip(self):
        assert parse_cursor(make_cursor(42)) == 42

    def test_a_malformed_cursor_raises_rather_than_being_guessed_at(self):
        """The uplink validates before trusting a server-supplied cursor."""
        for bad in ("", "garbage", "20260903:12"):
            with pytest.raises(ValueError):
                parse_cursor(bad)


class TestWriting:
    async def test_submitted_rows_are_readable_in_order(self, buf):
        buf.submit(_sweep(BASE))
        buf.submit(_sweep(BASE + timedelta(seconds=1)))
        await buf.flush()

        rows = await buf.read_after(None)
        assert len(rows) == 4
        assert [r.seq for r in rows] == sorted(r.seq for r in rows)
        assert rows[0].device_id == "DEV1"
        assert rows[0].power_mw == 1000
        assert rows[0].relay_on is True

    async def test_read_after_is_strictly_after(self, buf):
        buf.submit(_sweep(BASE, n=3))
        await buf.flush()
        first = await buf.read_after(None, limit=1)
        rest = await buf.read_after(buf.cursor_of(first[0]))
        assert len(rest) == 2
        assert all(r.seq > first[0].seq for r in rest)

    async def test_none_power_survives_the_roundtrip(self, buf):
        """`None` means unmeasured and must never come back as zero."""
        buf.submit(
            Sweep(
                device_id="EP10",
                ts=BASE,
                outlets=[OutletReading(child_id="", alias="lamp", relay_on=True)],
            )
        )
        await buf.flush()
        (row,) = await buf.read_after(None)
        assert row.power_mw is None
        assert row.child_id == ""

    async def test_batches_commit_as_one_transaction(self, buf):
        for i in range(50):
            buf.submit(_sweep(BASE + timedelta(seconds=i)))
        await buf.flush()
        assert len(await buf.read_after(None)) == 100
        # 50 sweeps arriving together must not cost 50 commits.
        assert buf._health.batches_committed == 1


class TestDayPartitioning:
    async def test_rows_land_in_the_file_for_their_utc_day(self, buf, tmp_path):
        buf.submit(_sweep(MIDNIGHT - timedelta(seconds=1)))
        buf.submit(_sweep(MIDNIGHT + timedelta(seconds=1)))
        await buf.flush()

        directory = tmp_path / "buffer"
        assert (directory / f"{DAY}.sqlite").exists()
        assert (directory / f"{NEXT_DAY}.sqlite").exists()

    async def test_a_row_written_into_an_older_day_after_the_cursor_moved_is_still_read(self, buf):
        """The bug a per-day cursor has, and a global sequence does not.

        A sweep that starts at 23:59:59.9 commits into yesterday's file, which
        can happen after a faster device's post-midnight sweep has already been
        read and acked. Ordering by insertion rather than by day means the late
        row is still after the cursor, so it is still delivered.
        """
        just_after_midnight = MIDNIGHT + timedelta(milliseconds=100)
        just_before_midnight = MIDNIGHT - timedelta(milliseconds=100)

        buf.submit(_sweep(just_after_midnight, device_id="FAST", n=1))
        await buf.flush()
        first = await buf.read_after(None)
        assert [r.device_id for r in first] == ["FAST"]
        cursor = buf.cursor_of(first[-1])

        # The straggler commits afterwards, into the *previous* day's file.
        buf.submit(_sweep(just_before_midnight, device_id="SLOW", n=1))
        await buf.flush()

        remaining = await buf.read_after(cursor)
        assert [r.device_id for r in remaining] == ["SLOW"]
        rows, oldest = await buf.lag_after(cursor)
        assert rows == 1 and oldest is not None

    async def test_cursor_order_crosses_a_day_boundary(self, buf):
        buf.submit(_sweep(MIDNIGHT - timedelta(seconds=1), n=1))
        buf.submit(_sweep(MIDNIGHT + timedelta(seconds=1), n=1))
        await buf.flush()

        rows = await buf.read_after(None)
        assert len(rows) == 2
        cursors = [buf.cursor_of(r) for r in rows]
        assert cursors == sorted(cursors)
        # Continuing from the last row of day one yields day two.
        rest = await buf.read_after(cursors[0])
        assert [r.ts_ms for r in rest] == [rows[1].ts_ms]

    async def test_extent_spans_all_day_files(self, buf):
        early = datetime.now(UTC) - timedelta(days=3)
        late = datetime.now(UTC) - timedelta(minutes=1)
        buf.submit(_sweep(early, n=1))
        buf.submit(_sweep(late, n=1))
        await buf.flush()
        oldest, newest = await buf.extent()
        rows = await buf.read_after(None)
        assert oldest == buf.cursor_of(rows[0])
        assert newest == buf.cursor_of(rows[-1])
        assert oldest < newest


class TestRetention:
    async def test_prune_unlinks_files_past_the_window(self, tmp_path):
        b = Buffer(tmp_path / "buffer", retention_days=7)
        await b.open()
        try:
            now = datetime.now(UTC)
            b.submit(_sweep(now - timedelta(days=30), n=1))
            b.submit(_sweep(now, n=1))
            await b.flush()

            directory = tmp_path / "buffer"
            old_day = (now - timedelta(days=30)).strftime("%Y%m%d")
            assert (directory / f"{old_day}.sqlite").exists()

            dropped = await b.prune()
            assert old_day in dropped
            assert not (directory / f"{old_day}.sqlite").exists()
            # The recent day survives.
            assert (directory / f"{now.strftime('%Y%m%d')}.sqlite").exists()
        finally:
            await b.close()

    async def test_prune_is_decided_from_the_filename_not_the_contents(self, tmp_path):
        """A day file too corrupt to open must still be expirable."""
        directory = tmp_path / "buffer"
        directory.mkdir(parents=True)
        old_day = (datetime.now(UTC) - timedelta(days=60)).strftime("%Y%m%d")
        (directory / f"{old_day}.sqlite").write_bytes(b"this is not a database")

        b = Buffer(directory, retention_days=30)
        # open() prunes, and must do so without ever opening the corrupt file.
        await b.open()
        try:
            assert not (directory / f"{old_day}.sqlite").exists()
        finally:
            await b.close()

    async def test_a_prune_reads_no_day_file(self, tmp_path, monkeypatch):
        """Rescanning ~30 days takes over a minute on the museum box, and holds
        the writer for all of it: the watchdog restarted tap every night."""
        b = Buffer(tmp_path / "buffer", retention_days=7)
        await b.open()
        try:
            now = datetime.now(UTC)
            kept = now - timedelta(days=3)
            b.submit(_sweep(now - timedelta(days=30), n=1))
            b.submit(_sweep(kept, n=2))
            b.submit(_sweep(now, n=1))
            await b.flush()

            def refuse(day: str) -> None:
                raise AssertionError("prune rescanned the buffer")

            monkeypatch.setattr(b, "_scan_day", refuse)
            assert len(await b.prune()) == 1
            await b.refresh_stats()
            pruned = b._health.snapshot()
            monkeypatch.undo()

            # What it kept in memory is what a full scan would have found.
            await _rescan(b)
            await b.refresh_stats()
            assert b._health.snapshot() == pruned
            assert b._health.oldest_ts is not None
            assert abs((b._health.oldest_ts - kept).total_seconds()) < 1
        finally:
            await b.close()

    async def test_the_daily_prune_waits_until_the_museum_is_closed(self, tmp_path):
        """Midnight UTC is 6 PM at the museum, with machines on; 07:00 is not."""
        midnight = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
        # In the past, so the clock guard never refuses a sweep.
        clock = [midnight - timedelta(days=1, seconds=1)]
        b = Buffer(tmp_path / "buffer", retention_days=1, clock=lambda: clock[0])
        await b.open()
        writer = asyncio.create_task(b.run())

        async def write_at(ts: datetime) -> list[str]:
            """Commit one sweep at `ts`; the day files once the writer is done."""
            clock[0] = ts
            b.submit(_sweep(ts, n=1))
            async with asyncio.timeout(5):
                while b._health.newest_ts != ts:
                    await asyncio.sleep(0.005)
            return sorted(p.stem for p in (tmp_path / "buffer").glob("2*.sqlite"))

        try:
            day = midnight - timedelta(days=1)
            old, new = (d.strftime("%Y%m%d") for d in (day - timedelta(days=1), day))
            assert await write_at(day - timedelta(seconds=1)) == [old]
            assert await write_at(day + timedelta(seconds=1)) == [old, new]
            assert await write_at(day.replace(hour=6, minute=59)) == [old, new]
            assert await write_at(day.replace(hour=7)) == [new]
        finally:
            writer.cancel()
            await asyncio.gather(writer, return_exceptions=True)
            await b.close()

    async def test_a_restart_before_the_prune_hour_keeps_the_extra_day(self, tmp_path):
        midnight = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
        day = midnight - timedelta(days=1)
        for hour, left in ((1, 2), (7, 1)):
            now = day.replace(hour=hour)
            b = Buffer(tmp_path / str(hour), retention_days=1, clock=lambda now=now: now)
            await b.open()
            b.submit(_sweep(day - timedelta(hours=1), n=1))
            b.submit(_sweep(day + timedelta(minutes=1), n=1))
            await b.flush()
            await b.close()

            again = Buffer(tmp_path / str(hour), retention_days=1, clock=lambda now=now: now)
            await again.open()
            await again.close()
            assert len(list((tmp_path / str(hour)).glob("2*.sqlite"))) == left, hour

    async def test_a_file_that_cannot_be_deleted_keeps_its_stats(self, tmp_path, monkeypatch):
        b = Buffer(tmp_path / "buffer", retention_days=7)
        await b.open()
        try:
            old = datetime.now(UTC) - timedelta(days=30)
            b.submit(_sweep(old, n=2))
            await b.flush()

            def refuse(self, missing_ok=False):
                raise PermissionError("read-only")

            monkeypatch.setattr(Path, "unlink", refuse)
            assert await b.prune() == []
            await b.refresh_stats()
            assert [d["rows"] for d in b._health.days] == [2]
            assert abs((b._health.oldest_ts - old).total_seconds()) < 1

            monkeypatch.undo()
            assert await b.prune() == [old.strftime("%Y%m%d")]
        finally:
            await b.close()


class TestFastStart:
    """A start reads only the day files that changed since their stats were saved:
    scanning all thirty kept tap from polling for over a minute."""

    @pytest.fixture
    def scanned(self, monkeypatch) -> list[str]:
        days: list[str] = []
        scan = Buffer._scan_day

        def spy(self, day):
            days.append(day)
            return scan(self, day)

        monkeypatch.setattr(Buffer, "_scan_day", spy)
        return days

    async def _two_days(self, directory: Path) -> None:
        b = Buffer(directory)
        await b.open()
        b.submit(_sweep(BASE, n=2))
        b.submit(_sweep(BASE + timedelta(days=1), n=3))
        await b.flush()
        await b.close()

    async def test_a_clean_restart_scans_nothing_and_knows_the_same(self, tmp_path, scanned):
        await self._two_days(tmp_path / "buffer")
        scanned.clear()
        b = Buffer(tmp_path / "buffer")
        await b.open()
        try:
            assert scanned == []
            quick, seq = b._health.snapshot(), b._next_seq
            await _rescan(b)
            await b.refresh_stats()
            assert scanned == [DAY, NEXT_DAY]
            assert (b._health.snapshot(), b._next_seq) == (quick, seq)
            assert [d["rows"] for d in b._health.days] == [2, 3]
            assert len(await b.read_after(None)) == 5
        finally:
            await b.close()

    async def test_a_file_written_since_the_save_is_scanned(self, tmp_path, scanned):
        """What a crash leaves: rows committed after the stats were last saved."""
        await self._two_days(tmp_path / "buffer")
        conn = sqlite3.connect(tmp_path / "buffer" / f"{NEXT_DAY}.sqlite")
        late = int((BASE + timedelta(days=1, hours=1)).timestamp() * 1000)
        with conn:
            conn.execute(
                "INSERT INTO readings (seq, ts_ms, plug, relay_on) VALUES (900, ?, 1, 1)", (late,)
            )
        conn.close()
        scanned.clear()

        b = Buffer(tmp_path / "buffer")
        await b.open()
        try:
            assert scanned == [NEXT_DAY]
            assert b._next_seq == 901
            assert [d["rows"] for d in b._health.days] == [2, 4]
            assert b._health.newest_ts == datetime.fromtimestamp(late / 1000, UTC)
        finally:
            await b.close()

    async def test_a_file_that_lost_its_last_rows_is_scanned(self, tmp_path, scanned):
        """And a power cut: the day file rolled back past what was saved. The lost
        sequences are still not handed out again."""
        await self._two_days(tmp_path / "buffer")
        conn = sqlite3.connect(tmp_path / "buffer" / f"{NEXT_DAY}.sqlite")
        with conn:
            conn.execute("DELETE FROM readings WHERE seq = 5")
        conn.close()
        scanned.clear()

        b = Buffer(tmp_path / "buffer")
        await b.open()
        try:
            assert scanned == [NEXT_DAY]
            assert b._next_seq == 6
            assert [d["rows"] for d in b._health.days] == [2, 2]
        finally:
            await b.close()

    async def test_a_buffer_from_before_is_scanned_once(self, tmp_path, scanned):
        await self._two_days(tmp_path / "buffer")
        conn = sqlite3.connect(tmp_path / "buffer" / "meta.sqlite")
        conn.execute("DROP TABLE day_stats")
        conn.close()
        for expected in ([DAY, NEXT_DAY], []):
            scanned.clear()
            b = Buffer(tmp_path / "buffer")
            await b.open()
            # Saved at the start, so a crash later costs only the days it wrote to.
            assert scanned == expected
            b._closed = True  # no clean close
            b._executor.shutdown()

    async def test_the_daily_prune_saves_the_finished_day(self, tmp_path, scanned):
        now = [BASE]
        b = Buffer(tmp_path / "buffer", clock=lambda: now[0])
        await b.open()
        writer = asyncio.create_task(b.run())
        await asyncio.sleep(0)
        for ts in (BASE, (BASE + timedelta(days=1)).replace(hour=8)):
            now[0] = ts
            b.submit(_sweep(ts, n=1))
            async with asyncio.timeout(5):
                while b._health.newest_ts != ts:
                    await asyncio.sleep(0.005)
        writer.cancel()
        await asyncio.gather(writer, return_exceptions=True)
        saved = await b._run(
            lambda: [r[0] for r in b._meta.execute("SELECT day FROM day_stats ORDER BY day")]
        )
        assert saved == [DAY, NEXT_DAY]
        await b.close()


class TestOverflow:
    async def test_full_queue_drops_oldest_and_counts_it(self, tmp_path):
        b = Buffer(tmp_path / "buffer", queue_maxsize=2)
        await b.open()
        try:
            for i in range(5):
                b.submit(_sweep(BASE + timedelta(seconds=i), n=2))
            # Two sweeps fit; the other three each displaced one.
            assert b._health.rows_dropped == 6
            await b.flush()
            rows = await b.read_after(None)
            assert len(rows) == 4  # the two that survived
        finally:
            await b.close()

    async def test_submit_never_raises_and_never_blocks(self, tmp_path):
        """A poll task must never be stalled or killed by the write path."""
        b = Buffer(tmp_path / "buffer", queue_maxsize=1)
        await b.open()
        try:
            started = time.perf_counter()
            for i in range(500):
                b.submit(_sweep(BASE + timedelta(seconds=i)))
            elapsed = time.perf_counter() - started
            # 500 submits against a queue of 1: all overflow, none block.
            assert elapsed < 0.5, f"submit blocked for {elapsed:.2f}s"
            assert b._health.rows_dropped > 0
            assert b._queue.qsize() <= 1
        finally:
            await b.close()


class TestClockGuards:
    async def test_prehistoric_timestamps_are_refused(self, buf):
        """An unsynced clock must not poison the record."""
        buf.submit(_sweep(CLOCK_FLOOR - timedelta(days=1), n=2))
        await buf.flush()
        assert await buf.read_after(None) == []
        assert buf._health.rows_dropped == 2

    async def test_future_timestamps_are_refused(self, buf):
        """A forward clock jump would create a day file that never expires."""
        buf.submit(_sweep(datetime.now(UTC) + timedelta(days=400), n=2))
        await buf.flush()
        assert await buf.read_after(None) == []
        assert buf._health.rows_dropped == 2

    async def test_ordinary_clock_skew_is_tolerated(self, buf):
        """The ceiling must not reject a reading a second into the future."""
        buf.submit(_sweep(datetime.now(UTC) + timedelta(seconds=1), n=1))
        await buf.flush()
        assert len(await buf.read_after(None)) == 1


class TestAliases:
    async def test_aliases_are_recorded_out_of_band(self, buf):
        """Aliases live in meta, not on every reading row."""
        buf.submit(_sweep(BASE, n=2))
        await buf.flush()
        aliases = await buf.aliases()
        assert {a["alias"] for a in aliases} == {"outlet 0", "outlet 1"}
        rows = await buf.read_after(None)
        assert not hasattr(rows[0], "alias")

    async def test_a_label_written_by_tap_is_in_the_roster_at_once(self, buf):
        buf.submit(_sweep(BASE, n=2))
        await buf.flush()
        await buf.set_alias("DEV1", "DEV101", "Blackout - M0013", BASE + timedelta(seconds=1))
        roster = {a["child_id"]: a["alias"] for a in await buf.aliases()}
        assert roster == {"DEV100": "outlet 0", "DEV101": "Blackout - M0013"}

    async def test_a_sweep_taken_before_the_label_was_written_does_not_put_the_old_one_back(
        self, buf
    ):
        """A sweep begun before the write reads the old label, and can be
        committed after it. Writing that back would send juice the old label,
        then the new one at the next sweep: its game reassigned twice."""
        buf.submit(_sweep(BASE, n=1))
        await buf.flush()
        await buf.set_alias("DEV1", "DEV100", "Blackout - M0013", BASE + timedelta(seconds=2))
        buf.submit(_sweep(BASE + timedelta(seconds=1), n=1))
        await buf.flush()
        assert [a["alias"] for a in await buf.aliases()] == ["Blackout - M0013"]

    async def test_a_sweep_stamped_in_the_same_millisecond_is_taken_as_before(self, buf):
        """Both are stamped to the millisecond; one that shares the write's
        may have begun before it, and one begun after reads the new label anyway."""
        buf.submit(_sweep(BASE, n=1))
        await buf.flush()
        await buf.set_alias("DEV1", "DEV100", "Blackout - M0013", BASE + timedelta(seconds=1))
        buf.submit(_sweep(BASE + timedelta(seconds=1), n=1))
        await buf.flush()
        assert [a["alias"] for a in await buf.aliases()] == ["Blackout - M0013"]

    async def test_a_sweep_taken_after_it_is_believed(self, buf):
        """Whatever the outlet says once the write is behind it is the truth: a
        label written again in the Kasa app, say."""
        buf.submit(_sweep(BASE, n=1))
        await buf.flush()
        await buf.set_alias("DEV1", "DEV100", "Blackout - M0013", BASE + timedelta(seconds=1))
        buf.submit(_sweep(BASE + timedelta(seconds=2), n=1))
        await buf.flush()
        assert [a["alias"] for a in await buf.aliases()] == ["outlet 0"]

    async def test_a_single_plug_relabelled_is_its_device_relabelled(self, buf):
        """A plug's one outlet carries the device's own label: both change."""
        plug = Sweep(
            device_id="PLUG1",
            ts=BASE,
            device_alias="Duck Locker - M0037",
            outlets=[
                OutletReading(
                    child_id="",
                    alias="Duck Locker - M0037",
                    relay_on=True,
                    power_mw=None,
                    voltage_mv=None,
                    current_ma=None,
                    energy_wh=None,
                )
            ],
        )
        buf.submit(plug)
        await buf.flush()
        await buf.set_alias("PLUG1", "", "Unused", BASE + timedelta(seconds=2))
        buf.submit(dataclasses.replace(plug, ts=BASE + timedelta(seconds=1)))
        await buf.flush()
        (entry,) = await buf.aliases()
        assert (entry["alias"], entry["device_alias"]) == ("Unused", "Unused")

    async def test_an_outlet_not_seen_for_a_week_leaves_the_roster(self, buf):
        """A replaced strip's outlets must not ride in every roster frame
        forever: after cutover the roster is the server's only input, and one
        that never forgets cannot tell it anything has gone."""
        from tap.buffer import ROSTER_MAX_AGE

        # One commit stamps every device it touched with its newest sweep, so
        # the three ages need three commits.
        buf.submit(_sweep(BASE - ROSTER_MAX_AGE - timedelta(hours=1), device_id="OLD", n=1))
        await buf.flush()
        buf.submit(_sweep(BASE - ROSTER_MAX_AGE + timedelta(hours=1), device_id="RECENT", n=1))
        await buf.flush()
        buf.submit(_sweep(BASE, device_id="DEV1", n=1))
        await buf.flush()
        aliases = await buf.aliases()
        assert {a["device_id"] for a in aliases} == {"DEV1", "RECENT"}

    async def test_an_old_sweep_draining_beside_a_current_one_stays_old(self, buf):
        """One commit drains the whole queue; each outlet keeps its own newest
        observation rather than the batch's, or a stale device would ride on a
        current one for another week every time they drained together."""
        from tap.buffer import ROSTER_MAX_AGE

        buf.submit(_sweep(BASE - ROSTER_MAX_AGE - timedelta(hours=1), device_id="OLD", n=1))
        buf.submit(_sweep(BASE, device_id="DEV1", n=1))
        await buf.flush()
        assert {a["device_id"] for a in await buf.aliases()} == {"DEV1"}

    async def test_last_seen_never_moves_backwards(self, buf):
        """A late-committed older sweep (a replay, an out-of-order drain) must
        not make an outlet look older than it was."""
        from tap.buffer import ROSTER_MAX_AGE

        buf.submit(_sweep(BASE, device_id="DEV1", n=1))
        await buf.flush()
        buf.submit(_sweep(BASE - 2 * ROSTER_MAX_AGE, device_id="DEV1", n=1))
        buf.submit(_sweep(BASE, device_id="DEV2", n=1))
        await buf.flush()
        assert {a["device_id"] for a in await buf.aliases()} == {"DEV1", "DEV2"}

    async def test_the_age_is_measured_from_the_newest_reading_not_the_clock(self, buf):
        """A tap that was down for a month must not come back with an empty
        roster: everything is equally old until it has swept again."""
        from tap.buffer import ROSTER_MAX_AGE

        old = datetime.now(UTC) - 2 * ROSTER_MAX_AGE
        buf.submit(_sweep(old, device_id="DEV1", n=1))
        buf.submit(_sweep(old + timedelta(hours=1), device_id="DEV2", n=1))
        await buf.flush()
        assert {a["device_id"] for a in await buf.aliases()} == {"DEV1", "DEV2"}

    async def test_a_future_stamped_row_does_not_become_the_reference(self, buf):
        """Rows are never deleted, so one row from a forward clock excursion
        would otherwise age everything real out of the roster for as long as
        it stayed ahead of the clock."""
        from tap.buffer import ROSTER_MAX_AGE

        buf.submit(_sweep(datetime.now(UTC) - timedelta(hours=1), device_id="DEV1", n=1))
        await buf.flush()
        # Past `submit`'s own ceiling, so it goes in behind its back, the way a
        # clock that was wrong at the time of writing would have put it there.
        ahead = int((datetime.now(UTC) + 2 * ROSTER_MAX_AGE).timestamp() * 1000)
        await buf._run(
            lambda: buf._meta.execute(
                "INSERT INTO devices (device_id, child_id, last_seen) VALUES ('SKEW', 'SKEW00', ?)",
                (ahead,),
            )
        )
        assert "DEV1" in {a["device_id"] for a in await buf.aliases()}


class TestState:
    async def test_cursor_state_roundtrips(self, buf):
        assert await buf.get_state("acked") is None
        await buf.set_state("acked", "20260903:0000000000000007")
        assert await buf.get_state("acked") == "20260903:0000000000000007"
        await buf.set_state("acked", "20260903:0000000000000009")
        assert await buf.get_state("acked") == "20260903:0000000000000009"


class TestGaps:
    async def test_gap_is_opened_and_closed(self, buf, tmp_path):
        await buf.record_gap("DEV1", "offline", BASE)
        await buf.close_gap("DEV1", "offline", BASE + timedelta(minutes=5))
        conn = sqlite3.connect(tmp_path / "buffer" / "meta.sqlite")
        try:
            row = conn.execute("SELECT device_id, reason, to_ms FROM gaps").fetchone()
        finally:
            conn.close()
        assert row[0] == "DEV1"
        assert row[1] == "offline"
        assert row[2] is not None


class TestUnwritableDirectory:
    async def test_fatal_when_the_buffer_dir_cannot_be_written(self, tmp_path):
        blocked = tmp_path / "ro"
        blocked.mkdir()
        blocked.chmod(0o500)
        b = Buffer(blocked / "buffer")
        try:
            with pytest.raises(FatalError):
                await b.open()
        finally:
            blocked.chmod(0o700)
            await b.close()


class TestCrashSafety:
    def test_last_commit_survives_a_kill(self, tmp_path):
        """kill -9 mid-write must leave a readable buffer with no torn rows."""
        directory = tmp_path / "buffer"
        script = textwrap.dedent(
            f"""
            import asyncio, os, sys
            from datetime import UTC, datetime, timedelta
            sys.path.insert(0, {str(os.getcwd())!r})
            from tap.buffer import Buffer
            from tap.device import OutletReading, Sweep

            async def main():
                b = Buffer({str(directory)!r})
                await b.open()
                base = datetime.fromisoformat({BASE.isoformat()!r})
                for i in range(20):
                    b.submit(Sweep(
                        device_id="DEV1", ts=base + timedelta(seconds=i),
                        outlets=[OutletReading(child_id="A", alias="a", relay_on=True,
                                               power_mw=1000)],
                    ))
                await b.flush()
                print("committed", flush=True)
                os._exit(9)  # no close, no checkpoint: the hard case

            asyncio.run(main())
            """
        )
        proc = subprocess.run(  # noqa: S603 — our own interpreter, our own script
            [sys.executable, "-c", script], capture_output=True, text=True, timeout=60, check=False
        )
        assert "committed" in proc.stdout, proc.stderr

        async def verify():
            b = Buffer(directory)
            await b.open()
            try:
                return await b.read_after(None)
            finally:
                await b.close()

        rows = asyncio.run(verify())
        assert len(rows) == 20
        assert all(r.power_mw == 1000 for r in rows)


class TestLag:
    async def test_lag_counts_rows_without_reading_them(self, buf):
        buf.submit(_sweep(BASE, n=2))
        buf.submit(_sweep(BASE + timedelta(seconds=1), n=2))
        await buf.flush()

        rows, oldest = await buf.lag_after(None)
        assert rows == 4
        assert oldest == int(BASE.timestamp() * 1000)

        first = (await buf.read_after(None, limit=1))[0]
        rows, oldest = await buf.lag_after(buf.cursor_of(first))
        assert rows == 3
        assert oldest is not None and oldest >= int(BASE.timestamp() * 1000)

    async def test_lag_is_zero_when_caught_up(self, buf):
        buf.submit(_sweep(BASE, n=2))
        await buf.flush()
        last = (await buf.read_after(None))[-1]
        assert await buf.lag_after(buf.cursor_of(last)) == (0, None)

    async def test_lag_spans_day_files(self, buf):
        buf.submit(_sweep(MIDNIGHT - timedelta(seconds=1), n=1))
        buf.submit(_sweep(MIDNIGHT + timedelta(seconds=1), n=1))
        await buf.flush()
        rows, _oldest = await buf.lag_after(None)
        assert rows == 2

    async def test_lag_agrees_with_read_after(self, buf):
        """The cheap count must not drift from what the sender will actually send."""
        for i in range(7):
            buf.submit(_sweep(BASE + timedelta(seconds=i), n=3))
        await buf.flush()
        cursor = buf.cursor_of((await buf.read_after(None, limit=5))[-1])
        rows, _ = await buf.lag_after(cursor)
        assert rows == len(await buf.read_after(cursor, limit=10_000))


class TestRetentionBoundary:
    async def test_retention_days_is_the_number_of_days_kept(self, tmp_path):
        now = BASE  # noon: before PRUNE_AT there is one extra
        b = Buffer(tmp_path / "buffer", retention_days=3, clock=lambda: now)
        await b.open()
        try:
            for age in range(6):
                b.submit(_sweep(now - timedelta(days=age), n=1))
            await b.flush()
            await b.prune()
            days = sorted(p.stem for p in (tmp_path / "buffer").glob("2*.sqlite"))
            assert len(days) == 3, days
            assert days[-1] == now.strftime("%Y%m%d")
        finally:
            await b.close()

    async def test_todays_file_survives_retention_of_one(self, tmp_path):
        b = Buffer(tmp_path / "buffer", retention_days=1)
        await b.open()
        try:
            b.submit(_sweep(datetime.now(UTC), n=1))
            await b.flush()
            await b.prune()
            assert len(await b.read_after(None)) == 1
        finally:
            await b.close()


class TestStats:
    async def test_counts_and_timestamps_are_reported(self, buf):
        first = datetime.now(UTC) - timedelta(minutes=10)
        last = datetime.now(UTC) - timedelta(minutes=1)
        buf.submit(_sweep(first, n=2))
        buf.submit(_sweep(last, n=2))
        await buf.flush()
        await buf.refresh_stats()
        health = buf._health
        assert sum(d["rows"] for d in health.days) == 4
        assert health.oldest_ts is not None and health.newest_ts is not None
        # Millisecond truncation, so compare at second resolution.
        assert abs((health.oldest_ts - first).total_seconds()) < 1
        assert abs((health.newest_ts - last).total_seconds()) < 1

    async def test_the_high_water_cursor_is_on_the_status_page(self, buf):
        """The one number an operator needs to tell a server to skip what is
        buffered: `sent_cursor`/`acked_cursor` freeze when the socket goes,
        the high-water mark does not."""
        buf.submit(_sweep(BASE, n=3))
        await buf.flush()
        await buf.refresh_stats()
        assert buf._health.newest_cursor == await buf.high_water()
        assert buf._health.snapshot()["newest_cursor"] == buf._health.newest_cursor

    async def test_cached_counts_match_a_full_rescan(self, buf):
        """The incremental counters must not drift from the truth on disk."""
        for i in range(10):
            buf.submit(_sweep(BASE + timedelta(seconds=i), n=3))
        await buf.flush()
        cached = dict(buf._day_rows)
        await _rescan(buf)
        assert buf._day_rows == cached

    async def test_sequence_survives_a_reopen(self, tmp_path):
        """A restart must never hand out a sequence number twice."""
        directory = tmp_path / "buffer"
        b = Buffer(directory)
        await b.open()
        b.submit(_sweep(BASE, n=3))
        await b.flush()
        last = (await b.read_after(None))[-1].seq
        await b.close()

        b2 = Buffer(directory)
        await b2.open()
        try:
            b2.submit(_sweep(BASE + timedelta(seconds=1), n=3))
            await b2.flush()
            rows = await b2.read_after(None)
            assert [r.seq for r in rows] == sorted(r.seq for r in rows)
            assert len({r.seq for r in rows}) == 6
            assert min(r.seq for r in rows[3:]) > last
        finally:
            await b2.close()


class TestCorruption:
    async def test_a_corrupt_file_inside_the_window_is_fatal_not_a_traceback(self, tmp_path):
        directory = tmp_path / "buffer"
        directory.mkdir(parents=True)
        today = datetime.now(UTC).strftime("%Y%m%d")
        (directory / f"{today}.sqlite").write_bytes(b"this is not a database")
        b = Buffer(directory, retention_days=30)
        with pytest.raises(FatalError, match="unusable"):
            await b.open()
        await b.close()


class TestSequenceHighWater:
    async def test_the_sequence_survives_every_day_file_being_pruned(self, tmp_path):
        """The failure this defends against is silent and total.

        The durable cursor lives in meta.sqlite, which prune never touches. If
        the sequence were derived from the day files alone, a tap that was off
        for longer than its retention window would restart numbering at 1 —
        below a cursor the server still holds — and every subsequent row would
        sort before it. Nothing would ever be uploaded again, and the status
        page would report zero lag because there is nothing "after" the cursor.
        """
        directory = tmp_path / "buffer"
        b = Buffer(directory, retention_days=1)
        await b.open()
        b.submit(_sweep(datetime.now(UTC), n=5))
        await b.flush()
        rows = await b.read_after(None)
        last_seq = rows[-1].seq
        assert last_seq == 5
        await b.close()

        # Every day file ages out while tap is switched off.
        for path in directory.glob("2*.sqlite*"):
            path.unlink()

        b2 = Buffer(directory, retention_days=1)
        await b2.open()
        try:
            assert (directory / "meta.sqlite").exists()
            b2.submit(_sweep(datetime.now(UTC), n=3))
            await b2.flush()
            fresh = await b2.read_after(None)
            assert [r.seq for r in fresh] == [6, 7, 8], "sequence restarted below the old cursor"
            # And the old cursor still finds them.
            assert len(await b2.read_after(make_cursor(last_seq))) == 3
        finally:
            await b2.close()

    async def test_the_high_water_mark_survives_when_every_file_is_pruned(self, tmp_path):
        """Only the *last* file carries the global max, so pruning some of them
        proves nothing — the meta mark is only consulted when none survive."""
        directory = tmp_path / "buffer"
        b = Buffer(directory, retention_days=1)
        await b.open()
        try:
            b.submit(_sweep(datetime.now(UTC) - timedelta(days=10), n=4))
            await b.flush()
            before = b._next_seq
            assert before == 5
            await b.prune()
            assert not list(directory.glob("2*.sqlite")), "the fixture must prune everything"
            assert b._next_seq >= before, "the sequence restarted after a full prune"
            b.submit(_sweep(datetime.now(UTC), n=1))
            await b.flush()
            assert (await b.read_after(None))[-1].seq >= before
        finally:
            await b.close()


class TestReadSkipsFilesBelowTheCursor:
    async def test_a_day_file_entirely_below_the_cursor_is_not_queried(self, tmp_path):
        """Backfill used to run a LIMIT query against every day file and merge
        30x more rows than it returned — on the writer thread."""
        b = Buffer(tmp_path / "buffer", retention_days=30)
        await b.open()
        try:
            now = datetime.now(UTC)
            for age in (3, 2, 1, 0):
                b.submit(_sweep(now - timedelta(days=age), n=2))
            await b.flush()
            rows = await b.read_after(None)
            assert len(rows) == 8

            # A cursor past the first two days: those files must be skipped.
            cursor = make_cursor(rows[3].seq)
            skipped = [d for d in b._day_files() if b._skip(d, rows[3].seq)]
            assert len(skipped) == 2, f"expected 2 files below the cursor, skipped {skipped}"
            assert len(await b.read_after(cursor)) == 4
        finally:
            await b.close()


class TestShutdownDoesNotLoseADequeuedBatch:
    async def test_cancelling_the_writer_still_commits_what_it_took(self, tmp_path):
        """`run()` pulls sweeps out of the queue before committing them.

        Cancelling the task used to cancel the executor job before the worker
        picked it up, and `flush()` could not recover the batch because it was
        no longer in the queue. That is the loss `flush()` exists to prevent.
        """
        b = Buffer(tmp_path / "buffer", retention_days=30)
        await b.open()
        try:
            writer = asyncio.create_task(b.run())
            for i in range(10):
                b.submit(_sweep(BASE + timedelta(seconds=i), n=2))
            # Let run() dequeue but cancel it as promptly as possible.
            await asyncio.sleep(0)
            writer.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await writer
            await b.flush()
            rows = await b.read_after(None)
            assert len(rows) == 20, f"lost {20 - len(rows)} rows on shutdown"
        finally:
            await b.close()


class TestEmptySweep:
    async def test_a_sweep_with_no_outlets_does_not_crash_the_writer(self, buf):
        """`by_day.setdefault` creates an empty list before the outlet loop, so
        a device that reports no outlets used to raise IndexError out of the
        writer — which the supervisor turns into a process exit, taking any
        other days in the same batch with it."""
        buf.submit(Sweep(device_id="EMPTY", ts=BASE, outlets=[]))
        await buf.flush()
        assert await buf.read_after(None) == []
        # And a real sweep in the same batch still lands.
        buf.submit(Sweep(device_id="EMPTY", ts=BASE, outlets=[]))
        buf.submit(_sweep(BASE + timedelta(seconds=1), n=2))
        await buf.flush()
        assert len(await buf.read_after(None)) == 2


class TestRowFormat:
    """The on-disk row layout.

    Measured against eight hours of real P316M data, the original layout cost
    110 bytes/row, of which 82 were the `device_id` (40 chars) and `child_id`
    (42 chars) hex strings repeated on every row — 456 MB/day and 13.7 GB for a
    30-day buffer at 48 metered outlets, against a README estimate of 36
    bytes/row. Plug identity is interned per day file instead.
    """

    @staticmethod
    def _day_file(tmp_path, day: str):
        return tmp_path / "buffer" / f"{day}.sqlite"

    async def test_reading_rows_do_not_repeat_the_id_strings(self, buf, tmp_path):
        """The point of the change, asserted on the file's bytes.

        Twenty sweeps of two outlets is forty readings but still two plugs. The
        id occurs four times — `device_id` and `child_id` of each `plugs` row —
        and the count does not move with the number of readings, which is the
        whole claim. Querying the table could not show this: it can only ever
        return the columns it still has, so it would pass however the rows were
        stored.
        """
        dev = "DEADBEEF" * 5

        async def occurrences(path, sweeps):
            b = Buffer(path, retention_days=30)
            await b.open()
            for i in range(sweeps):
                b.submit(_sweep(BASE + timedelta(seconds=i), device_id=dev, n=2))
            await b.flush()
            await b.close()
            f = path / f"{DAY}.sqlite"
            conn = sqlite3.connect(f)
            try:
                conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                cols = {r[1] for r in conn.execute("PRAGMA table_info(readings)")}
                assert "device_id" not in cols and "child_id" not in cols
                assert "plug" in cols
                assert conn.execute("SELECT count(*) FROM readings").fetchone()[0] == sweeps * 2
            finally:
                conn.close()
            return f.read_bytes().count(dev.encode())

        few = await occurrences(tmp_path / "few", 20)
        many = await occurrences(tmp_path / "many", 400)

        # 40 readings and 800 readings, two plugs either way. The id's footprint
        # in the file does not move with the number of readings — which is the
        # entire claim, and the one thing querying the table cannot show, since
        # a SELECT can only ever return the columns the table still has.
        assert few == many, f"{few} occurrences at 40 rows, {many} at 800"
        assert many <= 8, f"{many} occurrences for two plugs"

    async def test_identity_still_roundtrips_through_the_public_api(self, buf):
        """Interning is invisible above the buffer: callers still get strings."""
        buf.submit(_sweep(BASE, device_id="DEV9", n=3))
        await buf.flush()
        rows = await buf.read_after(None)
        assert {r.device_id for r in rows} == {"DEV9"}
        assert {r.child_id for r in rows} == {"DEV900", "DEV901", "DEV902"}

    async def test_a_single_outlet_devices_empty_child_id_roundtrips(self, buf):
        """`''` is a real plug identity, not a missing one."""
        buf.submit(
            Sweep(
                device_id="EP10",
                ts=BASE,
                outlets=[OutletReading(child_id="", alias="lamp", relay_on=True)],
            )
        )
        await buf.flush()
        (row,) = await buf.read_after(None)
        assert row.device_id == "EP10"
        assert row.child_id == ""

    async def test_a_day_file_resolves_its_own_plugs(self, buf, tmp_path):
        """Self-contained: retention stays an unlink and an archived day reads alone."""
        buf.submit(_sweep(BASE, n=2))
        await buf.flush()

        conn = sqlite3.connect(self._day_file(tmp_path, DAY))
        try:
            plugs = {
                (d, c): p for p, d, c in conn.execute("SELECT plug, device_id, child_id FROM plugs")
            }
            refs = {r[0] for r in conn.execute("SELECT DISTINCT plug FROM readings")}
        finally:
            conn.close()
        assert refs == set(plugs.values())
        assert ("DEV1", "DEV100") in plugs

    async def test_one_plug_gets_one_id_however_many_rows_it_writes(self, buf, tmp_path):
        for i in range(20):
            buf.submit(_sweep(BASE + timedelta(seconds=i), n=2))
        await buf.flush()

        conn = sqlite3.connect(self._day_file(tmp_path, DAY))
        try:
            assert conn.execute("SELECT count(*) FROM plugs").fetchone()[0] == 2
            assert conn.execute("SELECT count(*) FROM readings").fetchone()[0] == 40
        finally:
            conn.close()

    async def test_a_plug_appearing_mid_day_is_interned_then(self, buf):
        buf.submit(_sweep(BASE, device_id="DEV1", n=1))
        await buf.flush()
        buf.submit(_sweep(BASE + timedelta(seconds=1), device_id="DEV2", n=1))
        await buf.flush()

        rows = await buf.read_after(None)
        assert [r.device_id for r in rows] == ["DEV1", "DEV2"]

    async def test_ids_are_reused_after_a_reopen_not_duplicated(self, tmp_path):
        """A restart mid-day must not intern the same plug twice."""
        b = Buffer(tmp_path / "buffer", retention_days=30)
        await b.open()
        b.submit(_sweep(BASE, n=2))
        await b.flush()
        await b.close()

        b = Buffer(tmp_path / "buffer", retention_days=30)
        await b.open()
        b.submit(_sweep(BASE + timedelta(seconds=1), n=2))
        await b.flush()
        await b.close()

        conn = sqlite3.connect(tmp_path / "buffer" / f"{DAY}.sqlite")
        try:
            assert conn.execute("SELECT count(*) FROM plugs").fetchone()[0] == 2
        finally:
            conn.close()

        b = Buffer(tmp_path / "buffer", retention_days=30)
        await b.open()
        rows = await b.read_after(None)
        await b.close()
        assert len(rows) == 4
        assert {r.child_id for r in rows} == {"DEV100", "DEV101"}

    async def test_each_day_file_interns_independently(self, buf, tmp_path):
        """Ids are file-local, so a day file never depends on another to be read."""
        buf.submit(_sweep(BASE, device_id="DEV1", n=1))
        buf.submit(_sweep(BASE + timedelta(days=1), device_id="DEV1", n=1))
        await buf.flush()

        for day in (DAY, NEXT_DAY):
            conn = sqlite3.connect(self._day_file(tmp_path, day))
            try:
                assert conn.execute("SELECT count(*) FROM plugs").fetchone()[0] == 1
            finally:
                conn.close()
        rows = await buf.read_after(None)
        assert [r.device_id for r in rows] == ["DEV1", "DEV1"]

    async def test_a_realistic_row_costs_well_under_the_old_layout(self, tmp_path):
        """A regression bound on the thing this change exists to fix.

        Six outlets with production-shaped ids (40- and 42-char hex), one
        sweep a second. The old layout measured 110 bytes/row on real data.
        """
        dev = "80223EF61B733B9D9C68C0136D34539625CD2D6B"
        b = Buffer(tmp_path / "buffer", retention_days=30)
        await b.open()
        for i in range(600):
            b.submit(
                Sweep(
                    device_id=dev,
                    ts=BASE + timedelta(seconds=i),
                    outlets=[
                        OutletReading(
                            child_id=f"{dev}{j:02d}",
                            alias=f"Tapo P316M_{j + 1}",
                            relay_on=True,
                            power_mw=0 if j else 12_345,
                            voltage_mv=120_500,
                            current_ma=0 if j else 103,
                            energy_wh=0 if j else 42,
                        )
                        for j in range(6)
                    ],
                )
            )
        await b.flush()
        await b.close()

        path = tmp_path / "buffer" / f"{DAY}.sqlite"
        conn = sqlite3.connect(path)
        try:
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            n = conn.execute("SELECT count(*) FROM readings").fetchone()[0]
        finally:
            conn.close()
        assert n == 3600
        per_row = path.stat().st_size / n
        assert per_row < 40, f"{per_row:.1f} bytes/row; the old layout was 110"


class TestLegacyRowFormatMigration:
    """A buffer written before plug identity was interned must still open.

    tap's whole job is to survive, and the buffer is the thing it survives *in*.
    A running collector with days of unshipped readings must not meet a
    crash-loop because the row layout changed underneath it.
    """

    LEGACY = """
    CREATE TABLE readings (
        seq INTEGER PRIMARY KEY, ts_ms INTEGER NOT NULL,
        device_id TEXT NOT NULL, child_id TEXT NOT NULL, relay_on INTEGER NOT NULL,
        power_mw INTEGER, voltage_mv INTEGER, current_ma INTEGER, energy_wh INTEGER
    );
    """

    # Derived from the wall clock, never hardcoded. `Buffer.open()` prunes
    # before it rescans, so a fixture written at a fixed date is unlinked —
    # not migrated — the moment `retention_days` elapses past it, and every
    # test here would fail for a reason that has nothing to do with the code.
    @staticmethod
    def _today():
        """A recent instant, its UTC day, and its epoch ms.

        In the past, because the buffer refuses future timestamps, and far
        enough from midnight that a sweep submitted a second later is still in
        the same day file.
        """
        now = datetime.now(UTC)
        anchor = now - timedelta(minutes=5)
        if anchor.date() != now.date():
            # Inside the first five minutes of a UTC day; stay in today.
            anchor = now.replace(hour=0, minute=0, second=30, microsecond=0)
        return anchor.strftime("%Y%m%d"), int(anchor.timestamp() * 1000), anchor

    def _legacy_file(self, tmp_path, rows):
        d = tmp_path / "buffer"
        d.mkdir(parents=True, exist_ok=True)
        day, _, _ = self._today()
        conn = sqlite3.connect(d / f"{day}.sqlite")
        try:
            conn.executescript(self.LEGACY)
            conn.executemany(
                "INSERT INTO readings VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                rows,
            )
            conn.commit()
        finally:
            conn.close()
        return d

    async def test_a_legacy_day_file_opens_and_reads(self, tmp_path):
        _, ts, base = self._today()
        self._legacy_file(
            tmp_path,
            [
                (1, ts, "DEV1", "DEV100", 1, 1000, 119_000, 8, 3),
                (2, ts, "DEV1", "DEV101", 0, None, 119_000, None, None),
            ],
        )
        b = Buffer(tmp_path / "buffer", retention_days=30)
        await b.open()
        rows = await b.read_after(None)
        await b.close()

        assert [(r.seq, r.device_id, r.child_id) for r in rows] == [
            (1, "DEV1", "DEV100"),
            (2, "DEV1", "DEV101"),
        ]
        assert rows[0].power_mw == 1000
        assert rows[1].power_mw is None
        assert rows[1].relay_on is False

    async def test_migration_preserves_the_sequence_so_the_server_cursor_holds(self, tmp_path):
        """Renumbering would replay or strand rows against a cursor the server holds."""
        _, ts, base = self._today()
        self._legacy_file(tmp_path, [(41, ts, "DEV1", "DEV100", 1, 1000, 119_000, 8, 3)])

        b = Buffer(tmp_path / "buffer", retention_days=30)
        await b.open()
        b.submit(_sweep(base + timedelta(seconds=1), n=1))
        await b.flush()
        rows = await b.read_after(None)
        await b.close()

        assert [r.seq for r in rows] == [41, 42]

    async def test_a_migrated_file_accepts_new_rows_for_the_same_plug(self, tmp_path):
        """The interned id has to match what the migration assigned, not a fresh one."""
        _, ts, base = self._today()
        self._legacy_file(tmp_path, [(1, ts, "DEV1", "DEV100", 1, 1000, 119_000, 8, 3)])

        b = Buffer(tmp_path / "buffer", retention_days=30)
        await b.open()
        b.submit(_sweep(base + timedelta(seconds=1), n=1))
        await b.flush()
        await b.close()

        conn = sqlite3.connect(tmp_path / "buffer" / f"{self._today()[0]}.sqlite")
        try:
            assert conn.execute("SELECT count(*) FROM plugs").fetchone()[0] == 1
            assert conn.execute("SELECT count(*) FROM readings").fetchone()[0] == 2
            cols = {r[1] for r in conn.execute("PRAGMA table_info(readings)")}
            assert "device_id" not in cols
        finally:
            conn.close()

    async def test_migration_runs_once_not_on_every_open(self, tmp_path):
        _, ts, base = self._today()
        self._legacy_file(tmp_path, [(1, ts, "DEV1", "DEV100", 1, 1000, 119_000, 8, 3)])

        for _ in range(3):
            b = Buffer(tmp_path / "buffer", retention_days=30)
            await b.open()
            rows = await b.read_after(None)
            await b.close()
            assert len(rows) == 1

        conn = sqlite3.connect(tmp_path / "buffer" / f"{self._today()[0]}.sqlite")
        try:
            assert conn.execute("SELECT count(*) FROM plugs").fetchone()[0] == 1
        finally:
            conn.close()

    async def test_an_empty_legacy_file_migrates_cleanly(self, tmp_path):
        self._legacy_file(tmp_path, [])
        b = Buffer(tmp_path / "buffer", retention_days=30)
        await b.open()
        assert await b.read_after(None) == []
        b.submit(_sweep(self._today()[2], n=1))
        await b.flush()
        assert len(await b.read_after(None)) == 1
        await b.close()


class TestPlugReferenceIntegrity:
    """Interning creates an invariant that did not exist before: every reading's
    `plug` must resolve. It is enforced by writing both in one transaction, but
    an unenforced invariant that fails *silently* is the bad kind.

    An INNER JOIN would drop the unresolvable row while `lag_after` — which does
    not join at all — kept counting it, so the uplink would report a backlog it
    could never read past, forever, with nothing logged.
    """

    async def test_a_dangling_plug_is_loud_rather_than_a_silent_short_read(self, buf, tmp_path):
        buf.submit(_sweep(BASE, n=2))
        await buf.flush()

        path = tmp_path / "buffer" / f"{DAY}.sqlite"
        conn = sqlite3.connect(path)
        try:
            conn.execute(
                "INSERT INTO readings (seq, ts_ms, plug, relay_on) VALUES (99, ?, 77, 1)",
                (int(BASE.timestamp() * 1000),),
            )
            conn.commit()
        finally:
            conn.close()

        b = Buffer(tmp_path / "buffer", retention_days=30)
        await b.open()
        try:
            with pytest.raises(FatalError) as e:
                await b.read_after(None)
        finally:
            await b.close()
        assert "77" in str(e.value)
        assert DAY in str(e.value)

    async def test_lag_and_read_agree_when_every_plug_resolves(self, buf):
        """The condition the loud failure protects: these two must not diverge."""
        for i in range(5):
            buf.submit(_sweep(BASE + timedelta(seconds=i), n=2))
        await buf.flush()

        rows = await buf.read_after(None, limit=1000)
        lag, _ = await buf.lag_after(None)
        assert lag == len(rows) == 10


class TestMigrationNeverLosesRows:
    """The migration copies via a JOIN and then DROPs the source. A join that
    under-matches would destroy unshipped readings permanently, in the one code
    path whose entire reason for existing is that it must not.

    Both cases below are constructed, not reachable from a file tap itself
    wrote — which is the point. The guard is there so that if the invariant is
    ever wrong, the file survives and says so.
    """

    # No column types, so SQLite applies no affinity and an integer id stays an
    # integer. `plugs.device_id` is TEXT, so the copy stores '1' and the join's
    # '1' = 1 is false for every row: a total under-match.
    UNTYPED = """
    CREATE TABLE readings (
        seq INTEGER PRIMARY KEY, ts_ms, device_id, child_id, relay_on,
        power_mw, voltage_mv, current_ma, energy_wh
    );
    """

    def _file(self, tmp_path, schema, rows):
        day, ts, _ = TestLegacyRowFormatMigration._today()
        d = tmp_path / "buffer"
        d.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(d / f"{day}.sqlite")
        try:
            conn.executescript(schema)
            conn.executemany(
                "INSERT INTO readings VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [(seq, ts, dev, child, 1, 1000, 119_000, 8, 3) for seq, dev, child in rows],
            )
            conn.commit()
        finally:
            conn.close()
        return d, day

    async def test_a_migration_that_would_drop_rows_refuses(self, tmp_path):
        d, _ = self._file(tmp_path, self.UNTYPED, [(1, 1, 100), (2, 1, 101)])

        with pytest.raises(FatalError) as e:
            await Buffer(d, retention_days=30).open()
        assert "migrated" in str(e.value)
        assert "drop 2 of 2 rows" in str(e.value)

    async def test_the_source_survives_the_refusal(self, tmp_path):
        """A refusal must roll back, not leave the file half-converted."""
        d, day = self._file(tmp_path, self.UNTYPED, [(1, 1, 100), (2, 1, 101)])

        with pytest.raises(FatalError):
            await Buffer(d, retention_days=30).open()

        conn = sqlite3.connect(d / f"{day}.sqlite")
        try:
            cols = {r[1] for r in conn.execute("PRAGMA table_info(readings)")}
            assert "device_id" in cols, "the legacy table was dropped despite the refusal"
            assert conn.execute("SELECT count(*) FROM readings").fetchone()[0] == 2
        finally:
            conn.close()

    async def test_a_null_child_id_is_refused_rather_than_silently_dropped(self, tmp_path):
        """`NULL = NULL` is false, so such a row can never join to its plug."""
        d, day = self._file(tmp_path, self.UNTYPED, [(1, "DEV1", None)])

        with pytest.raises(FatalError) as e:
            await Buffer(d, retention_days=30).open()
        assert str(d / f"{day}.sqlite") in str(e.value)

        conn = sqlite3.connect(d / f"{day}.sqlite")
        try:
            assert conn.execute("SELECT count(*) FROM readings").fetchone()[0] == 1
        finally:
            conn.close()


class TestPruneForgetsThePlugCache:
    async def test_pruning_a_day_drops_its_intern_table_from_memory(self, tmp_path):
        b = Buffer(tmp_path / "buffer", retention_days=1)
        await b.open()
        old_day = datetime.now(UTC) - timedelta(days=5)
        b.submit(_sweep(old_day, n=2))
        await b.flush()
        assert old_day.strftime("%Y%m%d") in b._day_plugs

        await b.prune()

        stale = old_day.strftime("%Y%m%d")
        assert stale not in b._day_rows
        assert stale not in b._day_plugs, "the intern cache outlived its day file"
        await b.close()


class TestTheRosterSchemaMigration:
    """`CREATE TABLE IF NOT EXISTS` leaves an existing `devices` table alone, so a
    buffer written before the roster grew `has_emeter`/`device_alias` keeps the old
    shape and every read of them fails. Dropping the table instead would discard
    the aliases, and those are what drive machine assignment on the server.
    """

    async def test_an_existing_roster_gains_the_new_columns(self, tmp_path) -> None:
        import sqlite3

        from tap.buffer import Buffer

        # A buffer as an older tap left it: the pre-migration `devices` shape,
        # with a row in it.
        (tmp_path / "buffer").mkdir()
        old = sqlite3.connect(tmp_path / "buffer" / "meta.sqlite")
        old.executescript(
            """
            CREATE TABLE devices (
                device_id TEXT NOT NULL,
                child_id  TEXT NOT NULL,
                alias     TEXT NOT NULL DEFAULT '',
                last_seen INTEGER NOT NULL,
                PRIMARY KEY (device_id, child_id)
            );
            INSERT INTO devices VALUES ('DEV1', 'DEV100', 'Blackout - M0013', 0);
            """
        )
        old.commit()
        old.close()

        buf = Buffer(tmp_path / "buffer", retention_days=30)
        await buf.open()
        try:
            roster = await buf.aliases()
        finally:
            await buf.close()

        assert len(roster) == 1
        entry = roster[0]
        assert entry["alias"] == "Blackout - M0013", "the alias must survive the migration"
        # Defaults are the safe error either way: the server filters energy charts
        # on has_emeter, so a wrong FALSE would make the outlet vanish; an empty
        # device alias leaves the server's existing strip name alone.
        assert entry["has_emeter"] is True
        assert entry["device_alias"] == ""

    async def test_opening_twice_is_not_an_error(self, tmp_path) -> None:
        """The migration runs on every open, so it has to be idempotent."""
        from tap.buffer import Buffer

        for _ in range(2):
            buf = Buffer(tmp_path / "buffer", retention_days=30)
            await buf.open()
            await buf.close()
