"""Pruning raw readings, and the guards that decide when it must not happen.

tap at 1 Hz produces ~4.23M rows/day against today's ~200k, into a table that
has never had a row deleted. Pruning is how that stays survivable.

Almost everything here is about refusing to prune. Raw readings are the only
copy of the data: the rollups are derived from them and several code paths
rebuild from them. A delete that runs an hour too early is not a performance
regression, it is history that no longer exists.
"""

from __future__ import annotations

import contextlib
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import duckdb
import pytest

from juice import minutes
from juice.rollups import RETRO_PLAY_HOURS_MIGRATION
from juice.state import Calibration
from juice.store import MIN_RETENTION_DAYS, Store, _local_hour

DEV = "STRIP1"


@pytest.fixture
def store():
    with Store(":memory:") as s:
        yield s


def _seed(store: Store, *, days: int = 45) -> int:
    """Readings every 30 minutes across `days`, with all four rollups built.

    45 days rather than months: enough that a 31-day retention has two weeks
    to prune, small enough that `refresh_hourly_play_seconds` -- which walks
    each plug's rows in Python -- does not dominate the test run.
    """
    plug_id = store.ensure_plug(DEV, f"{DEV}00", "Some Machine - M0001")
    machine_id = store.ensure_machine("M0001", "Some Machine")
    # All four rollups must be non-empty or the guards (correctly) refuse to
    # prune at all, so the fixture needs a circuit and a calibration too.
    circuit_id = store.create_circuit("A", "1", "test circuit", amps=20.0)
    store.set_device_circuit(DEV, circuit_id)
    store.set_calibration(machine_id, Calibration(idle_max_rsd=0.05, play_min_rsd=0.15))
    now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    start = now - timedelta(days=days)
    store.update_assignment(plug_id, machine_id, start)
    # Seeded in SQL rather than through insert_readings: DuckDB's parameter
    # binding runs at ~425 rows/s, which turns a realistic multi-month fixture
    # into a minute of waiting per test.
    store._conn.execute(
        """
        INSERT INTO readings (ts, plug_id, watts, voltage, amps, total_kwh)
        SELECT ts, ?, 100.0, 119.0, 0.84, 5.0
        FROM generate_series(?::TIMESTAMP, ?::TIMESTAMP, INTERVAL 30 MINUTE) AS g(ts)
        """,
        [plug_id, start.replace(tzinfo=None), now.replace(tzinfo=None)],
    )
    store.refresh_hourly_usage(lookback_hours=days * 24)
    store.refresh_hourly_strip_peak(lookback_hours=days * 24)
    store.refresh_hourly_circuit_peak(lookback_hours=days * 24)
    store.refresh_hourly_play_seconds(lookback_hours=days * 24)
    minutes.refresh(store)
    minutes.backfill(store, reach=timedelta(days=days))
    store.mark_migration(RETRO_PLAY_HOURS_MIGRATION)
    return plug_id


class TestTheGuards:
    def test_zero_disables_pruning(self, store: Store) -> None:
        _seed(store)
        assert store.prunable_before(0) is None

    def test_a_retention_shorter_than_the_baseline_window_is_refused(self, store: Store) -> None:
        """`refresh_power_baselines` reads 30 days of raw. A shorter retention
        would quietly disarm overload protection rather than obviously break."""
        _seed(store)
        assert store.prunable_before(MIN_RETENTION_DAYS - 1) is None

    def test_nothing_is_pruned_before_the_rollups_have_consumed_it(self, store: Store) -> None:
        """The rollups are the reason short raw retention is acceptable at all.
        Deleting raw they have not read yet loses it from both places."""
        _seed(store)
        # Pretend hourly_usage has only been computed up to 40 days ago: the
        # 31-day cutoff must then be held back to that, not applied as asked.
        behind = datetime.now(UTC).replace(tzinfo=None) - timedelta(days=40)
        store._conn.execute("DELETE FROM hourly_usage WHERE hour_ts > ?", [behind])
        cutoff = store.prunable_before(31)
        assert cutoff is not None
        assert cutoff <= behind

    def test_an_empty_rollup_table_blocks_pruning_entirely(self, store: Store) -> None:
        """An empty rollup means its next refresh does a full backfill from raw.
        Pruning first would make that backfill silently produce a truncated
        history and then look finished."""
        _seed(store)
        store._conn.execute("DELETE FROM hourly_play_seconds")
        assert store.prunable_before(31) is None

    def test_the_refusal_names_the_empty_rollup(self, store: Store, caplog) -> None:
        _seed(store)
        store._conn.execute("DELETE FROM hourly_circuit_peak")
        assert store.prunable_before(31) is None
        assert "hourly_circuit_peak is empty" in caplog.text

    def test_a_museum_with_no_circuits_still_prunes(self, store: Store) -> None:
        """Production has none, so its circuit peaks are empty for good and it
        went from March to December 2026 without pruning, saying nothing."""
        _seed(store)
        with_circuits = store.prunable_before(31)
        store._conn.execute("DELETE FROM hourly_circuit_peak")
        store._conn.execute("DELETE FROM circuit_devices")
        cutoff = store.prunable_before(31)
        assert cutoff is not None and with_circuits is not None
        assert abs(cutoff - with_circuits) < timedelta(minutes=1)

    def test_circuit_peaks_left_by_a_removed_circuit_do_not_hold_the_cutoff(
        self, store: Store
    ) -> None:
        _seed(store)
        behind = datetime.now(UTC).replace(tzinfo=None) - timedelta(days=40)
        store._conn.execute("DELETE FROM hourly_circuit_peak WHERE hour_ts > ?", [behind])
        held = store.prunable_before(31)
        assert held is not None and held <= behind
        store._conn.execute("DELETE FROM circuit_devices")
        freed = store.prunable_before(31)
        assert freed is not None and freed > behind

    def test_having_nothing_old_enough_is_logged(self, store: Store, caplog) -> None:
        _seed(store, days=20)
        with caplog.at_level("INFO", logger="juice.store"):
            assert store.prunable_before(31) is None
        assert "nothing to prune" in caplog.text

    def test_pruning_waits_for_the_retro_play_hours_migration(self, store: Store) -> None:
        """That migration backfills play-hours across all of history, once. Run
        it after a prune and the pruned span is simply absent from it."""
        _seed(store)
        store._conn.execute(
            "DELETE FROM applied_migrations WHERE name = ?", [RETRO_PLAY_HOURS_MIGRATION]
        )
        assert store.prunable_before(31) is None

    def test_pruning_waits_for_the_minutes_to_reach_the_oldest_reading(self, store: Store) -> None:
        """They are the only fine detail kept for good, and a new database has
        weeks of readings from before they existed."""
        _seed(store)
        start, _end = store.minutes_covered()
        store._conn.execute(
            "UPDATE minute_power_span SET from_minute = ?", [start + timedelta(days=1)]
        )
        assert store.prunable_before(31) is None
        store._conn.execute("DELETE FROM minute_power_span")
        assert store.prunable_before(31) is None

    def test_pruning_stops_where_the_minutes_do(self, store: Store) -> None:
        _seed(store)
        behind = datetime.now(UTC).replace(tzinfo=None) - timedelta(days=40)
        store._conn.execute("UPDATE minute_power_span SET to_minute = ?", [behind])
        assert store.prunable_before(31) == behind

    def test_an_empty_database_prunes_nothing(self, store: Store) -> None:
        assert store.prunable_before(31) is None

    def test_backfilled_rows_the_rollups_have_not_seen_hold_the_cutoff_back(
        self, store: Store
    ) -> None:
        """A tap catching up writes rows *older* than the rollup high-water
        mark, so the ordinary cutoff sits past them and would delete them
        before any refresh reaches back that far. `ingest_backfill.oldest_ts`
        already records how far back the next refresh must go; the prune has to
        respect the same mark or the two halves disagree and the rows are gone
        from raw and rollups both."""
        _seed(store)
        backfilled = datetime.now(UTC).replace(tzinfo=None) - timedelta(days=38)

        # Without the mark the cutoff really does run past those rows -- so
        # this test cannot pass by the floor never mattering.
        unguarded = store.prunable_before(31)
        assert unguarded is not None
        assert unguarded > backfilled

        store._conn.execute(
            "INSERT INTO ingest_backfill (id, oldest_ts) VALUES (1, ?)", [backfilled]
        )
        cutoff = store.prunable_before(31)
        assert cutoff is not None
        # The whole hour, not just the row: a refresh recomputes the hour that
        # row sits in from raw, so its earlier neighbours have to survive too.
        assert cutoff <= backfilled.replace(minute=0, second=0, microsecond=0)

    def test_a_backfill_leaves_what_its_minutes_are_classified_from(self, store: Store) -> None:
        """The minutes a late reading rewrites (`minutes.rewrite_from`) read
        `minutes.WARMUP` further back: those readings survive too."""
        _seed(store)
        backfilled = (datetime.now(UTC).replace(tzinfo=None) - timedelta(days=38)).replace(
            minute=5  # early in its hour, where flooring to the hour isn't enough
        )
        store._conn.execute(
            "INSERT INTO ingest_backfill (id, oldest_ts) VALUES (1, ?)", [backfilled]
        )
        cutoff = store.prunable_before(31)
        assert cutoff is not None
        assert cutoff <= minutes.rewrite_from(backfilled) - minutes.WARMUP

    def test_a_backfill_landing_after_the_cutoff_was_computed_stops_the_delete(
        self, store: Store
    ) -> None:
        """The floor in `prunable_before` runs earlier, and on another
        connection: ingest commits while retention is still deciding. Without a
        re-check at the delete, a tap catching up in that window loses exactly
        the rows it just handed over."""
        _seed(store)
        before = store.prunable_before(31)
        assert before is not None
        # Prove the delete would otherwise have work to do, so a later "0" is
        # the guard refusing and not an empty window.
        assert (
            store._conn.execute("SELECT count(*) FROM readings WHERE ts < ?", [before]).fetchone()[
                0
            ]
            > 0
        )

        landed = before - timedelta(days=3)
        store._conn.execute("INSERT INTO ingest_backfill (id, oldest_ts) VALUES (1, ?)", [landed])
        assert store.prune_readings(before) == 0
        # And nothing was deleted on the way to refusing.
        assert (
            store._conn.execute("SELECT count(*) FROM readings WHERE ts < ?", [before]).fetchone()[
                0
            ]
            > 0
        )

    def test_a_backfill_committed_as_the_delete_begins_survives(self, tmp_path) -> None:
        """The re-check and the delete see one snapshot: ingest committing
        between them is invisible to the delete, or the re-check sees it."""
        with Store(str(tmp_path / "race.duckdb")) as store:
            plug = _seed(store)
            before = store.prunable_before(31)
            assert before is not None
            landed = before - timedelta(days=3, minutes=7)
            ingest = store._conn.cursor()

            class Racy:
                def __init__(self, real) -> None:
                    self.real = real

                def execute(self, sql, *args):
                    if sql.startswith("BEGIN"):  # a tap catching up, just now
                        ingest.execute(
                            "INSERT INTO readings (ts, plug_id, watts) VALUES (?, ?, 1.0)",
                            [landed, plug],
                        )
                        ingest.execute(
                            "INSERT INTO ingest_backfill (id, oldest_ts) VALUES (1, ?)", [landed]
                        )
                    return self.real.execute(sql, *args)

                def __getattr__(self, name):
                    return getattr(self.real, name)

            store.prune_readings(before, conn=Racy(store._conn.cursor()))  # type: ignore[arg-type]
            survived = store._conn.execute(
                "SELECT count(*) FROM readings WHERE ts = ?", [landed]
            ).fetchone()[0]
            assert survived == 1

    def test_a_retired_backfill_mark_stops_holding_the_cutoff_back(self, store: Store) -> None:
        """`clear_pending_backfill` is what a rollup pass calls once it has
        covered those hours. After that the rows are in the rollups and the
        ordinary cutoff applies again -- otherwise one catch-up would pin
        retention forever."""
        _seed(store)
        backfilled = datetime.now(UTC).replace(tzinfo=None) - timedelta(days=38)
        store._conn.execute(
            "INSERT INTO ingest_backfill (id, oldest_ts) VALUES (1, ?)", [backfilled]
        )
        assert store.prunable_before(31) <= backfilled

        store.clear_pending_backfill(store.backfill_mark())
        cutoff = store.prunable_before(31)
        assert cutoff is not None
        assert cutoff > backfilled


class TestPruning:
    def test_old_rows_go_and_recent_rows_stay(self, store: Store) -> None:
        _seed(store)
        cutoff = store.prunable_before(31)
        assert cutoff is not None
        before = store._conn.execute("SELECT count(*) FROM readings").fetchone()[0]
        deleted = store.prune_readings(cutoff)
        after = store._conn.execute("SELECT count(*) FROM readings").fetchone()[0]
        assert deleted > 0
        assert before - after == deleted
        assert (
            store._conn.execute("SELECT count(*) FROM readings WHERE ts < ?", [cutoff]).fetchone()[
                0
            ]
            == 0
        )

    def test_the_rollups_keep_the_history_the_raw_rows_no_longer_hold(self, store: Store) -> None:
        """The whole point: the detail goes, the shape stays."""
        _seed(store)
        hours_before = store._conn.execute("SELECT count(*) FROM hourly_usage").fetchone()[0]
        store.prune_readings(store.prunable_before(31))
        assert (
            store._conn.execute("SELECT count(*) FROM hourly_usage").fetchone()[0] == hours_before
        )

    def test_pruning_twice_is_harmless(self, store: Store) -> None:
        _seed(store)
        cutoff = store.prunable_before(31)
        store.prune_readings(cutoff)
        assert store.prune_readings(cutoff) == 0


class TestTheMarkAndTheDeleteCommitTogether:
    """`raw_prune_mark` is what later tells a rebuild that the hours before the
    cut are unrecomputable rather than merely absent. A delete that lands
    without its mark is therefore the worst of both: raw is gone, and nothing
    records that it went, so the next rebuild deletes rollup history it cannot
    regenerate and reports success.
    """

    class _FailsOnTheMark:
        """A connection that refuses the mark and passes everything else on."""

        def __init__(self, real) -> None:
            self._real = real
            self.rolled_back = False

        def execute(self, sql: str, *args):
            if "raw_prune_mark" in sql and sql.lstrip().upper().startswith("INSERT"):
                raise RuntimeError("no space left on device")
            if sql.strip().upper() == "ROLLBACK":
                self.rolled_back = True
            return self._real.execute(sql, *args)

    def test_a_mark_that_cannot_be_written_takes_the_delete_with_it(self, store: Store) -> None:
        _seed(store)
        cutoff = store.prunable_before(31)
        assert cutoff is not None
        doomed = "SELECT count(*) FROM readings WHERE ts < ?"
        before = store._conn.execute(doomed, [cutoff]).fetchone()[0]
        assert before > 0, "the fixture must give the prune something to delete"

        conn = self._FailsOnTheMark(store._conn)
        with pytest.raises(RuntimeError):
            store.prune_readings(cutoff, conn=conn)

        assert conn.rolled_back, "the transaction must be rolled back, not left open"
        assert store._conn.execute(doomed, [cutoff]).fetchone()[0] == before, (
            "raw was deleted with nothing recording that the cut happened"
        )
        assert store._unrecomputable_before() is None

    class _FailsOnTheMarkAndTheRollback(_FailsOnTheMark):
        """The rollback fails too -- a disk that is out of space fails both."""

        def execute(self, sql: str, *args):
            if sql.strip().upper() == "ROLLBACK":
                self.rolled_back = True
                raise RuntimeError("rollback also failed")
            return super().execute(sql, *args)

    def test_a_failing_rollback_does_not_mask_what_actually_went_wrong(self, store: Store) -> None:
        """`retention_loop` logs the exception and moves on, so the exception
        it logs has to be the real one. A rollback error thrown from the
        handler replaces `no space left on device` with `rollback also failed`
        in the only record anyone gets."""
        _seed(store)
        cutoff = store.prunable_before(31)

        with pytest.raises(RuntimeError, match="no space left on device"):
            store.prune_readings(cutoff, conn=self._FailsOnTheMarkAndTheRollback(store._conn))

    def test_a_failed_prune_leaves_no_transaction_open_on_the_connection(
        self, store: Store
    ) -> None:
        """The retention worker holds one connection for the life of the
        process. A transaction left open on it freezes every later read on a
        stale snapshot and makes every later BEGIN raise, and the only symptom
        is `retention pass failed` once every six hours."""
        _seed(store)
        cutoff = store.prunable_before(31)
        conn = store.new_connection()
        try:
            with pytest.raises(RuntimeError):
                store.prune_readings(cutoff, conn=self._FailsOnTheMark(conn))
            # The proof: a fresh transaction can still be started on it.
            conn.execute("BEGIN TRANSACTION")
            conn.execute("ROLLBACK")
            assert store.prune_readings(cutoff, conn=conn) > 0, (
                "the connection must still be usable for a real prune"
            )
        finally:
            conn.close()

    def test_a_successful_prune_leaves_the_mark_at_the_cut(self, store: Store) -> None:
        _seed(store)
        cutoff = store.prunable_before(31)
        store.prune_readings(cutoff)
        assert store._unrecomputable_before() == cutoff.replace(tzinfo=None)


class TestACheckpointThatCannotRun:
    def test_a_write_in_flight_is_not_a_warning(self, tmp_path, caplog) -> None:
        """Tap commits several times a second, so this is the usual case, and
        DuckDB's next automatic checkpoint frees the blocks."""
        with Store(tmp_path / "juice.duckdb") as store:
            _seed(store)
            store._conn.execute("INSERT INTO ingest_cursors VALUES ('tap', 'buf', '1', now())")
            cutoff = store.prunable_before(31)
            assert cutoff is not None
            # What each batch does that a checkpoint cannot run beside: an
            # update. Inserts alone do not stop it.
            ingest = store.new_connection()
            ingest.execute("BEGIN")
            ingest.execute("UPDATE ingest_cursors SET cursor = '2'")
            with caplog.at_level("INFO", logger="juice.store"):
                assert store.prune_readings(cutoff) > 0
            ingest.execute("COMMIT")
        assert "a write was in flight" in caplog.text
        assert not [r for r in caplog.records if r.levelname == "WARNING"]


class TestRebuildsSurvivePruning:
    """Two paths delete a rollup and recompute it from raw. After a prune the
    raw for older hours is gone, so a naive rebuild would erase history that
    cannot be regenerated -- and `rebuild_play_hours` runs on recalibration,
    which is a routine operator action, not an unusual one."""

    def test_rebuilding_circuit_peaks_keeps_unrecomputable_hours(self, store: Store) -> None:
        _seed(store)
        store.prune_readings(store.prunable_before(31))
        oldest_raw = store._conn.execute("SELECT MIN(ts) FROM readings").fetchone()[0]
        before = store._conn.execute(
            "SELECT count(*) FROM hourly_circuit_peak WHERE hour_ts < ?", [oldest_raw]
        ).fetchone()[0]
        store.rebuild_hourly_circuit_peak()
        after = store._conn.execute(
            "SELECT count(*) FROM hourly_circuit_peak WHERE hour_ts < ?", [oldest_raw]
        ).fetchone()[0]
        assert after == before

    def test_rebuilding_play_hours_keeps_unrecomputable_hours(self, store: Store) -> None:
        _seed(store)
        machine_id = store.ensure_machine("M0001", "Some Machine")
        store.prune_readings(store.prunable_before(31))
        oldest_raw = store._conn.execute("SELECT MIN(ts) FROM readings").fetchone()[0]
        before = store._conn.execute(
            "SELECT count(*) FROM hourly_play_seconds WHERE hour_local < ?", [oldest_raw]
        ).fetchone()[0]
        assert before > 0, "the fixture must leave some unrecomputable history"
        store.rebuild_play_hours(machine_id)
        after = store._conn.execute(
            "SELECT count(*) FROM hourly_play_seconds WHERE hour_local < ?", [oldest_raw]
        ).fetchone()[0]
        assert after == before


def _seed_varying(store: Store, *, days: int = 45) -> tuple[int, int]:
    """Like `_seed`, but with watts that fall through each hour, so an
    hour's peak lives in the part a mid-hour prune removes."""
    plug_id = store.ensure_plug(DEV, f"{DEV}00", "Some Machine - M0001")
    machine_id = store.ensure_machine("M0001", "Some Machine")
    circuit_id = store.create_circuit("A", "1", "test circuit", amps=20.0)
    store.set_device_circuit(DEV, circuit_id)
    store.set_calibration(machine_id, Calibration(idle_max_rsd=0.05, play_min_rsd=0.15))
    now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    start = now - timedelta(days=days)
    store.update_assignment(plug_id, machine_id, start)
    store._conn.execute(
        """
        INSERT INTO readings (ts, plug_id, watts, voltage, amps, total_kwh)
        SELECT ts, ?, 200.0 - extract(minute FROM ts), 119.0, 0.84, 5.0
        FROM generate_series(?::TIMESTAMP, ?::TIMESTAMP, INTERVAL 10 MINUTE) AS g(ts)
        """,
        [plug_id, start.replace(tzinfo=None), now.replace(tzinfo=None)],
    )
    store.refresh_hourly_usage(lookback_hours=days * 24)
    store.refresh_hourly_strip_peak(lookback_hours=days * 24)
    store.refresh_hourly_circuit_peak(lookback_hours=days * 24)
    store.refresh_hourly_play_seconds(lookback_hours=days * 24)
    minutes.refresh(store)
    minutes.backfill(store, reach=timedelta(days=days))
    store.mark_migration(RETRO_PLAY_HOURS_MIGRATION)
    return plug_id, machine_id


def _prune_mid_hour(store: Store) -> datetime:
    """Prune to half past an hour, and return that hour."""
    cutoff = store.prunable_before(31).replace(minute=30, second=0, microsecond=0)
    store.prune_readings(cutoff)
    return cutoff.replace(minute=0)


class TestTheBoundaryBucketIsNotRecomputedFromItsTail:
    """A prune cuts raw at an instant, not at an hour. The rollup bucket
    *containing* that instant keeps a value computed from the whole hour, while
    raw now holds only the hour's tail. Recomputing it from what survives
    silently replaces a correct number with a smaller one -- and unlike a
    deleted bucket, nothing about the result looks wrong.
    """

    def test_rebuilding_circuit_peaks_leaves_the_boundary_hour_alone(self, store: Store) -> None:
        _seed_varying(store)
        hour = _prune_mid_hour(store)
        peak = "SELECT peak_watts FROM hourly_circuit_peak WHERE hour_ts = ?"
        before = store._conn.execute(peak, [hour]).fetchone()
        assert before is not None, "the fixture must leave a boundary bucket to protect"

        store.rebuild_hourly_circuit_peak()

        after = store._conn.execute(peak, [hour]).fetchone()
        assert after is not None, "the boundary bucket must survive the rebuild"
        assert after[0] == before[0], (
            "the boundary hour was recomputed from the readings that survived the "
            f"prune: {before[0]} became {after[0]}"
        )

    def test_rebuilding_play_hours_leaves_the_boundary_hour_alone(self, store: Store) -> None:
        _plug_id, machine_id = _seed_varying(store)
        hour_utc = _prune_mid_hour(store)
        hour_local = _local_hour(hour_utc.replace(tzinfo=UTC), ZoneInfo("America/Chicago"))
        stored = (
            "SELECT on_seconds FROM hourly_play_seconds WHERE machine_id = ? AND hour_local = ?"
        )
        before = store._conn.execute(stored, [machine_id, hour_local]).fetchone()
        assert before is not None, "the fixture must leave a boundary bucket to protect"

        store.rebuild_play_hours(machine_id)

        after = store._conn.execute(stored, [machine_id, hour_local]).fetchone()
        assert after is not None, "the boundary bucket must survive the rebuild"
        assert after[0] == before[0], (
            "the boundary hour was recomputed from the readings that survived the "
            f"prune: {before[0]} became {after[0]}"
        )


class TestARefreshDoesNotReachPastThePruneCut:
    """The refreshes are windowed, and after a tap backfill that window is not
    small: `rollup_lookback_hours` widens it to span everything ingest just
    delivered, which can reach back past the prune cut. Each refresh then does
    damage of its own kind -- the peak tables overwrite the boundary bucket
    from the tail of raw that survived it, and play-hours, which deletes its
    window before reinserting, removes every pre-cut hour and has nothing left
    to put them back from.
    """

    LOOKBACK = 45 * 24

    def test_circuit_peaks_keep_the_boundary_hour(self, store: Store) -> None:
        _seed_varying(store)
        hour = _prune_mid_hour(store)
        peak = "SELECT peak_watts FROM hourly_circuit_peak WHERE hour_ts = ?"
        before = store._conn.execute(peak, [hour]).fetchone()
        assert before is not None, "the fixture must leave a boundary bucket to protect"

        store.refresh_hourly_circuit_peak(lookback_hours=self.LOOKBACK)

        assert store._conn.execute(peak, [hour]).fetchone() == before

    def test_strip_peaks_keep_the_boundary_hour(self, store: Store) -> None:
        _seed_varying(store)
        hour = _prune_mid_hour(store)
        peak = "SELECT peak_watts FROM hourly_strip_peak WHERE hour_ts = ?"
        before = store._conn.execute(peak, [hour]).fetchone()
        assert before is not None, "the fixture must leave a boundary bucket to protect"

        store.refresh_hourly_strip_peak(lookback_hours=self.LOOKBACK)

        assert store._conn.execute(peak, [hour]).fetchone() == before

    def test_usage_keeps_the_boundary_hour(self, store: Store) -> None:
        _seed_varying(store)
        hour = _prune_mid_hour(store)
        usage = "SELECT kwh, samples FROM hourly_usage WHERE hour_ts = ?"
        before = store._conn.execute(usage, [hour]).fetchone()
        assert before is not None, "the fixture must leave a boundary bucket to protect"

        store.refresh_hourly_usage(lookback_hours=self.LOOKBACK)

        assert store._conn.execute(usage, [hour]).fetchone() == before

    def test_play_hours_keep_everything_the_cut_put_out_of_reach(self, store: Store) -> None:
        """The destructive one. `refresh_hourly_play_seconds` wipes its window
        before reinserting, so a window reaching past the cut deletes hours it
        cannot recompute -- not a wrong number, an absent one."""
        _seed_varying(store)
        hour_utc = _prune_mid_hour(store)
        hour_local = _local_hour(hour_utc.replace(tzinfo=UTC), ZoneInfo("America/Chicago"))
        stored = "SELECT hour_local, on_seconds FROM hourly_play_seconds WHERE hour_local <= ?"
        before = store._conn.execute(stored, [hour_local]).fetchall()
        assert len(before) > 1, "the fixture must leave pre-cut hours to protect"

        store.refresh_hourly_play_seconds(lookback_hours=self.LOOKBACK)

        assert store._conn.execute(stored, [hour_local]).fetchall() == before


class TestTheRetentionTask:
    def test_prune_once_respects_the_guards(self, store: Store) -> None:
        from juice.retention import prune_once

        _seed(store)
        store._conn.execute("DELETE FROM hourly_play_seconds")
        assert prune_once(store, 31) == 0

    def test_prune_once_deletes_when_it_is_safe(self, store: Store) -> None:
        from juice.retention import prune_once

        _seed(store)
        assert prune_once(store, 31) > 0

    def test_zero_days_prunes_nothing(self, store: Store) -> None:
        from juice.retention import prune_once

        _seed(store)
        assert prune_once(store, 0) == 0

    async def test_the_loop_returns_immediately_when_disabled(self, store: Store) -> None:
        """Disabled must mean the task exits, not that it spins forever doing
        nothing -- `serve` gathers it alongside the recorder."""
        import asyncio

        from juice.retention import retention_loop

        await asyncio.wait_for(retention_loop(store, 0), timeout=2)

    async def test_a_failing_pass_does_not_kill_the_loop(self, store: Store, monkeypatch) -> None:
        import asyncio

        from juice import retention

        calls = []

        def boom(*args, **kwargs):
            calls.append(1)
            raise RuntimeError("prune exploded")

        monkeypatch.setattr(retention, "prune_once", boom)
        task = asyncio.create_task(retention_loop_fast(store))
        await asyncio.sleep(0.25)
        task.cancel()
        assert len(calls) >= 2, "the loop must keep going after a failure"


class TestThePruneRunsOffTheEventLoop:
    """`retention_loop` is gathered alongside the recorder and the aiohttp
    server. A prune is guard queries, a DELETE over tens of millions of rows and
    a CHECKPOINT; run inline it stalls recorder polls, SSE delivery and every
    HTTP request for its whole duration. It cannot simply be handed to
    `asyncio.to_thread` either -- `Store._conn` is the event loop's own
    connection, shared with the recorder and the backup snapshot -- so the
    worker needs a connection of its own.
    """

    async def test_the_pass_runs_in_a_worker_with_its_own_connection(
        self, store: Store, monkeypatch
    ) -> None:
        import asyncio
        import threading

        from juice import retention

        seen: list[tuple[int, object]] = []

        def spy(store_, retention_days, *, conn=None):
            seen.append((threading.get_ident(), conn))
            return 0

        monkeypatch.setattr(retention, "prune_once", spy)
        task = asyncio.create_task(retention_loop_fast(store))
        await asyncio.sleep(0.2)
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

        assert seen, "the loop must have run a pass"
        thread_id, conn = seen[0]
        assert thread_id != threading.get_ident(), "the prune ran on the event loop thread"
        assert conn is not None, "the worker must get its own connection"
        assert conn is not store._conn, "the worker must not borrow the event loop's connection"

    async def test_the_worker_connection_is_closed_with_the_loop(self, store: Store) -> None:
        """It outlives no task: `serve` cancels the loop at shutdown, and a
        connection left open holds the database file."""
        import asyncio

        opened: list[duckdb.DuckDBPyConnection] = []
        real_new = store.new_connection

        def spy_new():
            conn = real_new()
            opened.append(conn)
            return conn

        store.new_connection = spy_new  # type: ignore[method-assign]
        task = asyncio.create_task(retention_loop_fast(store))
        await asyncio.sleep(0.15)
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

        assert opened, "the loop must have opened a worker connection"

        # The loop queues the close on its worker thread and does not wait for it.
        async def refuses_work() -> None:
            while True:
                try:
                    opened[0].execute("SELECT 1")
                except duckdb.ConnectionException:
                    return
                await asyncio.sleep(0.01)

        await asyncio.wait_for(refuses_work(), timeout=5)

    async def test_cancelling_mid_prune_does_not_close_the_connection_underneath(
        self, store: Store, monkeypatch
    ) -> None:
        """`asyncio.to_thread` cannot be interrupted. Cancelling the loop while
        a prune is in flight resumes the coroutine at the await and would run
        `conn.close()` while the worker thread is still inside DELETE/CHECKPOINT
        on that same connection -- which does not raise, it wedges the worker,
        and the executor's threads are joined at interpreter exit, so `serve`
        hangs on Ctrl-C and needs SIGKILL. The trigger is precisely the case the
        worker thread exists for: a multi-minute prune interrupted by a deploy.
        """
        import asyncio
        import threading

        from juice import retention

        entered = threading.Event()
        release = threading.Event()

        class _WatchesTheClose:
            def __init__(self, real) -> None:
                self._real = real
                self.closed_at_prune_depth: int | None = None
                self.closed = False

            def execute(self, sql, *args):
                return self._real.execute(sql, *args)

            def close(self) -> None:
                # Recorded, not prevented: the assertion wants to know whether
                # the close landed while the worker still held the connection.
                self.closed_at_prune_depth = 0 if release.is_set() else 1
                self.closed = True
                self._real.close()

        conns: list[_WatchesTheClose] = []
        real_new = store.new_connection

        def spy_new():
            wrapped = _WatchesTheClose(real_new())
            conns.append(wrapped)
            return wrapped

        monkeypatch.setattr(store, "new_connection", spy_new)

        def blocks_until_released(store_, retention_days, *, conn=None):
            entered.set()
            release.wait(10)
            return 0

        monkeypatch.setattr(retention, "prune_once", blocks_until_released)

        task = asyncio.create_task(retention_loop_fast(store))
        assert await asyncio.to_thread(entered.wait, 5), "the prune never started"
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

        assert conns, "the loop must have opened a worker connection"
        assert not conns[0].closed, (
            "the connection was closed while the worker thread was still using it"
        )

        # And it must not simply leak: once the prune returns, the connection
        # goes away without anyone touching it from the event loop.
        release.set()
        for _ in range(200):
            if conns[0].closed:
                break
            await asyncio.sleep(0.02)
        assert conns[0].closed, "the connection outlived the loop it belonged to"
        assert conns[0].closed_at_prune_depth == 0, "it was closed under a running prune"

    def test_prune_once_accepts_a_connection(self, store: Store) -> None:
        from juice.retention import prune_once

        _seed(store)
        conn = store.new_connection()
        try:
            assert prune_once(store, 31, conn=conn) > 0
        finally:
            conn.close()
        assert store._conn.execute("SELECT count(*) FROM readings").fetchone()[0] > 0


class TestTheWorkerLeavesNoTransactionOpen:
    """The worker's connection sleeps six hours between passes. A pass that
    ends on a guard's `fetchone()` leaves that result -- and its transaction --
    open for the whole sleep, and DuckDB then cannot clean up any write in the
    process (`Store.settle`; this is the pin that found the leak).
    """

    async def _run_one_pass(self, store: Store, monkeypatch, retention_days: int) -> int:
        """Start the loop, wait until its first pass has run *and* been settled,
        and leave it sleeping. Returns what the pass deleted.

        `threading.Event`, set from the worker thread; `asyncio.Event` is not
        thread-safe. Waiting on the settle rather than on `prune_once` is what
        makes this deterministic -- the settle is the last thing the worker
        does before its sleep. Without the fix nothing ever sets `settled`, so
        the wait is bounded and the assertion that follows is what fails.
        """
        import asyncio
        import threading

        from juice import retention

        deleted: list[int] = []
        settled = threading.Event()
        real_prune, real_settle = retention.prune_once, store.settle

        def prune(*args, **kwargs):
            deleted.append(real_prune(*args, **kwargs))
            return deleted[-1]

        def settle(conn):
            real_settle(conn)
            settled.set()

        monkeypatch.setattr(retention, "prune_once", prune)
        monkeypatch.setattr(store, "settle", settle)
        task = asyncio.create_task(retention.retention_loop(store, retention_days, interval=3600))
        self._task = task
        await asyncio.to_thread(settled.wait, 5)
        assert deleted, "the pass never ran"
        return deleted[0]

    async def _stop(self) -> None:
        import asyncio

        self._task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await self._task

    async def test_a_pass_that_prunes_nothing_pins_nothing(self, store: Store, monkeypatch) -> None:
        from tests.pinned import RELEASED_AT_MOST, hammer, pinned_bytes

        # 45 days of data under a 90-day retention: every guard passes until the
        # cutoff is older than the data, which is the branch that ends on a
        # `fetchone()` and returns None.
        _seed(store)
        try:
            assert await self._run_one_pass(store, monkeypatch, 90) == 0
            hammer(store)
            assert pinned_bytes(store) <= RELEASED_AT_MOST
        finally:
            await self._stop()

    async def test_a_pass_that_prunes_pins_nothing(self, store: Store, monkeypatch) -> None:
        """Ends on a CHECKPOINT today, which happens to be clean; pinned so a
        reordering of the pass cannot regress it."""
        from tests.pinned import RELEASED_AT_MOST, hammer, pinned_bytes

        _seed(store)
        try:
            assert await self._run_one_pass(store, monkeypatch, 31) > 0
            hammer(store)
            assert pinned_bytes(store) <= RELEASED_AT_MOST
        finally:
            await self._stop()


async def retention_loop_fast(store: Store):
    from juice.retention import retention_loop

    await retention_loop(store, 31, interval=0.05)
