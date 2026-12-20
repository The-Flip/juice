"""scripts/archive-readings.py: raw readings kept forever, a file per month.

Once production prunes, the archive is the only copy, so what matters is that
overlapping backups add nothing twice, that nothing already archived is lost,
and that a hole is reported rather than discovered a year later.
"""

from __future__ import annotations

import importlib.util
from datetime import datetime, timedelta
from pathlib import Path

import duckdb
import pytest

from juice.store import Store

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "archive-readings.py"
spec = importlib.util.spec_from_file_location("archive_readings", SCRIPT)
archiver = importlib.util.module_from_spec(spec)
spec.loader.exec_module(archiver)

START = datetime(2026, 10, 30)


def _backup(path: Path, first: datetime, last: datetime, *, counted_from=START) -> Path:
    """A backup with a reading every 10 minutes, and juice's counts of them all."""
    with Store(path) as store:
        plug = store.ensure_plug("STRIP", "STRIP00", "Godzilla - M0001")
        sql = (
            "INSERT INTO readings SELECT ts, ?, (epoch(ts) % 97)::FLOAT, 120, 1, NULL, true "
            "FROM range(?::TIMESTAMP, ?::TIMESTAMP, INTERVAL 10 MINUTE) g(ts)"
        )
        store._conn.execute(sql, [plug, min(first, counted_from), last])
        store.refresh_hourly_usage(lookback_hours=24 * 365)
        store._conn.execute("DELETE FROM readings WHERE ts < ?", [first])
    return path


def _rows(source: str, where: str = "true") -> list[tuple]:
    with duckdb.connect() as con:
        return con.execute(f"SELECT * FROM {source} WHERE {where} ORDER BY plug_id, ts").fetchall()


def _archived(archive: Path) -> list[tuple]:
    return _rows(f"'{archive}/readings-*.parquet'")


def _run(archive: Path, *args: object) -> int:
    return archiver.main(["--archive", str(archive), *map(str, args)])


@pytest.fixture
def archive(tmp_path: Path) -> Path:
    return tmp_path / "archive"


@pytest.fixture
def seeded(tmp_path: Path, archive: Path) -> Path:
    first = _backup(tmp_path / "first.duckdb", START, START + timedelta(days=4))
    assert _run(archive, "--from", first) == 0
    return archive


def test_a_backup_becomes_a_file_per_utc_month(tmp_path, seeded) -> None:
    assert [f.name for f in archiver.month_files(seeded)] == [
        "readings-2026-10.parquet",
        "readings-2026-11.parquet",
    ]
    october = _rows(f"'{seeded}/readings-2026-10.parquet'")
    assert (october[0][0], october[-1][0]) == (START, datetime(2026, 10, 31, 23, 50))
    with duckdb.connect(str(tmp_path / "first.duckdb"), read_only=True) as con:
        source = con.execute("SELECT * FROM readings ORDER BY plug_id, ts").fetchall()
    assert _archived(seeded) == source


def test_an_overlapping_backup_adds_only_what_is_new(tmp_path, seeded) -> None:
    second = _backup(
        tmp_path / "second.duckdb", START + timedelta(days=3), START + timedelta(days=6)
    )
    assert _run(seeded, "--from", second) == 0
    times = [r[0] for r in _archived(seeded)]
    assert times == [START + timedelta(minutes=10 * i) for i in range(6 * 144)]


def test_the_same_backup_twice_changes_nothing(tmp_path, seeded) -> None:
    before = {f: (f.stat().st_mtime_ns, f.read_bytes()) for f in archiver.month_files(seeded)}
    assert _run(seeded, "--from", tmp_path / "first.duckdb") == 0
    assert before == {
        f: (f.stat().st_mtime_ns, f.read_bytes()) for f in archiver.month_files(seeded)
    }


def test_a_hole_is_reported_with_the_days_that_would_fill_it(tmp_path, seeded, capsys) -> None:
    late = _backup(tmp_path / "late.duckdb", START + timedelta(days=5), START + timedelta(days=6))
    assert _run(seeded, "--from", late) == 1
    err = capsys.readouterr().err
    assert "lacks 144 readings" in err
    assert "from 2026-11-03 00:00:00 to 2026-11-03 23:00:00" in err
    # The readings it did bring are kept all the same.
    assert _archived(seeded)[-1][0] == START + timedelta(days=6, minutes=-10)


def test_readings_delivered_late_for_an_archived_day_are_added(tmp_path, seeded) -> None:
    first_day = _rows(f"'{seeded}/readings-2026-10.parquet'")
    hole = seeded / "readings-2026-10.parquet"
    with duckdb.connect() as con:
        con.execute(
            f"COPY (SELECT * FROM '{hole}' WHERE hour(ts) <> 5) TO '{hole}.x' (FORMAT parquet)"
        )
    Path(f"{hole}.x").replace(hole)
    assert _run(seeded, "--from", tmp_path / "first.duckdb") == 0
    assert _rows(f"'{hole}'") == first_day


def test_the_other_tables_come_along(seeded) -> None:
    plugs = seeded / "tables" / "2026-11" / "plugs.parquet"
    with duckdb.connect() as con:
        assert con.execute(f"SELECT alias FROM '{plugs}'").fetchall() == [("Godzilla - M0001",)]
    assert not (plugs.parent / "readings.parquet").exists()


def test_a_file_that_reads_back_wrong_replaces_nothing(tmp_path, seeded, monkeypatch) -> None:
    second = _backup(tmp_path / "second.duckdb", START, START + timedelta(days=6))
    before = _archived(seeded)
    real = archiver.fingerprint

    def misread(con, source):
        rows, total = real(con, source)
        return (rows - 1, total) if ".part" in source else (rows, total)

    monkeypatch.setattr(archiver, "fingerprint", misread)
    assert _run(seeded, "--from", second) == 2
    assert _archived(seeded) == before
    assert not list(seeded.glob("*.part"))


def test_changed_columns_stop_it(tmp_path, seeded, capsys) -> None:
    second = _backup(tmp_path / "second.duckdb", START, START + timedelta(days=6))
    with duckdb.connect(str(second)) as con:
        con.execute("ALTER TABLE readings ADD COLUMN power_factor FLOAT")
    before = _archived(seeded)
    assert _run(seeded, "--from", second) == 2
    assert "columns of readings changed" in capsys.readouterr().err
    assert _archived(seeded) == before


class TestPulling:
    """Without --from it pulls the days it needs; never the real script here."""

    @pytest.fixture
    def pulled(self, tmp_path, monkeypatch) -> list[int]:
        asked: list[int] = []

        def fake(days: int) -> Path:
            asked.append(days)
            return _backup(
                tmp_path / "pulled.duckdb", START + timedelta(days=3), START + timedelta(days=5)
            )

        monkeypatch.setattr(archiver, "pull", fake)
        return asked

    def _at(self, monkeypatch, now: datetime) -> None:
        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return now.replace(tzinfo=tz)

        monkeypatch.setattr(archiver, "datetime", Clock)

    def test_it_asks_for_the_time_since_the_last_run_and_a_day_more(
        self, tmp_path, seeded, pulled, monkeypatch
    ) -> None:
        self._at(monkeypatch, START + timedelta(days=5))
        assert _run(seeded) == 0
        assert pulled == [3]  # 24 h 10 min behind
        assert len(_archived(seeded)) == 5 * 144
        assert not (tmp_path / "pulled.duckdb").exists()

    def test_a_long_catch_up_is_left_to_a_person(self, seeded, pulled, monkeypatch, capsys) -> None:
        self._at(monkeypatch, START + timedelta(days=30))
        assert _run(seeded) == 2
        assert pulled == []
        assert "make archive DAYS=28" in capsys.readouterr().err
        assert _run(seeded, "--days", 28) == 0
        assert pulled == [28]

    def test_an_empty_archive_does_not_pull_everything(self, archive, pulled, capsys) -> None:
        assert _run(archive) == 2
        assert pulled == []
        assert "FROM=" in capsys.readouterr().err

    def test_the_backup_is_kept_when_archiving_it_fails(
        self, tmp_path, seeded, pulled, monkeypatch
    ) -> None:
        def broken(*_):
            raise archiver.ArchiveError("disk full")

        monkeypatch.setattr(archiver, "archive_month", broken)
        assert _run(seeded, "--days", 2) == 2
        assert (tmp_path / "pulled.duckdb").exists()

    def test_the_path_is_the_last_line_the_backup_script_prints(self, tmp_path) -> None:
        script = tmp_path / "backup.sh"
        script.write_text('#!/bin/sh\necho "Pulling $1 ..."\necho "data/backups/x.duckdb"\n')
        script.chmod(0o755)
        assert archiver.pull(2, script) == archiver.ROOT / "data/backups/x.duckdb"
        script.write_text("#!/bin/sh\nexit 22\n")
        with pytest.raises(archiver.ArchiveError):
            archiver.pull(2, script)


def test_readings_sharing_an_outlet_and_time_are_all_kept(tmp_path, seeded) -> None:
    """Nothing makes (outlet, time) unique, and September 2026 has such rows."""
    with duckdb.connect(str(tmp_path / "first.duckdb")) as con:
        con.execute("INSERT INTO readings SELECT * REPLACE (500 AS watts) FROM readings LIMIT 3")
        con.execute("INSERT INTO readings SELECT * FROM readings WHERE watts = 500 LIMIT 1")
    with duckdb.connect(str(tmp_path / "first.duckdb"), read_only=True) as con:
        source = con.execute("SELECT * FROM readings ORDER BY ALL").fetchall()
    for _ in range(2):
        assert _run(seeded, "--from", tmp_path / "first.duckdb") == 0
        with duckdb.connect() as con:
            kept = con.execute(f"SELECT * FROM '{seeded}/readings-*.parquet' ORDER BY ALL")
            assert kept.fetchall() == source


def test_a_filesystem_error_is_not_mistaken_for_a_hole(tmp_path, seeded, monkeypatch, capsys):
    def full(*_):
        raise OSError("No space left on device")

    second = _backup(tmp_path / "second.duckdb", START, START + timedelta(days=6))
    before = _archived(seeded)
    monkeypatch.setattr(archiver.os, "replace", full)
    assert _run(seeded, "--from", second) == 2
    assert "No space left" in capsys.readouterr().err
    assert _archived(seeded) == before
    assert _run(tmp_path / "first.duckdb", "--from", second) == 2  # the archive is a file
