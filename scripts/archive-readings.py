#!/usr/bin/env python3
"""Keep every raw reading forever, in one Parquet file per month.

Production deletes raw readings after JUICE_RAW_RETENTION_DAYS, and they are
the only copy, so this has to run more often than that. `make archive` pulls a
small production backup covering the time since the last run, adds the readings
the archive does not hold yet, and deletes the backup once they are verified.

    data/archive/readings-2026-11.parquet    one UTC month, by outlet and time
    data/archive/tables/2026-11/*.parquet    every other table, as it stood at
                                             the last run in that month

`--from PATH` (`make archive FROM=...`) archives a backup already on disk, and
keeps it. That is also how an archive starts.

Exits 1 when the archive is missing readings that juice's own hourly counts
say existed, 2 when nothing could be archived.
"""

from __future__ import annotations

import argparse
import fcntl
import math
import os
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
PULL = ROOT / "scripts" / "backup-prod.sh"

# A full backup froze production for 38 s on 2026-12-20: it is staged on the
# volume the live database writes to. Two days did not; a catch-up wider than
# this is for someone to start on purpose, with the museum closed.
MAX_UNATTENDED_DAYS = 7


class ArchiveError(Exception):
    """Nothing (more) was archived, and what was there is untouched."""


def connect(archive: Path) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    con.execute("SET threads=8")
    con.execute("SET enable_progress_bar=false")  # it redraws line by line in a log
    con.execute("SET memory_limit='12GB'")
    con.execute(f"SET temp_directory={quote(archive / '.tmp')}")
    return con


def quote(path: Path) -> str:
    return "'" + str(path).replace("'", "''") + "'"


def month_files(archive: Path) -> list[Path]:
    return sorted(archive.glob("readings-????-??.parquet"))


def readings_sql(files: list[Path]) -> str:
    return f"read_parquet([{', '.join(quote(f) for f in files)}])"


def fingerprint(con: duckdb.DuckDBPyConnection, source: str) -> tuple[int, int]:
    """(rows, order-independent sum of row hashes)."""
    row = con.execute(
        f"SELECT count(*), coalesce(sum(hash(r)::HUGEINT), 0) FROM (SELECT * FROM {source}) r"
    ).fetchone()
    assert row is not None
    return row[0], row[1]


def write_parquet(con: duckdb.DuckDBPyConnection, query: str, dest: Path, check=None) -> None:
    """Write beside `dest`, check what landed, then swap it in."""
    part = dest.with_name(dest.name + ".part")
    try:
        con.execute(f"COPY ({query}) TO {quote(part)} (FORMAT parquet, COMPRESSION zstd)")
        with open(part, "rb") as f:
            os.fsync(f.fileno())
        if check is not None:
            check(part)
        os.replace(part, dest)
        # The rename has to survive a power cut too: the backup the rows came
        # from is deleted next.
        fd = os.open(dest.parent, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    finally:
        part.unlink(missing_ok=True)


def archive_month(con: duckdb.DuckDBPyConnection, archive: Path, month: datetime) -> int:
    """Add the backup's readings from `month` that the archive lacks. Returns how many."""
    dest = archive / f"readings-{month:%Y-%m}.parquet"
    source = (
        "(SELECT * FROM backup.readings "
        f"WHERE ts >= TIMESTAMP '{month}' AND ts < TIMESTAMP '{month}' + INTERVAL 1 MONTH)"
    )
    if not dest.exists():
        everything, want = source, fingerprint(con, source)
        added = want[0]
    else:
        old = readings_sql([dest])
        before, after = (
            [(c[0], c[1]) for c in con.execute(f"DESCRIBE SELECT * FROM {t}").fetchall()]
            for t in (old, source)
        )
        if before != after:
            raise ArchiveError(
                f"the columns of readings changed: {dest.name} has {before}, the backup {after}"
            )
        # Whole rows, counting repeats: an overlapping backup adds nothing twice,
        # and two readings that share an outlet and a time are both kept.
        first = con.execute(f"SELECT min(ts) FROM {source}").fetchone()[0]
        con.execute(
            f"CREATE OR REPLACE TEMP TABLE fresh AS SELECT * FROM {source} "
            f"EXCEPT ALL SELECT * FROM {old} WHERE ts >= TIMESTAMP '{first}'"
        )
        added, added_hash = fingerprint(con, "fresh")
        if not added:
            return 0
        old_rows, old_hash = fingerprint(con, old)
        everything = f"(SELECT * FROM {old} UNION ALL SELECT * FROM fresh)"
        want = (old_rows + added, old_hash + added_hash)

    def check(part: Path) -> None:
        got = fingerprint(con, readings_sql([part]))
        if got != want:
            raise ArchiveError(f"{dest.name} did not read back as written: {got}, wanted {want}")

    write_parquet(con, f"SELECT * FROM {everything} ORDER BY plug_id, ts", dest, check)
    return added


def archive_tables(con: duckdb.DuckDBPyConnection, archive: Path, as_of: datetime) -> None:
    """Every other table whole: readings name an outlet by number only."""
    folder = archive / "tables" / f"{as_of:%Y-%m}"
    folder.mkdir(parents=True, exist_ok=True)
    tables = con.execute(
        "SELECT table_name FROM duckdb_tables() "
        "WHERE database_name = 'backup' AND table_name <> 'readings'"
    ).fetchall()
    for (table,) in tables:
        write_parquet(con, f'SELECT * FROM backup."{table}"', folder / f"{table}.parquet")


def missing_hours(con: duckdb.DuckDBPyConnection, archive: Path) -> list[tuple[datetime, int]]:
    """(hour, readings missing) where the archive has fewer than juice counted.

    `hourly_usage` outlives the raw readings and every backup holds all of it,
    so it also catches readings the collector delivered after their days had
    been archived. It has no rows for outlets without a power meter.
    """
    return con.execute(
        f"""
        WITH held AS (
            SELECT plug_id, date_trunc('hour', ts) AS hour_ts, count(*) AS n
            FROM {readings_sql(month_files(archive))} GROUP BY ALL
        )
        SELECT hour_ts, sum(samples - coalesce(n, 0))::BIGINT
        FROM backup.hourly_usage LEFT JOIN held USING (plug_id, hour_ts)
        WHERE coalesce(n, 0) < samples
        GROUP BY hour_ts ORDER BY hour_ts
        """
    ).fetchall()


def days_since(then: datetime, now: datetime) -> int:
    """Whole days of backup that reach back past `then`, with a day to spare."""
    return max(math.ceil((now - then).total_seconds() / 86400), 1) + 1


def days_to_pull(archive: Path, now: datetime) -> int:
    files = month_files(archive)
    if not files:
        raise ArchiveError(
            f"no archive in {archive} yet; start it from a full backup with "
            "`make archive FROM=data/backups/juice-<ts>.duckdb`"
        )
    with connect(archive) as con:
        newest = con.execute(f"SELECT max(ts) FROM {readings_sql(files)}").fetchone()[0]
    days = days_since(newest, now)
    if days > MAX_UNATTENDED_DAYS:
        raise ArchiveError(
            f"the archive ends at {newest:%Y-%m-%d %H:%M} UTC. A {days}-day backup may freeze "
            f"production for a while: with the museum closed, run `make archive DAYS={days}`"
        )
    return days


def pull(days: int, command: Path = PULL) -> Path:
    """Run backup-prod.sh, which prints the path it saved to as its last line."""
    run = subprocess.run([str(command), str(days)], stdout=subprocess.PIPE, text=True)  # noqa: S603
    if run.returncode:
        raise ArchiveError(f"the production backup failed (exit {run.returncode})")
    return ROOT / run.stdout.strip().splitlines()[-1]


def add_backup(backup: Path, archive: Path, now: datetime) -> bool:
    """Archive one backup. True when nothing juice counted is missing."""
    if not backup.is_file():
        raise ArchiveError(f"no such backup: {backup}")
    with connect(archive) as con:
        con.execute(f"ATTACH {quote(backup)} AS backup (READ_ONLY)")
        months = con.execute(
            "SELECT DISTINCT date_trunc('month', ts)::TIMESTAMP AS m FROM backup.readings ORDER BY m"
        ).fetchall()
        if not months:
            raise ArchiveError(f"{backup} holds no readings")
        for (month,) in months:
            added = archive_month(con, archive, month)
            size = (archive / f"readings-{month:%Y-%m}.parquet").stat().st_size / 1e6
            print(f"  {month:%Y-%m}: {added:,} readings added, {size:,.0f} MB")
        newest = con.execute("SELECT max(ts) FROM backup.readings").fetchone()[0]
        archive_tables(con, archive, newest)
        gaps = missing_hours(con, archive)
    if not gaps:
        print(f"Archive is complete to {newest:%Y-%m-%d %H:%M} UTC.")
        return True
    print(
        f"WARNING: the archive lacks {sum(n for _, n in gaps):,} readings juice recorded, in "
        f"{len(gaps)} hours from {gaps[0][0]} to {gaps[-1][0]} UTC.\nIf production still has "
        f"them, `make archive DAYS={days_since(gaps[0][0], now)}` gets them. More than "
        f"{MAX_UNATTENDED_DAYS} days may freeze production: do it with the museum closed.",
        file=sys.stderr,
    )
    return False


def run(archive: Path, backup: Path | None, days: int | None) -> int:
    archive.mkdir(parents=True, exist_ok=True)
    now = datetime.now(UTC).replace(tzinfo=None)
    with open(archive / ".lock", "w") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ArchiveError("another archive run is going") from None
        if backup is not None:
            return 0 if add_backup(backup.resolve(), archive, now) else 1
        pulled = pull(days if days is not None else days_to_pull(archive, now))
        complete = add_backup(pulled, archive, now)
        # Everything in it is in the archive now, verified.
        pulled.unlink()
        return 0 if complete else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--from", dest="backup", type=Path, help="a backup already on disk")
    source.add_argument("--days", type=int, help="days to pull (default: since the last run)")
    parser.add_argument("--archive", type=Path, default=ROOT / "data" / "archive")
    args = parser.parse_args(argv)
    try:
        return run(args.archive.resolve(), args.backup, args.days)
    except (ArchiveError, OSError, duckdb.Error) as e:
        print(f"Not archived: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
