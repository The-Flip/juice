"""The on-disk buffer: every reading airtap takes, until juice has it.

A reading is written here first and shipped later, so a juice deploy or a
network outage loses nothing — the uplink marks a row `sent` only once juice has
acknowledged it (see `airtap.uplink`), the same durability rule tap uses. Volume
is tiny (3 monitors × 1/min ≈ 4.3k rows/day), so one SQLite file with a `sent`
flag is enough; tap's day-partitioned cursor machinery would be overkill.

The row stores the **full** reading — the calibrated fields juice receives plus
the extras it does not yet (light, pm1) and the raw sysfs values — so adding a
field to juice later is a query change here, not lost history. The uplink reads
only the juice subset.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from airtap.readings import JUICE_FIELDS, Reading

_SCHEMA = """
CREATE TABLE IF NOT EXISTS readings (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    ts          TEXT    NOT NULL,   -- juice reading timestamp, UTC ISO-8601
    mac         TEXT    NOT NULL,
    -- the juice subset (temperature/humidity are calibrated at collection time)
    temperature REAL, humidity REAL, co2 REAL, pm25 REAL, pm10 REAL,
    tvoc        REAL, noise REAL, battery REAL,
    -- captured but not (yet) sent to juice
    light       REAL, pm1 REAL,
    -- the raw record, for diagnosis
    temp_raw    REAL, humidity_raw REAL, co2_raw REAL, voc_raw REAL,
    db_ts       TEXT,
    sent        INTEGER NOT NULL DEFAULT 0,
    created_at  TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS readings_unsent ON readings(sent, id);
CREATE UNIQUE INDEX IF NOT EXISTS readings_tsmac ON readings(ts, mac);
"""

# The order a buffered juice row comes back in: ts, mac, then JUICE_FIELDS.
_JUICE_SELECT = "ts, mac, " + ", ".join(JUICE_FIELDS)


@dataclass
class Pending:
    """One unsent reading, as the uplink ships it."""

    id: int
    row: dict[str, object]  # {ts, mac, temperature, ...} — JUICE_FIELDS


class Buffer:
    """A SQLite ring of readings with a sent flag. Synchronous; callers are the
    collector's own task and its uplink task, both on one event loop."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(self.path, isolation_level=None)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.executescript(_SCHEMA)

    def close(self) -> None:
        self._conn.close()

    def append(self, reading: Reading, juice: Mapping[str, object]) -> bool:
        """Store one full reading. Returns False if (ts, mac) was already held.

        Idempotent on (ts, mac): a retried collection, or a backfill row that
        overlaps a minute row, is dropped rather than duplicated — juice dedupes
        too, but not sending a duplicate is cheaper than having it ignored.
        """
        cur = self._conn.execute(
            """
            INSERT OR IGNORE INTO readings
                (ts, mac, temperature, humidity, co2, pm25, pm10, tvoc, noise, battery,
                 light, pm1, temp_raw, humidity_raw, co2_raw, voc_raw, db_ts, created_at)
            VALUES (?,?,?,?,?,?,?,?,?,?, ?,?,?,?,?,?,?,?)
            """,
            (
                juice["ts"],
                reading.mac,
                juice["temperature"],
                juice["humidity"],
                juice["co2"],
                juice["pm25"],
                juice["pm10"],
                juice["tvoc"],
                juice["noise"],
                juice["battery"],
                reading.light,
                reading.pm1,
                reading.temp_raw,
                reading.humidity_raw,
                reading.co2_raw,
                reading.voc_raw,
                reading.db_ts.isoformat() if reading.db_ts else None,
                datetime.now(UTC).isoformat(),
            ),
        )
        return cur.rowcount > 0

    def unsent(self, limit: int = 500) -> list[Pending]:
        """The oldest unsent readings, as juice rows, up to `limit`."""
        rows = self._conn.execute(
            f"SELECT id, {_JUICE_SELECT} FROM readings WHERE sent = 0 ORDER BY id LIMIT ?",
            (limit,),
        ).fetchall()
        out = []
        for r in rows:
            rid, ts, mac = r[0], r[1], r[2]
            metrics = dict(zip(JUICE_FIELDS, r[3:], strict=True))
            out.append(Pending(id=rid, row={"ts": ts, "mac": mac, **metrics}))
        return out

    def mark_sent(self, ids: list[int]) -> None:
        if not ids:
            return
        self._conn.executemany("UPDATE readings SET sent = 1 WHERE id = ?", [(i,) for i in ids])

    def pending_count(self) -> int:
        return self._conn.execute("SELECT count(*) FROM readings WHERE sent = 0").fetchone()[0]

    def prune(self, retention_days: int, now: datetime | None = None) -> int:
        """Drop readings older than `retention_days`, sent or not; returns the count.

        A row unsent for that long means juice has been unreachable for weeks —
        far past anything it would still accept — so the bound is wall-clock, not
        delivery.
        """
        now = now or datetime.now(UTC)
        cutoff = now.timestamp() - retention_days * 86_400
        cutoff_iso = datetime.fromtimestamp(cutoff, UTC).isoformat()
        cur = self._conn.execute("DELETE FROM readings WHERE ts < ?", (cutoff_iso,))
        return cur.rowcount
