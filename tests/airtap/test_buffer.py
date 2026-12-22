"""The on-disk buffer: durability, the sent flag, dedup and pruning."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from airtap.buffer import Buffer
from airtap.readings import JUICE_FIELDS, Offset, Reading, to_juice_row

TS = datetime(2026, 12, 22, 15, 30, tzinfo=UTC)
MAC = "582D34717E82"


def _reading(ts=TS, mac=MAC, **kw):
    return Reading(ts=ts, mac=mac, **kw)


def _append(buf, reading, offset=None):
    return buf.append(reading, to_juice_row(reading, offset or Offset()))


def test_append_then_read_unsent(tmp_path):
    buf = Buffer(tmp_path / "b.db")
    r = _reading(temp_raw=24.4, humidity_raw=35.9, pm25=42.0, noise=70.0)
    assert _append(buf, r) is True
    pending = buf.unsent()
    assert len(pending) == 1
    row = pending[0].row
    assert row["mac"] == MAC and row["pm25"] == 42.0 and row["noise"] == 70.0
    assert set(row) == {"ts", "mac", *JUICE_FIELDS}


def test_mark_sent_removes_from_unsent(tmp_path):
    buf = Buffer(tmp_path / "b.db")
    _append(buf, _reading(pm25=42.0))
    p = buf.unsent()
    buf.mark_sent([p[0].id])
    assert buf.unsent() == []
    assert buf.pending_count() == 0


def test_dedup_on_ts_mac(tmp_path):
    buf = Buffer(tmp_path / "b.db")
    assert _append(buf, _reading(pm25=42.0)) is True
    assert _append(buf, _reading(pm25=99.0)) is False  # same (ts, mac)
    assert buf.pending_count() == 1


def test_survives_reopen(tmp_path):
    path = tmp_path / "b.db"
    buf = Buffer(path)
    _append(buf, _reading(pm25=42.0))
    buf.close()
    buf2 = Buffer(path)
    assert buf2.pending_count() == 1


def test_full_row_keeps_light_and_raw(tmp_path):
    buf = Buffer(tmp_path / "b.db")
    r = _reading(temp_raw=24.4, light=8.0, pm1=34.0, co2_raw=505.0)
    _append(buf, r)
    # light/pm1 are stored but not in the shipped subset.
    got = buf._conn.execute("SELECT light, pm1, co2_raw, temp_raw FROM readings").fetchone()
    assert got == (8.0, 34.0, 505.0, 24.4)
    assert "light" not in buf.unsent()[0].row


def test_prune_drops_old_sent_and_unsent(tmp_path):
    buf = Buffer(tmp_path / "b.db")
    old = _reading(ts=TS - timedelta(days=100), pm25=1.0)
    recent = _reading(ts=TS, pm25=2.0)
    _append(buf, old)
    _append(buf, recent)
    dropped = buf.prune(retention_days=90, now=TS)
    assert dropped == 1
    assert buf.pending_count() == 1
    assert buf.unsent()[0].row["pm25"] == 2.0


def test_unsent_ordered_and_limited(tmp_path):
    buf = Buffer(tmp_path / "b.db")
    for i in range(5):
        _append(buf, _reading(ts=TS + timedelta(minutes=i), pm25=float(i)))
    pending = buf.unsent(limit=3)
    assert [p.row["pm25"] for p in pending] == [0.0, 1.0, 2.0]
