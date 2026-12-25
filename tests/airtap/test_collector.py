"""The collector: concurrency/isolation, calibration state, and gap backfill."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta

from airtap.buffer import Buffer
from airtap.collector import Collector
from airtap.config import Config
from airtap.readings import Offset

TS = datetime(2026, 12, 22, 15, 30, tzinfo=UTC)

# A full gather with a fresh DB row (db temp 22.6 vs sysfs 24.4 → offset ≈ -1.8).
GATHER = "\n".join(
    [
        "SHT=temperature=244,humidity=359",
        "PM=pm1=34,pm25=42,pm10=44",
        "LIGHT=light=8",
        "NOISE=70",
        "BATT=100",
        "CO2=co2_ppm=99999",
        "VOC=tvoc=30501",
        "DB=22.6|41.4|500.0|37.0|40.0|75.0|70.0|1797957900",
        "DBRC=0",
    ]
)


class FakeDevice:
    def __init__(self, mac, name, gather=GATHER, backfill="", hang=False, fail=False):
        self.mac = mac
        self.name = name
        self._gather = gather
        self._backfill = backfill
        self._hang = hang
        self._fail = fail

    async def gather(self):
        if self._hang:
            await asyncio.sleep(60)
        if self._fail:
            raise RuntimeError("boom")
        return self._gather

    async def backfill(self, since_unix):
        return self._backfill


def _collector(tmp_path, devices):
    buf = Buffer(tmp_path / "b.db")
    return Collector(Config(), buf, devices), buf


async def test_collect_once_buffers_each_device(tmp_path):
    coll, buf = _collector(tmp_path, [FakeDevice("AA", "a"), FakeDevice("BB", "b")])
    ok = await coll.collect_once(TS)
    assert ok == 2
    assert buf.pending_count() == 2


async def test_a_dead_device_does_not_block_the_others(tmp_path):
    coll, buf = _collector(tmp_path, [FakeDevice("AA", "a", hang=True), FakeDevice("BB", "b")])
    coll._read_budget = 0.2  # don't wait the real budget for the hung one
    ok = await coll.collect_once(TS)
    assert ok == 1  # only the healthy device
    rows = buf.unsent()
    assert len(rows) == 1 and rows[0].row["mac"] == "BB"


async def test_a_failing_device_is_skipped(tmp_path):
    coll, buf = _collector(tmp_path, [FakeDevice("AA", "a", fail=True), FakeDevice("BB", "b")])
    ok = await coll.collect_once(TS)
    assert ok == 1 and buf.pending_count() == 1


async def test_offset_calibrates_temperature(tmp_path):
    coll, buf = _collector(tmp_path, [FakeDevice("AA", "a")])
    await coll.collect_once(TS)
    row = buf.unsent()[0].row
    # 24.4 sysfs + (22.6 - 24.4) offset = 22.6 calibrated
    assert abs(row["temperature"] - 22.6) < 1e-9
    assert abs(row["humidity"] - 41.4) < 1e-9


async def test_offset_relearns_when_db_advances(tmp_path):
    dev = FakeDevice("AA", "a")
    coll, buf = _collector(tmp_path, [dev])
    await coll.collect_once(TS)
    # New DB row: calibrated temp now 20.0 while sysfs still 24.4 → offset -4.4.
    dev._gather = GATHER.replace(
        "DB=22.6|41.4|500.0|37.0|40.0|75.0|70.0|1797957900",
        "DB=20.0|50.0|480.0|37.0|40.0|60.0|70.0|1797958800",
    )
    await coll.collect_once(TS.replace(minute=31))
    rows = {r.row["ts"]: r.row for r in buf.unsent()}
    latest = rows[max(rows)]
    assert abs(latest["temperature"] - 20.0) < 1e-9


async def test_clamped_db_mark_keeps_prior_offset_and_ships_sane_temp(tmp_path):
    # The device clamps a bad 15-min mark to 50.0 C / 100.0 %RH. It must not be
    # learned as an offset: the prior good offset (-1.8) stays, so the minute
    # ships ~22.6 C from the healthy sysfs read — not the ~50 C plateau the raw
    # clamp would have smeared across every minute until the next mark.
    dev = FakeDevice("AA", "a")
    coll, buf = _collector(tmp_path, [dev])
    await coll.collect_once(TS)  # learns offset ≈ -1.8 for temp and humidity
    dev._gather = GATHER.replace(
        "DB=22.6|41.4|500.0|37.0|40.0|75.0|70.0|1797957900",
        "DB=50.0|100.0|480.0|37.0|40.0|60.0|70.0|1797958800",  # clamped, db_ts advanced
    )
    await coll.collect_once(TS.replace(minute=31))
    latest = max(buf.unsent(), key=lambda r: r.row["ts"]).row
    assert abs(coll._offsets["AA"].temperature - (22.6 - 24.4)) < 1e-9  # offset not poisoned
    assert abs(latest["temperature"] - 22.6) < 1e-9  # sysfs 24.4 + (-1.8), not ~50
    assert abs(latest["humidity"] - 41.4) < 1e-9
    assert latest["co2"] == 480.0  # the good metric in the clamped record still flows


async def test_offset_preserved_when_sht_missing_on_fresh_db_row(tmp_path):
    # A new DB row arrives, but this cycle's SHT read failed (empty sysfs temp).
    # The learned offset must not be discarded, and the field stays eligible to
    # relearn when the measurement returns — the db timestamp is not yet "done".
    dev = FakeDevice("AA", "a")
    coll, buf = _collector(tmp_path, [dev])
    await coll.collect_once(TS)  # learns offset ≈ -1.8 for temp and humidity

    # Fresh DB row (new timestamp) but SHT line empty → no new correction.
    dev._gather = "\n".join(
        [
            "SHT=",
            "PM=pm1=34,pm25=42,pm10=44",
            "LIGHT=light=8",
            "NOISE=70",
            "CO2=co2_ppm=99999",
            "VOC=tvoc=30501",
            "DB=20.0|50.0|480.0|37.0|40.0|60.0|70.0|1797958800",
        ]
    )
    await coll.collect_once(TS.replace(minute=31))
    # SHT missing this minute → no calibrated temp to emit, but the kept offset
    # is unchanged, not wiped to raw.
    assert coll._offsets["AA"].temperature is not None
    assert abs(coll._offsets["AA"].temperature - (22.6 - 24.4)) < 1e-9

    # SHT returns with the new DB row still current → the old offset still applies.
    dev._gather = GATHER.replace(
        "DB=22.6|41.4|500.0|37.0|40.0|75.0|70.0|1797957900",
        "DB=20.0|50.0|480.0|37.0|40.0|60.0|70.0|1797958800",
    )
    await coll.collect_once(TS.replace(minute=32))
    latest = max(buf.unsent(), key=lambda r: r.row["ts"]).row
    # Relearned from the new row: 24.4 sysfs + (20.0 - 24.4) = 20.0.
    assert abs(latest["temperature"] - 20.0) < 1e-9


async def test_one_field_missing_does_not_relearn_the_other(tmp_path):
    # A fresh DB row yields a temperature correction but no humidity one (the SHT
    # humidity read failed). The temperature offset must be frozen at what that
    # row gave — a later minute whose sysfs temperature has moved must track the
    # change, not be pinned back to the DB temperature by relearning the row.
    base = "\n".join(
        [
            "SHT=temperature=244",  # humidity absent this cycle
            "PM=pm1=34,pm25=42,pm10=44",
            "LIGHT=light=8",
            "NOISE=70",
            "CO2=co2_ppm=99999",
            "VOC=tvoc=30501",
            "DB=22.6|41.4|500.0|37.0|40.0|75.0|70.0|1797957900",
        ]
    )
    dev = FakeDevice("AA", "a", gather=base)
    coll, buf = _collector(tmp_path, [dev])
    await coll.collect_once(TS)  # temp offset = 22.6 - 24.4 = -1.8; humidity unlearned

    # Same DB row (timestamp unchanged), but sysfs temperature has risen to 25.0.
    dev._gather = base.replace("SHT=temperature=244", "SHT=temperature=250")
    await coll.collect_once(TS.replace(minute=31))

    latest = max(buf.unsent(), key=lambda r: r.row["ts"]).row
    # Frozen offset applied: 25.0 + (-1.8) = 23.2 — not pinned back to 22.6.
    assert abs(latest["temperature"] - 23.2) < 1e-9


async def test_stale_db_reference_primes_an_unlearned_offset(tmp_path):
    # On a restart mid-window the per-metric read returns the latest *retained*
    # row, which can be up to ~15 min old. With no offset learned yet, priming
    # from that stale mark still beats shipping raw sysfs for the rest of the
    # window: any calibration is closer than none, and the next fresh mark
    # refreshes it within 15 min. (Steady-state learning stays gated — the next
    # test.) Without this, a deploy/restart left a multi-minute notch where temp
    # read ~1.8 C high and humidity ~2.3 %RH low until the next quarter-hour.
    stale_ts = int((TS - timedelta(minutes=20)).timestamp())
    stale = "\n".join(
        [
            "SHT=temperature=244,humidity=359",
            "PM=pm1=34,pm25=42,pm10=44",
            "NOISE=70",
            "BATT=100",
            f"DB=22.6|41.4|500.0|37.0|40.0|75.0|70.0|{stale_ts}",
        ]
    )
    dev = FakeDevice("AA", "a", gather=stale)
    coll, buf = _collector(tmp_path, [dev])
    await coll.collect_once(TS)
    # Primed from the stale row rather than left raw.
    assert abs(coll._offsets["AA"].temperature - (22.6 - 24.4)) < 1e-9
    assert abs(coll._offsets["AA"].humidity - (41.4 - 35.9)) < 1e-9
    row = max(buf.unsent(), key=lambda r: r.row["ts"]).row
    assert abs(row["temperature"] - 22.6) < 1e-9  # calibrated, not 24.4 raw
    assert abs(row["humidity"] - 41.4) < 1e-9  # calibrated, not 35.9 raw
    assert row["co2"] == 500.0 and row["tvoc"] == 75.0  # carried forward too


async def test_a_stale_mark_does_not_overwrite_a_learned_offset(tmp_path):
    # Once a field has an offset, a newer-but-stale reference (a read lagging the
    # mark by more than the freshness window) must not relearn it: learning
    # db − sysfs from a row that predates the sysfs reading would bake drift into
    # a good offset. The gate only lifts for an unlearned field (previous test).
    fresh_ts = int((TS - timedelta(minutes=1)).timestamp())
    fresh = "\n".join(
        [
            "SHT=temperature=244,humidity=359",
            "PM=pm1=34,pm25=42,pm10=44",
            "NOISE=70",
            "BATT=100",
            f"DB=22.6|41.4|500.0|37.0|40.0|75.0|70.0|{fresh_ts}",
        ]
    )
    dev = FakeDevice("AA", "a", gather=fresh)
    coll, buf = _collector(tmp_path, [dev])
    await coll.collect_once(TS)  # learns offset -1.8 from the fresh mark
    assert abs(coll._offsets["AA"].temperature - (22.6 - 24.4)) < 1e-9

    # A new mark, but the read lags it by 6 min (> the 5-min window), carrying a
    # different calibrated value. The learned offset must stand.
    later = TS.replace(minute=50)
    stale_ts = int((later - timedelta(minutes=6)).timestamp())
    dev._gather = fresh.replace(
        f"DB=22.6|41.4|500.0|37.0|40.0|75.0|70.0|{fresh_ts}",
        f"DB=20.0|50.0|480.0|37.0|40.0|60.0|70.0|{stale_ts}",
    )
    await coll.collect_once(later)
    assert abs(coll._offsets["AA"].temperature - (22.6 - 24.4)) < 1e-9  # unchanged
    row = max(buf.unsent(), key=lambda r: r.row["ts"]).row
    assert abs(row["temperature"] - 22.6) < 1e-9  # 24.4 + (-1.8), old offset still applied


async def test_cold_start_does_not_prime_from_a_stale_clamp(tmp_path):
    # Priming from a stale mark must still reject a firmware clamp: the bounds
    # guard (airtap.readings) nulls the 50 C / 100 %RH mark before it is ever a
    # candidate offset, so a cold start that lands on a clamped retained row
    # ships raw sysfs, not a ~+27 C offset. The two fixes compose.
    stale_ts = int((TS - timedelta(minutes=20)).timestamp())
    clamp = "\n".join(
        [
            "SHT=temperature=244,humidity=359",
            "PM=pm1=34,pm25=42,pm10=44",
            "NOISE=70",
            "BATT=100",
            f"DB=50.0|100.0|500.0|37.0|40.0|75.0|70.0|{stale_ts}",
        ]
    )
    dev = FakeDevice("AA", "a", gather=clamp)
    coll, buf = _collector(tmp_path, [dev])
    await coll.collect_once(TS)
    # Clamp nulled before learning → nothing to prime → raw sysfs shipped.
    assert coll._offsets.get("AA", Offset()).temperature is None
    row = max(buf.unsent(), key=lambda r: r.row["ts"]).row
    assert row["temperature"] == 24.4  # raw sysfs
    assert row["co2"] == 500.0  # good metric still flows


async def test_co2_tvoc_present_on_every_minute_between_db_marks(tmp_path):
    # Regression: on a cloud-connected board the per-metric tables are retained,
    # so the gather's DB row is present every minute (not only at the 15-min
    # mark). Two consecutive between-mark minutes carrying the same (unchanged)
    # DB row must both ship co2/tvoc — the earlier host_cache source emptied
    # between marks and shipped null, the bug this fixes.
    dev = FakeDevice("AA", "a")  # same GATHER (same DB timestamp) each minute
    coll, buf = _collector(tmp_path, [dev])
    await coll.collect_once(TS.replace(minute=31))
    await coll.collect_once(TS.replace(minute=32))
    rows = [r.row for r in buf.unsent()]
    assert len(rows) == 2
    for row in rows:
        assert row["co2"] == 500.0
        assert row["tvoc"] == 75.0
        assert row["battery"] == 100.0  # live sysfs, present every minute


async def test_db_read_failure_still_buffers_the_minute_with_null_co2(tmp_path):
    # A failed per-metric query (DBRC != 0) must not drop the sysfs reading: the
    # minute is still buffered (with NULL co2/tvoc) and the device counted read.
    gather = "\n".join(
        [
            "SHT=temperature=244,humidity=359",
            "PM=pm1=34,pm25=42,pm10=44",
            "NOISE=70",
            "BATT=100",
            "DB=",
            "DBRC=1",
        ]
    )
    coll, buf = _collector(tmp_path, [FakeDevice("AA", "a", gather=gather)])
    ok = await coll.collect_once(TS)
    assert ok == 1
    row = buf.unsent()[0].row
    assert row["co2"] is None and row["tvoc"] is None
    assert row["pm25"] == 42.0 and row["battery"] == 100.0  # sysfs unaffected


async def test_backfill_buffers_db_rows(tmp_path):
    back = "\n".join(
        [
            "22.0|40.0|490.0|30.0|33.0|70.0|68.0|1797956100",
            "22.3|40.5|495.0|31.0|34.0|72.0|69.0|1797957000",
        ]
    )
    dev = FakeDevice("AA", "a", backfill=back)
    coll, buf = _collector(tmp_path, [dev])
    n = await coll.backfill(hours=24)
    assert n == 2
    rows = buf.unsent()
    assert len(rows) == 2
    assert rows[0].row["temperature"] == 22.0  # db value, no offset


async def test_backfill_dedup_against_existing(tmp_path):
    line = "22.0|40.0|490.0|30.0|33.0|70.0|68.0|1797956100"
    dev = FakeDevice("AA", "a", backfill=line)
    coll, buf = _collector(tmp_path, [dev])
    assert await coll.backfill(24) == 1
    assert await coll.backfill(24) == 0  # same row again → deduped
