"""Parsing, calibration and the juice projection — the pure core of airtap."""

from __future__ import annotations

from datetime import UTC, datetime

from airtap.readings import (
    JUICE_FIELDS,
    Offset,
    Reading,
    db_juice_row,
    learn_offset,
    parse_db_line,
    parse_gather,
    parse_kv,
    to_juice_row,
)

TS = datetime(2026, 12, 22, 15, 30, tzinfo=UTC)
MAC = "582D34717E82"

# A full, healthy gather block as the device prints it.
GATHER = "\n".join(
    [
        "SHT=temperature=244,humidity=359",
        "PM=pm1=34,pm25=42,pm10=44,temperature=616,humidity=96,sn=45B01C9A",
        "LIGHT=light=8",
        "NOISE=70",
        "BATT=100",
        "CO2=co2_ppm=505,temperature=226,humidity=414",
        "VOC=tvoc=30501",
        "DB=22.6|41.4|500.0|37.0|40.0|75.0|70.0|1797957900",
        "DBRC=0",
    ]
)


def test_parse_kv_floats_and_drops_nonnumeric():
    out = parse_kv("pm1=34,pm25=42,pm10=44,temperature=616,sn=45B01C9A")
    assert out == {"pm1": 34.0, "pm25": 42.0, "pm10": 44.0, "temperature": 616.0}


def test_parse_kv_empty():
    assert parse_kv("") == {}


def test_parse_gather_full():
    r = parse_gather(TS, MAC, GATHER)
    assert r.mac == MAC and r.ts == TS
    # SHT is reported ×10.
    assert r.temp_raw == 24.4
    assert r.humidity_raw == 35.9
    assert (r.pm1, r.pm25, r.pm10) == (34.0, 42.0, 44.0)
    assert r.light == 8.0
    assert r.noise == 70.0
    assert r.battery == 100.0  # sysfs power-supply capacity, not the DB
    assert r.co2_raw == 505.0
    assert r.voc_raw == 30501.0
    # Per-metric DB row (calibrated); battery is not among its columns.
    assert r.db_temperature == 22.6
    assert r.db_humidity == 41.4
    assert r.db_co2 == 500.0
    assert r.db_tvoc == 75.0
    assert r.db_ts == datetime(2026, 12, 22, 16, 45, tzinfo=UTC)
    assert r.db_read_failed is False  # DBRC=0


def test_sentinels_become_none():
    block = "\n".join(
        [
            "SHT=temperature=99999,humidity=-128",
            "CO2=co2_ppm=99999,temperature=99999,humidity=-128",
            "NOISE=70",
        ]
    )
    r = parse_gather(TS, MAC, block)
    assert r.temp_raw is None
    assert r.humidity_raw is None
    assert r.co2_raw is None
    assert r.noise == 70.0


def test_missing_lines_leave_fields_none_not_crash():
    r = parse_gather(TS, MAC, "NOISE=66")
    assert r.noise == 66.0
    assert r.temp_raw is None and r.pm25 is None and r.db_ts is None


def test_db_absent_leaves_db_fields_none():
    r = parse_gather(TS, MAC, "DB=")
    assert r.db_ts is None and r.db_co2 is None


def test_db_wrong_arity_ignored():
    # Fewer columns than expected → left as None rather than mis-assigned.
    r = parse_gather(TS, MAC, "DB=22.6|41.4|500.0")
    assert r.db_ts is None and r.db_temperature is None


def test_learn_offset_from_db():
    r = parse_gather(TS, MAC, GATHER)
    off = learn_offset(r)
    assert off is not None
    assert off.temperature == 22.6 - 24.4  # ≈ -1.8
    assert off.humidity == 41.4 - 35.9


def test_learn_offset_none_without_db():
    r = Reading(ts=TS, mac=MAC, temp_raw=24.4)
    assert learn_offset(r) is None


def test_to_juice_row_applies_offset_and_sources():
    r = parse_gather(TS, MAC, GATHER)
    off = learn_offset(r)
    assert off is not None
    row = to_juice_row(r, off)
    # temp is sysfs + offset = calibrated (≈ the db value at this moment).
    assert abs(row["temperature"] - 22.6) < 1e-9
    assert abs(row["humidity"] - 41.4) < 1e-9
    # PM, noise and battery are sysfs; co2/tvoc are the database's.
    assert row["pm25"] == 42.0 and row["pm10"] == 44.0 and row["noise"] == 70.0
    assert row["battery"] == 100.0  # from the BATT= sysfs line, not the DB row
    assert row["co2"] == 500.0 and row["tvoc"] == 75.0
    assert row["mac"] == MAC and row["ts"].startswith("2026-12-22T15:30")


def test_juice_row_has_exactly_the_juice_fields():
    r = parse_gather(TS, MAC, GATHER)
    row = to_juice_row(r, Offset())
    assert set(row) == {"ts", "mac", *JUICE_FIELDS}
    # light and pm1 are read but never sent to juice.
    assert "light" not in row and "pm1" not in row


def test_empty_offset_passes_sysfs_through_uncalibrated():
    r = Reading(ts=TS, mac=MAC, temp_raw=24.4, humidity_raw=35.9)
    row = to_juice_row(r, Offset())
    assert row["temperature"] == 24.4  # no offset learned yet → uncalibrated
    assert row["humidity"] == 35.9


def test_offset_leaves_none_as_none():
    assert Offset(temperature=-1.8).apply("temperature", None) is None


def test_parse_db_line_and_projection():
    line = "22.6|41.4|500.0|37.0|40.0|75.0|70.0|1797957900"
    r = parse_db_line(MAC, line)
    assert r is not None
    assert r.ts == datetime(2026, 12, 22, 16, 45, tzinfo=UTC)
    row = db_juice_row(r)
    # calibrated db values map straight across, no offset
    assert row["temperature"] == 22.6 and row["humidity"] == 41.4
    assert row["co2"] == 500.0 and row["noise"] == 70.0
    # battery has no retained per-metric table, so a historical row cannot carry it
    assert row["battery"] is None
    assert set(row) == {"ts", "mac", *JUICE_FIELDS}


def test_parse_db_line_rejects_malformed():
    assert parse_db_line(MAC, "") is None
    assert parse_db_line(MAC, "22.6|41.4") is None  # wrong arity → no ts


def test_db_line_with_old_battery_arity_rejected():
    # The pre-change 9-value row (…|noise|battery|ts) is now the wrong arity and
    # is ignored rather than mis-assigned, since battery left the DB columns.
    assert parse_db_line(MAC, "22.6|41.4|500.0|37.0|40.0|75.0|70.0|100.0|1797957900") is None


def test_battery_comes_from_sysfs_and_absent_is_none():
    # No BATT= line → battery is None, even though the DB row is present.
    block = "\n".join(
        ["SHT=temperature=244,humidity=359", "DB=22.6|41.4|500.0|37.0|40.0|75.0|70.0|1797957900"]
    )
    r = parse_gather(TS, MAC, block)
    assert r.battery is None
    assert to_juice_row(r, Offset())["battery"] is None


def test_battery_sentinel_is_none():
    r = parse_gather(TS, MAC, "BATT=99999")
    assert r.battery is None


def test_db_read_failure_is_flagged():
    # A non-zero DB query status (missing table, failed copy) must surface, not
    # pass as a silent NULL minute. An absent or zero DBRC means no failure.
    assert parse_gather(TS, MAC, "DBRC=1").db_read_failed is True
    assert parse_gather(TS, MAC, "DBRC=0").db_read_failed is False
    assert parse_gather(TS, MAC, "NOISE=70").db_read_failed is False  # no DBRC line


def test_db_line_with_a_null_field_keeps_arity_and_sets_that_field_none():
    # A LEFT-joined sensor with no row at this timestamp comes back as an empty
    # field between the pipes; the others must still parse and the row stand.
    r = parse_db_line(MAC, "22.6|41.4|500.0||40.0|75.0|70.0|1797957900")
    assert r is not None
    assert r.db_co2 == 500.0 and r.db_tvoc == 75.0
    assert r.db_pm25 is None  # the empty (NULL) column
    assert r.db_temperature == 22.6


# The device's per-metric tables occasionally clamp a bad 15-min mark to an
# error record — temperature 50.0 C and humidity 100.0 %RH, both pegged to
# their maxima at the same mark — while the raw SHT reads normally. Such a mark
# must be treated as absent: not stored, and above all not learnable as an
# offset (db − sysfs ≈ +27), which would otherwise smear ~50 C across every
# 1-min reading until the next mark (a 15–25 min plateau).
CLAMPED_DB = "50.0|100.0|500.0|37.0|40.0|75.0|70.0|1797957900"


def test_clamped_calibrated_mark_becomes_none_but_keeps_the_rest():
    block = "\n".join(["SHT=temperature=234,humidity=350", f"DB={CLAMPED_DB}", "DBRC=0"])
    r = parse_gather(TS, MAC, block)
    assert r.db_temperature is None  # 50.0 C clamp rejected
    assert r.db_humidity is None  # 100.0 %RH clamp rejected
    assert r.db_ts is not None  # the mark still carries its timestamp
    assert r.db_co2 == 500.0  # untouched metrics in the same record survive
    assert r.db_tvoc == 75.0
    # The raw sysfs read, which was fine, is left alone.
    assert r.temp_raw == 23.4 and r.humidity_raw == 35.0


def test_clamped_mark_is_not_learned_as_an_offset():
    r = parse_gather(TS, MAC, "\n".join(["SHT=temperature=234,humidity=350", f"DB={CLAMPED_DB}"]))
    off = learn_offset(r)
    assert off is not None  # db_ts present, so an Offset is returned
    assert off.temperature is None  # but nothing learnable from the clamp
    assert off.humidity is None


def test_db_juice_row_drops_a_clamped_mark():
    r = parse_db_line(MAC, CLAMPED_DB)
    assert r is not None
    row = db_juice_row(r)
    assert row["temperature"] is None and row["humidity"] is None
    assert row["co2"] == 500.0  # good metrics in the same record are kept


def test_plausible_calibrated_values_pass_through():
    # A normal indoor mark is untouched; the bound is well above museum air.
    r = parse_db_line(MAC, "23.0|41.4|500.0|37.0|40.0|75.0|70.0|1797957900")
    assert r is not None
    assert r.db_temperature == 23.0 and r.db_humidity == 41.4
