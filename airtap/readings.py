"""The air reading: what airtap reads off a monitor, and the subset juice stores.

This module is pure — parsing and projection, no I/O — so it carries the whole
data model and the calibration rule, and the tests can exercise them directly.

Two sources feed one reading:

- **sysfs** nodes, read live every minute: temperature and humidity (SHTV4, the
  device reports them ×10), PM1/2.5/10 (pm9500), light (OPT3004), noise (a mic
  level file), battery (the power-supply capacity node), and — opportunistically
  — a raw CO₂ ppm and the raw SGP40 VOC signal, kept for the record but not sent
  to juice.
- the device's **SQLite** per-metric tables (`table_co2e_data`,
  `table_tvoc_data`, `table_temp_data`, `table_humi_data`, …), whose newest rows
  hold the firmware-**calibrated** metrics but only advance every ~15 minutes:
  CO₂ and tVOC come from here, and so does the calibration reference (below).
  These tables are retained ~24 h on the board regardless of cloud sync — unlike
  `table_host_cache_data`, which is the device's pending-upload-to-cloud queue
  and empties the moment the device reaches the Qingping cloud, so airtap does
  not read it (an earlier version did, and lost CO₂/tVOC on every
  cloud-connected board between the 15-min marks).

**Calibration.** The SHTV4 temperature and humidity read ~2 °C / %RH above the
calibrated database values. airtap learns a per-device offset — `db − sysfs` at
each fresh database row (`learn_offset`) — and `to_juice_row` adds it, so the
1-minute series juice stores is continuous with, and anchored to, the calibrated
15-minute values rather than stepping ~2 °C where the two would meet.

**What juice gets.** `JUICE_FIELDS` — exactly the columns of juice's
`air_readings` table. light and pm1 are read and buffered but not among them;
wiring light into juice later is just adding it here and a column there.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime

# Values a sensor node emits to mean "no reading": the SCD40 CO₂ between the
# app's measurement cycles, the SHTV4 on a failed convert (99999), and the
# humidity register's error code (-128). Treated as absent, never stored.
SENTINELS = frozenset({99999.0, -128.0})

# The device reports SHTV4 temperature and humidity as an integer ×10.
SHT_SCALE = 10.0

# Plausible bounds for a *calibrated* per-metric mark (db_temperature,
# db_humidity), for the museum's climate-controlled indoor air. The device's
# firmware occasionally writes a clamped error record — temperature pegged to
# 50.0 °C and humidity to 100.0 %RH at the same 15-min mark — when it rejects a
# sample (observed on two of three monitors, ~once a day; see api/air). That is
# the device's own calibrated figure, not a sysfs artifact, so the raw SHT read
# underneath is fine. A mark outside these bounds is treated as absent, like a
# sentinel: it is not stored, and — the load-bearing part — never learned as an
# offset (`db − sysfs` ≈ +27 °C), which would otherwise smear ~50 °C across
# every 1-minute reading until the next mark, a 15–25 min plateau.
CALIBRATED_BOUNDS = {
    "temperature": (-10.0, 45.0),  # °C; the firmware clamp is 50.0
    "humidity": (0.0, 99.0),  # %RH; the firmware clamp is 100.0
}

# The columns of juice's air_readings table, in the order insert_air_readings
# expects after (ts, mac). The POST body and the server handler both key off
# this list, so the two stay in step.
JUICE_FIELDS = ("temperature", "humidity", "co2", "pm25", "pm10", "tvoc", "noise", "battery")

# The per-metric columns airtap selects, in order, followed by the timestamp.
# temperature/humidity are the calibration reference; co2/tvoc are what juice
# stores from here. battery is read live from sysfs, not the database.
DB_COLUMNS = ("temperature", "humidity", "co2", "pm25", "pm10", "tvoc", "noise")


def _clean(v: float | None) -> float | None:
    """A parsed value, or None when it is a sentinel (a non-reading)."""
    if v is None:
        return None
    return None if v in SENTINELS else v


def _plausible(field: str, v: float | None) -> float | None:
    """A calibrated mark within its indoor bound, or None when the firmware
    clamped it to an error value (see CALIBRATED_BOUNDS)."""
    if v is None:
        return None
    lo, hi = CALIBRATED_BOUNDS[field]
    return v if lo <= v <= hi else None


def parse_kv(s: str) -> dict[str, float]:
    """Parse a `k=v,k=v` sensor-node string into floats, dropping non-numeric parts.

    The nodes emit things like `temperature=244,humidity=359` and
    `pm1=34,pm25=42,pm10=44,temperature=616,humidity=96,sn=45B01C9A`; the `sn`
    (a hex serial) and anything else unparseable is simply left out.
    """
    out: dict[str, float] = {}
    for part in s.strip().split(","):
        key, sep, val = part.partition("=")
        if not sep:
            continue
        try:
            out[key.strip()] = float(val.strip())
        except ValueError:
            continue
    return out


def _scalar(s: str) -> float | None:
    """Parse a bare-number node (the noise file), or None if it isn't one."""
    try:
        return float(s.strip())
    except ValueError, AttributeError:
        return None


@dataclass
class Reading:
    """One device-minute: every sensor airtap read, raw. The buffer's row.

    sysfs temperature/humidity are already divided by SHT_SCALE here; the
    calibration offset is applied later, in `to_juice_row`, because it is state
    the collector carries, not a property of the reading.
    """

    ts: datetime
    mac: str
    # sysfs (live, this minute)
    temp_raw: float | None = None
    humidity_raw: float | None = None
    pm1: float | None = None
    pm25: float | None = None
    pm10: float | None = None
    light: float | None = None
    noise: float | None = None
    battery: float | None = None  # sysfs power-supply capacity (live, 1-min)
    db_read_failed: bool = False  # the per-metric sqlite3 query exited non-zero
    co2_raw: float | None = None  # opportunistic; mostly a sentinel → None
    voc_raw: float | None = None  # raw SGP40 signal, not an index; record only
    # per-metric tables (calibrated, ~15-min)
    db_temperature: float | None = None
    db_humidity: float | None = None
    db_co2: float | None = None
    db_pm25: float | None = None
    db_pm10: float | None = None
    db_tvoc: float | None = None
    db_noise: float | None = None
    db_ts: datetime | None = None


@dataclass
class Offset:
    """A device's learned sysfs→calibrated correction for temp and humidity.

    None until the first database row is seen; `apply` is a no-op until then, so
    an early minute is sent uncalibrated rather than dropped — the next database
    row (≤15 min) corrects the series going forward.
    """

    temperature: float | None = None
    humidity: float | None = None

    def apply(self, field_name: str, value: float | None) -> float | None:
        if value is None:
            return None
        off = getattr(self, field_name, None)
        return value if off is None else value + off

    def merge(self, other: Offset) -> Offset:
        """`other`'s corrections where it has them, this one's elsewhere.

        A fresh database row with one sysfs measurement missing must not wipe out
        the field we already learned — it only refreshes the field it can.
        """
        return Offset(
            temperature=other.temperature if other.temperature is not None else self.temperature,
            humidity=other.humidity if other.humidity is not None else self.humidity,
        )


def learn_offset(reading: Reading) -> Offset | None:
    """The offset implied by a reading's database row, or None if it has none.

    `db − sysfs` for whichever of temperature/humidity both sources provide.
    Called by the collector only when the database row is fresh (its timestamp
    advanced), so the offset tracks any recalibration the firmware does.
    """
    if reading.db_ts is None:
        return None
    off = Offset()
    if reading.db_temperature is not None and reading.temp_raw is not None:
        off.temperature = reading.db_temperature - reading.temp_raw
    if reading.db_humidity is not None and reading.humidity_raw is not None:
        off.humidity = reading.db_humidity - reading.humidity_raw
    return off


def to_juice_row(reading: Reading, offset: Offset) -> dict[str, float | None | str]:
    """Project a reading onto juice's air_readings fields, calibrated.

    temperature/humidity: sysfs + offset (continuous with the calibrated series).
    pm25/pm10/noise/battery: sysfs (pm/noise already match the database).
    co2/tvoc: the latest per-metric row, carried forward between its ~15-min
    updates by the board's own retention. light and pm1 are deliberately not here.
    """
    return {
        "ts": _iso(reading.ts),
        "mac": reading.mac,
        "temperature": offset.apply("temperature", reading.temp_raw),
        "humidity": offset.apply("humidity", reading.humidity_raw),
        "co2": reading.db_co2,
        "pm25": reading.pm25,
        "pm10": reading.pm10,
        "tvoc": reading.db_tvoc,
        "noise": reading.noise,
        "battery": reading.battery,
    }


def _iso(ts: datetime) -> str:
    """A timestamp as UTC ISO-8601 (naive read as UTC, aware converted)."""
    aware = ts.replace(tzinfo=UTC) if ts.tzinfo is None else ts.astimezone(UTC)
    return aware.isoformat()


# ---------------------------------------------------------------------------
# Parsing a gathered read. The device module runs one remote command that prints
# a block of prefixed lines (see airtap.device); this turns that block into a
# Reading. Each line is independent, so a node that failed to read just leaves
# its fields None rather than losing the whole reading.
# ---------------------------------------------------------------------------

# Line prefixes in the gather output. Kept here (not in device.py) so the
# producer and the parser are defined together.
P_SHT = "SHT="
P_PM = "PM="
P_LIGHT = "LIGHT="
P_NOISE = "NOISE="
P_BATT = "BATT="
P_CO2 = "CO2="
P_VOC = "VOC="
P_DB = "DB="
P_DBRC = "DBRC="  # the DB query's exit status; non-zero → the read failed


def parse_gather(ts: datetime, mac: str, text: str) -> Reading:
    """Build a Reading from one device's gather output block."""
    lines: dict[str, str] = {}
    for raw in text.splitlines():
        line = raw.strip()
        for prefix in (P_SHT, P_PM, P_LIGHT, P_NOISE, P_BATT, P_CO2, P_VOC, P_DB, P_DBRC):
            if line.startswith(prefix):
                lines[prefix] = line[len(prefix) :]
                break

    r = Reading(ts=ts, mac=mac)

    sht = parse_kv(lines.get(P_SHT, ""))
    r.temp_raw = _scale(_clean(sht.get("temperature")))
    r.humidity_raw = _scale(_clean(sht.get("humidity")))

    pm = parse_kv(lines.get(P_PM, ""))
    r.pm1 = _clean(pm.get("pm1"))
    r.pm25 = _clean(pm.get("pm25"))
    r.pm10 = _clean(pm.get("pm10"))

    r.light = _clean(parse_kv(lines.get(P_LIGHT, "")).get("light"))
    r.noise = _clean(_scalar(lines.get(P_NOISE, "")))
    r.battery = _clean(_scalar(lines.get(P_BATT, "")))
    r.co2_raw = _clean(parse_kv(lines.get(P_CO2, "")).get("co2_ppm"))
    r.voc_raw = _clean(parse_kv(lines.get(P_VOC, "")).get("tvoc"))

    _apply_db(r, lines.get(P_DB, ""))
    rc = _scalar(lines.get(P_DBRC, ""))
    r.db_read_failed = rc is not None and rc != 0.0
    return r


def parse_db_line(mac: str, line: str) -> Reading | None:
    """Build a Reading from one host_cache backfill line (the DB= shape).

    Its ts is the database row's own timestamp. Only db_* fields are set (there
    are no sysfs values in a historical row); None if the line is malformed or
    has no usable timestamp. Pair with `db_juice_row`, not `to_juice_row`.
    """
    probe = Reading(ts=datetime.now(UTC), mac=mac)
    _apply_db(probe, line)
    if probe.db_ts is None:
        return None
    probe.ts = probe.db_ts
    return probe


def db_juice_row(reading: Reading) -> dict[str, float | None | str]:
    """Project a database-only (backfill) reading onto juice's fields.

    The per-metric values are already calibrated, so they map straight across —
    no offset, and no sysfs light/pm1. battery is None: it is a live sysfs value
    with no retained per-metric table, so a historical row cannot carry it.
    """
    return {
        "ts": _iso(reading.ts),
        "mac": reading.mac,
        "temperature": reading.db_temperature,
        "humidity": reading.db_humidity,
        "co2": reading.db_co2,
        "pm25": reading.db_pm25,
        "pm10": reading.db_pm10,
        "tvoc": reading.db_tvoc,
        "noise": reading.db_noise,
        "battery": None,
    }


def _scale(v: float | None) -> float | None:
    return None if v is None else v / SHT_SCALE


def _apply_db(r: Reading, db: str) -> None:
    """Fill a Reading's db_* fields from a pipe-separated per-metric join row.

    Format is DB_COLUMNS then a unix timestamp, e.g. `22.6|41.4|500|37|...|179…`.
    An empty string (no database row available) leaves them all None.
    """
    db = db.strip()
    if not db:
        return
    parts = db.split("|")
    if len(parts) != len(DB_COLUMNS) + 1:
        return
    for name, raw in zip(DB_COLUMNS, parts, strict=False):
        try:
            setattr(r, f"db_{name}", _clean(float(raw)))
        except ValueError:
            pass
    # Reject a firmware-clamped calibrated mark before it is learned or stored.
    r.db_temperature = _plausible("temperature", r.db_temperature)
    r.db_humidity = _plausible("humidity", r.db_humidity)
    try:
        r.db_ts = datetime.fromtimestamp(int(parts[-1]), UTC)
    except ValueError, OSError, OverflowError:
        r.db_ts = None
