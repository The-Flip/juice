"""`POST /api/v2/air/ingest` — the receiving half of the airtap uplink.

airtap (`airtap/`, on the museum box) reads the Qingping monitors over the LAN
once a minute and POSTs the rows here; this is juice's air source now that the
Qingping cloud poll is retired. A machine principal, so it is `Access.SERVICE`:
the auth middleware checks the bearer token against `JUICE_INGEST_TOKEN` (the
same shared secret tap's ingest uses) before this handler runs.

Deliberately simple compared to tap's WebSocket ingest: air is ~4.3k rows/day,
so a plain JSON POST straight into `insert_air_readings` is enough. That insert
dedupes on `(ts, mac)` and returns the count of genuinely new rows, so a client
that re-sends after a lost acknowledgement is harmless — which is what lets
airtap mark a batch sent only once juice has replied 2xx.

The body is a JSON array of readings, each `{ts, mac, <metric>...}` where ts is
UTC ISO-8601 and metrics are the `air_readings` columns (absent/null is stored
NULL). airtap keeps light and pm1 to itself; this never sees them.
"""

from __future__ import annotations

import logging
import math
from datetime import UTC, datetime, timedelta

from aiohttp import web

from juice.api.access import Access, access
from juice.api.v2.errors import BAD_REQUEST, error

log = logging.getLogger(__name__)

# The air_readings metric columns, in insert order after (ts, mac).
_METRICS = ("temperature", "humidity", "co2", "pm25", "pm10", "tvoc", "noise", "battery")

# A generous cap: a full 24-h gap backfill for three monitors is ~300 rows, and
# a minute's live batch is 3. Anything far above that is a malformed client.
_MAX_ROWS = 20_000

# air_readings metric columns are 32-bit FLOAT; a finite value beyond this range
# (e.g. 1e100) would pass the non-finite filter but fail the ::FLOAT cast. We
# fold it to NULL, consistent with _metric's documented fallback.
_FLOAT32_MAX = 3.4028235e38

# Plausible bounds for a calibrated air mark, mirroring
# airtap.readings.CALIBRATED_BOUNDS. A separate copy on purpose: airtap imports
# no juice and need not ship in juice's image, so the two cannot share the
# constant. The Qingping monitors occasionally send a firmware-clamped error
# record (temperature 50.0 C / humidity 100.0 %RH); folding an out-of-bounds
# value to NULL here is the always-on guard that keeps a clamp out of storage
# even after the one-time repair migration has run — e.g. a clamp from an airtap
# that has not been upgraded yet. The bounds sit far above museum air (max seen
# ~23 C / ~55 %RH); Store.repair_air_clamps uses the same numbers for history.
_BOUNDS = {"temperature": (-10.0, 45.0), "humidity": (0.0, 99.0)}

# Only a reading at least this recent refreshes a monitor's presence (last_seen
# and online). A backlog drain after a juice outage ships rows minutes-to-hours
# old; those still insert as history but must not claim the monitor is here now,
# or a since-disconnected one would read online until the window expired. Kept
# in step with juice/server.py's _AIR_OFFLINE_AFTER — the window /air reads back.
_PRESENCE_WINDOW = timedelta(minutes=15)


@access(Access.SERVICE)
async def handle_air_ingest(request: web.Request) -> web.Response:
    try:
        body = await request.json()
    except Exception:
        return error(400, BAD_REQUEST, "body must be JSON")
    if not isinstance(body, list):
        return error(400, BAD_REQUEST, "body must be a JSON array of readings")
    if len(body) > _MAX_ROWS:
        return error(400, BAD_REQUEST, f"too many rows ({len(body)} > {_MAX_ROWS})")

    rows: list[tuple] = []
    macs: set[str] = set()
    newest: dict[str, datetime] = {}  # each mac's most recent reading time
    for i, item in enumerate(body):
        if not isinstance(item, dict):
            return error(400, BAD_REQUEST, f"row {i} is not an object")
        ts = item.get("ts")
        mac = item.get("mac")
        if not isinstance(ts, str) or not isinstance(mac, str) or not mac:
            return error(400, BAD_REQUEST, f"row {i} needs a string ts and mac")
        # Validate the timestamp here, before touch_air_sensor's write below: a
        # bad ts would otherwise fail in insert_air_readings' cast, after the
        # sensor row was already changed, and surface as a 500.
        try:
            when = datetime.fromisoformat(ts)
        except ValueError:
            return error(400, BAD_REQUEST, f"row {i} has an invalid ts: {ts!r}")
        if when.tzinfo is None:
            when = when.replace(tzinfo=UTC)
        macs.add(mac)
        if (prev := newest.get(mac)) is None or when > prev:
            newest[mac] = when
        # ts stays a string: insert_air_readings casts it (TIMESTAMPTZ::TIMESTAMP).
        rows.append((ts, mac, *(_bounded(m, _metric(item.get(m))) for m in _METRICS)))

    store = request.app["store"]
    now = datetime.now(UTC)
    # Refresh presence only from a reading that is actually recent. A backlog
    # drain ships old rows; they still insert as history (below), but stamping
    # last_seen=now for them would read a since-disconnected monitor as online
    # until the staleness window expired. last_seen stays receipt-time, not the
    # reading's own ts, so presence never depends on the monitor's clock.
    fresh_enough = now - _PRESENCE_WINDOW
    for mac in macs:
        if newest[mac] >= fresh_enough:
            store.touch_air_sensor(mac, now)
        else:
            # Backlog-only this batch: register the monitor so /api/air can list
            # it, but offline, and leave an already-known one's presence alone.
            store.register_air_sensor(mac, newest[mac])
    new = store.insert_air_readings(rows)
    if new:
        log.info(
            "Air ingest: %d new of %d rows across %d sensor(s)", len(new), len(rows), len(macs)
        )
    return web.json_response({"new": len(new), "received": len(rows)})


def _metric(v: object) -> float | None:
    """A metric value as a float, or None (absent/null/unparseable → NULL)."""
    if v is None:
        return None
    try:
        f = float(v)  # type: ignore[arg-type]
    except TypeError, ValueError, OverflowError:
        # OverflowError: float() of a huge JSON integer (e.g. 10**400) raises
        # before the magnitude check below could fold it; treat it the same.
        return None
    if not math.isfinite(f) or abs(f) > _FLOAT32_MAX:
        return None
    return f


def _bounded(metric: str, v: float | None) -> float | None:
    """Fold a bounded metric (temperature/humidity) to NULL when it is out of
    range — the monitors' firmware clamp. Other metrics pass through unchanged."""
    bounds = _BOUNDS.get(metric)
    if v is None or bounds is None:
        return v
    lo, hi = bounds
    return v if lo <= v <= hi else None
