"""Build a deterministic, production-shaped fixture DuckDB for the e2e harness.

The floor is production's: its 9 HS300 strips (6 outlets each) and 3 plugs of
their own, their labels, the 34 games on them and FlipFix's roster (see
`STRIPS`), plus two strips with no game, which production doesn't have. The readings are **synthetic**, shaped by each outlet's real median
draw and a daily on/off/play rhythm like production's (``characterize.py``
compares the two), which keeps the fixture deterministic and small and ships
no readings from the museum.

Volume strategy: the multi-day history is 1 reading/min (plenty for the hourly
kWh/peak/play rollups that back the charts), plus the last hour at 1 Hz for the
assigned emeter plugs so live sparklines look real. Everything is anchored to
build-time "now" so the data lands in each page's default time window.

    uv run python -m tests.e2e.seed /tmp/e2e.duckdb
"""

from __future__ import annotations

import random
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import numpy as np

from juice import minutes
from juice.calibration_labels import COPY_GIVE_UP
from juice.floor_layout import DECEMBER_2026
from juice.state import Calibration
from juice.store import Store


def _bulk_insert_readings(store: Store, rows: list[tuple]) -> None:
    """Vectorized bulk insert of reading rows, ~5000x faster than executemany.

    Each row is (ts, plug_id, watts, voltage, amps, total_kwh); a ``None`` metric
    (no-emeter plug) becomes SQL NULL via the NaN→NULL mapping below. Fixture-only
    fast path — registers a numpy relation on the Store's connection rather than
    looping ``insert_readings``, which is far too slow at ~500k rows.
    """
    if not rows:
        return
    cols = list(zip(*rows, strict=True))
    nan = lambda xs: np.array([np.nan if v is None else v for v in xs], dtype="float64")  # noqa: E731
    # Drop tzinfo (all UTC) before datetime64 — the connection runs at TimeZone=UTC,
    # so the naive instant lands as the same UTC point and avoids a numpy tz warning.
    ts_naive = [t.replace(tzinfo=None) for t in cols[0]]
    data = {
        "ts": np.array(ts_naive, dtype="datetime64[us]"),
        "plug_id": np.array(cols[1], dtype="int64"),
        "watts": nan(cols[2]),
        "voltage": nan(cols[3]),
        "amps": nan(cols[4]),
        "total_kwh": nan(cols[5]),
    }
    con = store._conn
    con.register("_seed_rows", data)
    try:
        con.execute(
            "INSERT INTO readings (ts, plug_id, watts, voltage, amps, total_kwh) "
            "SELECT ts, plug_id, "
            "  CASE WHEN isnan(watts) THEN NULL ELSE watts END, "
            "  CASE WHEN isnan(voltage) THEN NULL ELSE voltage END, "
            "  CASE WHEN isnan(amps) THEN NULL ELSE amps END, "
            "  CASE WHEN isnan(total_kwh) THEN NULL ELSE total_kwh END "
            "FROM _seed_rows"
        )
    finally:
        con.unregister("_seed_rows")


# --- fixed shape (matches the measured prod profile) -------------------------
SEED = 1729  # deterministic RNG
HISTORY_DAYS = 12  # multi-day history at 1/min
LIVE_SECONDS = 3600  # trailing hour at 1 Hz for sparklines
PLAY_MIN_RSD = 8.0  # calibration: PLAYING when rolling RSD% exceeds this

# --- the museum's floor, from production -------------------------------------
# The strips, their outlets and labels, the games on them, and the FlipFix
# roster below are production's as of the 2026-12-07 backup and FlipFix that
# day, so the fixture has the museum's own games in the museum's own places.
# What is synthetic: device ids, readings (shaped by each outlet's real median
# draw), the two circuits (production has none; the circuit pages need some),
# the strips' Kasa names (the backup doesn't keep them), and the two FlipFix
# fields noted on Dr. Dude. Refresh from a new backup by hand; `make backup
# DAYS=1` is enough, since only the roster and the labels are read.

# One outlet: (Kasa label, asset id of the game on it or None, median watts
# when on). An open outlet draws its watts all day, or nothing at 0.
Outlet = tuple[str, str | None, float]

# (juice's strip name, the Kasa app's name or None, six outlets). Device ids
# are E2ESTRIP00… in this order.
STRIPS: list[tuple[str, str | None, list[Outlet]]] = [
    (
        "Coin-Op/Neon",
        "Power Strip_E2E1",
        [
            ("Pokémon - M0026", "M0026", 75),
            ("The Addams Family - M0017", "M0017", 145),
            ("Centipede - M0034", "M0034", 128),
            ("West Neon", None, 63),
            ("Coin op unused (Plug 5)", None, 0),
            ("Coin-op unused (Plug 6)", None, 0),
        ],
    ),
    (
        "Art row",
        "Power Strip_E2E2",
        [
            ("Blackout - M0013", "M0013", 169),
            ("Unused 9b - 2", None, 0),
            ("Unused 9b - 3", None, 0),
            ("Unused 9b - 4", None, 0),
            ("Unused 9b - 5 ", None, 0),
            ("Push-On - M0040", "M0040", 63),
        ],
    ),
    (
        "History of Pinball",
        "Power Strip_E2E3",
        [
            ("The Getaway - M0016", "M0016", 167),
            ("Hokus Pokus - M0008", "M0008", 75),
            ("Fireball - M0048", "M0048", 70),
            ("Trade Winds - M0003", "M0003", 47),
            ("Teacher's Pet - M0007", "M0007", 81),
            ("Derby Day - M0005", "M0005", 45),
        ],
    ),
    (
        "Fireball/Aztec row",
        "Power Strip_E2E4",
        [
            ("abcdefghijklmnopqrstuvwxyz012345", None, 0),
            ("Aztec 2", None, 0),
            ("Fireball (Home Edition) - M0051", "M0051", 77),
            ("Fireball unused", None, 0),
            ("Aztec (SS) -  UNUSED", None, 0),
            ("Aztec (EM) - M0023", "M0023", 107),
        ],
    ),
    (
        "tile wall row",
        "Power Strip_E2E5",
        [
            ("Star Trip - M0009", "M0009", 57),
            ("Unused", None, 0),
            ("Unused ", None, 0),
            ("Unused", None, 0),
            ("Unused", None, 224),  # something plugged in under a spare label
            ("Unused", None, 0),
        ],
    ),
    (
        "Godzilla Row (Right)",
        "Power Strip_E2E6",
        [
            ("Hyperball - M0014", "M0014", 194),
            ("Stock Car - M0043", "M0043", 79),
            ("Revenge From Mars - M0020", "M0020", 196),
            ("Add-A-Ball - M0041", "M0041", 81),
            ("Unused", None, 0),
            ("Unused", None, 0),
        ],
    ),
    (
        "double row, front half",
        "Power Strip_E2E7",
        [
            ("Twilight Zone - M0029", "M0029", 274),
            ("Dr. Dude - M0050", "M0050", 207),
            ("Comet - M0021", "M0021", 184),
            ("Lightning - M0019", "M0019", 7),
            ("Roto Pool - M0006", "M0006", 79),
            ("Cyclone - M0022", "M0022", 177),
        ],
    ),
    (
        "double row, back half",
        None,
        [
            ("Tempest - M0035", "M0035", 226),
            ("Star Trek - M0010", "M0010", 114),
            ("Indiana Jones - M0028", "M0028", 179),
            ("Monopoly - M0044", "M0044", 101),
            ("Kicker - M0042", "M0042", 88),
            ("Ms. Pac-Man - M0036", "M0036", 67),
        ],
    ),
    (
        "Godzilla Row (Left)",
        None,
        [
            ("Godzilla Display Case", None, 6),
            ("Godzilla - M0018", "M0018", 68),
            ("Eight Ball Deluxe - M0015", "M0015", 222),
            ("Medieval Madness - M0027", "M0027", 199),
            ("Unused", None, 0),
            ("Unused", None, 0),
        ],
    ),
    # Not production's: two strips with no game on them, so the Outlets list
    # has strips with no game on the map, which it lists last, by name.
    ("Workshop", None, [("Unused", None, 0)] * 6),
    ("Back office", None, [("Unused", None, 0)] * 6),
]

# `STRIPS` indexes in the dashboard's order: Workshop, Back office, then the
# museum's nine backwards.
DASHBOARD_ORDER = [9, 10, *reversed(range(9))]

# The plugs of their own: no meter, on/off only. (Kasa label, asset id or None.)
SINGLES: list[tuple[str, str | None]] = [
    ("Duck Locker - M0037", "M0037"),
    ("", None),
    ("unused w", None),
]

# FlipFix's roster: asset id -> (name, year, short name). The fixture has no
# FlipFix, so `serve.py` lays this on as the roster production refreshes
# every minute; the games on it with no outlet are the floor map's neutral
# tiles and the editor's unplaced games.
FLIPFIX_ROSTER: dict[str, tuple[str, int | None, str | None]] = {
    "M0001": ("Ballyhoo", 1932, None),
    "M0002": ("Carom", 1937, None),
    "M0003": ("Trade Winds", 1945, None),
    "M0004": ("Baseball", 1947, None),
    "M0005": ("Derby Day", 1956, None),
    "M0006": ("Roto Pool", 1958, None),
    "M0007": ("Teacher's Pet", 1965, None),
    "M0008": ("Hokus Pokus", 1976, None),
    "M0009": ("Star Trip", 1979, None),
    "M0010": ("Star Trek", 1979, None),
    "M0011": ("The Incredible Hulk", 1979, "Hulk"),
    "M0012": ("Gorgar", 1979, None),
    "M0013": ("Blackout", 1980, None),
    "M0014": ("Hyperball", 1981, None),
    "M0015": ("Eight Ball Deluxe Limited Edition", 1982, "Eight Ball Deluxe"),
    "M0016": ("The Getaway: High Speed II", 1992, "The Getaway"),
    "M0017": ("The Addams Family (Coin Op)", 1992, "The Addams Family"),
    "M0018": ("Godzilla (Premium)", 2021, "Godzilla"),
    "M0019": ("Lightning", 1934, None),
    "M0020": ("Revenge From Mars", 1999, None),
    "M0021": ("Comet", 1985, None),
    "M0022": ("Cyclone", 1988, None),
    "M0023": ("Aztec (EM)", 1976, None),
    "M0024": ("Aztec (Exhibit)", 1976, None),
    "M0025": ("The Sports Zone", 2003, None),
    "M0026": ("Pokémon (Premium)", 2026, "Pokémon"),
    "M0027": ("Medieval Madness", 1997, None),
    "M0028": ("Indiana Jones: The Pinball Adventure", 1993, "Indiana Jones"),
    "M0029": ("Twilight Zone", 1993, None),
    "M0030": ("Hook", 1992, None),
    "M0031": ("The Addams Family (Museum)", 1992, None),
    "M0032": ("Aztec (SS)", 1976, None),
    "M0033": ("High Score", 1932, None),
    "M0034": ("Centipede (Arcade Game)", 1981, "Centipede"),
    "M0035": ("Tempest (Arcade Game)", 1981, "Tempest"),
    "M0036": ("Ms. Pac-Man (Arcade Game)", 1982, "Ms. Pac-Man"),
    "M0037": ("Duck Locker (Claw Machine)", 2024, "Duck Locker"),
    "M0038": ("Metal Typer", None, None),
    "M0039": ("Space Cadet 3D", 1995, "Space Cadet 3D"),
    "M0040": ("Push-On: The Prophets of the Extra-Life", 1972, "Push-On"),
    "M0041": ("Add-A-Ball", 1961, None),
    "M0042": ("Kicker", 1966, None),
    "M0043": ("Stock Car", 1970, None),
    "M0044": ("Monopoly", 2001, None),
    "M0045": ("Classic Pin Bagatelle", 2024, None),
    "M0046": ("Sankyo Type II Pachinko", 1977, "Type II Pachinko"),
    "M0047": ("Black Knight", 1980, None),
    "M0048": ("Fireball (EM)", 1972, "Fireball"),
    "M0049": ("Sinbad (Playfield)", 1978, None),
    # Not FlipFix's: it has the year 1990 and the short name "Dr. Dude". Left
    # off here so one game on the floor has no year (it sorts last by year) and
    # a name too long for a Kasa label (it is cut at a word when written).
    "M0050": ("Dr. Dude and His Excellent Ray", None, None),
    "M0051": ("Fireball (Home Edition)", 1976, "Fireball (Home)"),
    "M0052": ("Metal Typer (Parts)", None, "Metal Typer (Parts)"),
    "M0053": ("Pro Tennis", 1973, None),
}

AIR_SENSORS = [
    ("E2E:AIR:FRONT", "Front"),
    ("E2E:AIR:BACK", "Back"),
    ("E2E:AIR:WORKSHOP", "Workshop"),
]


def strip_device_id(i: int) -> str:
    """The fixture's device id for `STRIPS[i]`: 32 characters, as a real one."""
    return f"E2ESTRIP{i:02d}" + "0" * 24


def single_device_id(i: int) -> str:
    return f"E2ESINGLE{i:02d}" + "0" * 23


def seed_fixture_db(path: str) -> None:
    """Create/overwrite a fixture DuckDB at ``path`` with prod-shaped data.

    Removes any existing file first so re-seeding is idempotent — Store opens
    append-only (ensure_plug upserts, insert_readings appends), so seeding onto
    an existing DB would double the readings.
    """
    rng = random.Random(SEED)
    now = datetime.now(UTC).replace(microsecond=0)
    history_start = now - timedelta(days=HISTORY_DAYS)
    live_start = now - timedelta(seconds=LIVE_SECONDS)

    Path(path).unlink(missing_ok=True)
    with Store(path) as store:
        strips, singles = _seed_topology(store, rng, now)
        # History stops where the 1 Hz live hour starts (assigned emeter plugs),
        # so the last hour isn't seeded twice. Unassigned/no-emeter plugs have no
        # live hour, so their history runs to now.
        _seed_history(store, rng, strips, singles, history_start, live_start, now)
        _seed_live_hour(store, rng, strips, now)
        _seed_air(store, rng, now)
        _seed_power_events(store, rng, strips, now)
        _seed_calibration(store, strips, now)
        _seed_floor_layout(store)
        # Rollups back every chart — must run after the readings are inserted.
        store.refresh_hourly_usage()
        store.refresh_hourly_strip_peak()
        store.refresh_hourly_circuit_peak()
        store.refresh_hourly_play_seconds()
        store.refresh_power_baselines()
        minutes.refresh(store)
        while minutes.backfill(store):
            pass


def _seed_floor_layout(store: Store) -> None:
    """The room as production has it: the fixture's asset ids are FlipFix's."""
    store.set_floor_layout(DECEMBER_2026)


def _seed_topology(store: Store, rng: random.Random, now: datetime) -> tuple[list, list]:
    """Create strips/outlets/machines/circuits. Returns (emeter_plugs, single_plugs).

    Each emeter plug entry: dict(plug_id, machine_id|None, name|None, profile|None,
    draw). The profile carries the game's attract/play watt levels for reading
    synthesis; an open outlet draws its steady `draw` instead.
    """
    assigned_from = now - timedelta(days=60)
    emeter: list[dict] = []

    # 2 circuits, the strips split between them (prod has none; seeded for
    # circuit-page coverage).
    circuits = [
        store.create_circuit("A", "12", "Front room row", 20.0),
        store.create_circuit("A", "14", "Back room row", 20.0),
    ]

    for s, (strip_name, _kasa_name, outlets) in enumerate(STRIPS):
        dev = strip_device_id(s)
        store.set_strip_name(dev, strip_name)
        store.set_device_circuit(dev, circuits[0] if s < len(STRIPS) // 2 else circuits[1])
        for o, (label, asset_id, watts) in enumerate(outlets):
            pid = store.ensure_plug(dev, f"{dev}{o:02d}", label, has_emeter=True)
            entry: dict = {
                "plug_id": pid,
                "machine_id": None,
                "asset_id": asset_id,
                "name": None,
                "profile": None,
            }
            if asset_id is None:
                entry["draw"] = float(watts)
            else:
                name = FLIPFIX_ROSTER[asset_id][0]
                mid = store.ensure_machine(asset_id, name)
                store.update_assignment(pid, mid, assigned_from)
                store.set_calibration(
                    mid, Calibration(idle_max_rsd=None, play_min_rsd=PLAY_MIN_RSD)
                )
                attract = float(watts)
                entry.update(
                    machine_id=mid,
                    name=name,
                    profile={"attract": attract, "play": attract * rng.uniform(1.25, 1.7)},
                )
            emeter.append(entry)

    # The dashboard's order, which an operator sets and the server lists strips
    # in. Production's matches the floor; this one disagrees with every rule
    # the app sorts by (the floor's order, then the strips with no game on the
    # map by name), so a test of those can't pass on the server's order.
    store.set_strip_orders([strip_device_id(s) for s in DASHBOARD_ORDER])

    # The plugs of their own, with no meter (on/off only).
    singles: list[dict] = []
    for i, (label, asset_id) in enumerate(SINGLES):
        pid = store.ensure_plug(single_device_id(i), "", label, has_emeter=False)
        entry = {"plug_id": pid, "machine_id": None, "name": None}
        if asset_id is not None:
            name = FLIPFIX_ROSTER[asset_id][0]
            mid = store.ensure_machine(asset_id, name)
            store.update_assignment(pid, mid, assigned_from)
            entry.update(machine_id=mid, name=name)
        singles.append(entry)
    return emeter, singles


def _minute_state(rng: random.Random, ts: datetime, off_block: tuple[int, int]) -> str:
    """OFF / ATTRACT / PLAY for one minute, by hour-of-day. Machines sit in attract
    most of the day (left energized, like prod) with a short overnight off block and
    play bursts during local-ish open hours (UTC 16–04)."""
    h = ts.hour
    lo, hi = off_block
    if lo <= h < hi:
        return "off"
    open_hours = h >= 16 or h <= 4
    if open_hours and rng.random() < 0.35:  # ~play share within open hours
        return "play"
    return "attract"


def _watts(rng: random.Random, state: str, profile: dict) -> float:
    if state == "off":
        return 0.0
    if state == "attract":
        # ~1 in 12 attract minutes is a low-power standby dip, scaled to the
        # game (a fixed band would be a jump for an EM drawing 45 W); the rest
        # is steady attract draw with low RSD.
        if rng.random() < 0.08:
            return max(5.0, profile["attract"] * rng.uniform(0.3, 0.6))
        return max(5.0, profile["attract"] * (1 + rng.gauss(0, 0.03)))  # stable, low RSD
    # PLAY: high variance (solenoid spikes) → high rolling RSD → classified PLAYING.
    # Modest jitter for the bulk, with a rare big spike (flippers/pops) for the
    # long tail toward the machine's peak — keeps p99 near prod's while max stays high.
    spike = 1.6 if rng.random() < 0.04 else 1.0
    return max(5.0, profile["play"] * spike * (1 + rng.uniform(-0.3, 0.5)))


def _off_block(rng: random.Random) -> tuple[int, int]:
    """A ~6h overnight off window [start, start+6) in UTC hours (~prod's off share)."""
    lo = rng.randint(5, 8)  # ~00:00–03:00 Central
    return (lo, lo + 6)


def _seed_history(store, rng, emeter, singles, start, live_start, now) -> None:
    """HISTORY_DAYS of 1/min readings for every plug. Assigned emeter plugs stop
    at `live_start` (the 1 Hz live hour takes over from there, so the last hour
    isn't seeded twice); other plugs, which have no live hour, run to `now`."""
    for e in emeter:
        off_block = _off_block(rng)
        rows = []
        t = start
        end = live_start if e["profile"] else now
        while t < end:
            if e["profile"]:
                st = _minute_state(rng, t, off_block)
                w = _watts(rng, st, e["profile"])
            else:  # unassigned outlet: steady draw or idle
                w = e.get("draw", 0.0)
            rows.append((t, e["plug_id"], w, 120.0, w / 120.0, 0.0))
            t += timedelta(minutes=1)
        _bulk_insert_readings(store, rows)

    # No-emeter singles: NULL-watt when on, 0 when off (mirrors the recorder).
    # A game's plug is on for the last hour, as a game on a strip is, so it
    # starts the run powered whatever the hour the fixture was seeded; a plug
    # with no game is off throughout.
    for sgl in singles:
        off_block = _off_block(rng)
        rows = []
        t = start
        while t < now:
            on = sgl["machine_id"] is not None and (
                t >= live_start or not (off_block[0] <= t.hour < off_block[1])
            )
            rows.append(
                (t, sgl["plug_id"], None, None, None, None)
                if on
                else (t, sgl["plug_id"], 0.0, 0.0, 0.0, 0.0)
            )
            t += timedelta(minutes=1)
        _bulk_insert_readings(store, rows)


def _seed_live_hour(store, rng, emeter, now) -> None:
    """Trailing hour at 1 Hz for assigned emeter plugs → fine-grained sparklines."""
    start = now - timedelta(seconds=LIVE_SECONDS)
    for e in emeter:
        if not e["profile"]:
            continue
        playing = rng.random() < 0.3
        rows = []
        for s in range(LIVE_SECONDS):
            st = "play" if playing else "attract"
            w = _watts(rng, st, e["profile"])
            rows.append((start + timedelta(seconds=s), e["plug_id"], w, 120.0, w / 120.0, 0.0))
        _bulk_insert_readings(store, rows)


def _seed_air(store, rng, now) -> None:
    start = now - timedelta(days=7)
    for mac, name in AIR_SENSORS:
        store.ensure_air_sensor(mac, name, online=True, seen_ts=now)
        rows = []
        t = start
        while t < now:
            co2 = rng.uniform(450, 1400) if rng.random() > 0.05 else rng.uniform(1800, 2600)
            rows.append(
                (
                    t,
                    mac,
                    round(rng.uniform(20, 26), 1),  # temperature
                    round(rng.uniform(45, 60), 0),  # humidity
                    round(co2, 0),  # co2
                    round(rng.uniform(2, 30), 0),  # pm25
                    round(rng.uniform(3, 40), 0),  # pm10
                    round(rng.uniform(20, 250), 0),  # tvoc
                    round(rng.uniform(35, 55), 0),  # noise
                    round(rng.uniform(80, 100), 0),  # battery
                )
            )
            t += timedelta(minutes=15)
        store.insert_air_readings(rows)


def _seed_power_events(store, rng, emeter, now) -> None:
    """A handful of audit rows over recent days for the /events page (prod mix:
    mostly all-on/all-off, then individual, a few reboots)."""
    assigned = [e for e in emeter if e["machine_id"]]
    actor = "dev@localhost"
    # Oldest first, and all in the past, as a live server writes them: the
    # audit log is read newest first by event id, so a row written out of
    # order would be listed out of order.
    for d in reversed(range(6)):
        opening = now - timedelta(days=d, hours=10)
        for pid in (e["plug_id"] for e in rng.sample(assigned, k=min(8, len(assigned)))):
            store.record_power_event(
                opening, pid, "turn_on", "all_on", actor, "ok", operation_id="op"
            )
        for pid in (e["plug_id"] for e in rng.sample(assigned, k=min(6, len(assigned)))):
            store.record_power_event(
                opening + timedelta(hours=8),
                pid,
                "turn_off",
                "all_off",
                actor,
                "ok",
                operation_id="op",
            )
    one = rng.choice(assigned)["plug_id"]
    store.record_power_event(now - timedelta(hours=1), one, "turn_off", "individual", actor, "ok")
    # A reboot is two rows: the off half, and the on half after the hold.
    reboot = now - timedelta(minutes=30)
    store.record_power_event(reboot, one, "turn_off", "reboot", actor, "ok")
    store.record_power_event(reboot + timedelta(seconds=4), one, "turn_on", "reboot", actor, "ok")


# Labelled calibration sessions (docs/app-v2/calibration.md), on games no app
# e2e test labels: Monopoly kept under all three labels, Godzilla under two,
# with one session discarded and one forgotten. Each is (label, minutes ago it
# started, minutes ago it ended, discarded as), oldest first, as a live server
# writes them. The kept ones sit in the trailing 1 Hz hour, so their copied
# readings measure them as a tap-fed server would.
CALIBRATED: dict[str, list[tuple[str, int, int, str | None]]] = {
    "M0044": [  # Monopoly
        ("attract", 55, 45, None),
        ("playing", 45, 30, None),
        ("abandoned", 30, 22, None),
    ],
    "M0018": [  # Godzilla
        # Ended a minute past the hour, as the minute's housekeeping finds one.
        ("playing", 181, 120, "forgotten"),
        ("attract", 50, 38, None),
        ("playing", 30, 24, None),
        ("abandoned", 15, 11, "cancelled"),
    ],
}


def _seed_calibration(store, emeter, now) -> None:
    """Seed `CALIBRATED`, then copy the kept sessions' readings, as the minute's
    housekeeping would: the fixture server runs none."""
    by_asset = {e["asset_id"]: e for e in emeter if e["machine_id"]}
    for asset_id, sessions in CALIBRATED.items():
        outlet = by_asset[asset_id]
        for label, started, ended, discarded in sessions:
            store.start_labelled_segment(
                machine_id=outlet["machine_id"],
                plug_id=outlet["plug_id"],
                label=label,
                actor="dev@localhost",
                now=now - timedelta(minutes=started),
            )
            (segment,) = store.labelled_segments(asset_id=asset_id, open_only=True)
            store.end_labelled_segment(
                segment.segment_id, now=now - timedelta(minutes=ended), discard_reason=discarded
            )
    store.copy_labelled_samples(now=now, give_up=COPY_GIVE_UP)


if __name__ == "__main__":
    out = sys.argv[1] if len(sys.argv) > 1 else "tests/e2e/fixture.duckdb"
    seed_fixture_db(out)
    print(f"seeded fixture → {out}")
