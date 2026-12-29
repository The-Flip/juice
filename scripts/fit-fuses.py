#!/usr/bin/env python3
"""Work out each machine's fuse limits from the readings archive.

    uv run python scripts/fit-fuses.py --archive data/archive --out limits.json
    uv run python scripts/fit-fuses.py --archive data/archive --backtest

Runs the detectors juice runs (juice/fuse.py) over every machine's readings,
leaving out the periods known to be faults (`FAULTS`), and writes what
`juice fuse-limits push` sends to a server. It changes nothing itself.

**Read the "highest moments" before pushing.** A fault nobody has noticed looks
like hard play here and would set a limit too high to catch it again: add it to
`FAULTS` and run this again.

`--backtest` fits on the readings before `--split`, and counts what the
detectors would have said, against `FAULTS`. Faults before the split are left
out of the fit, and counted apart from those after it.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb
import numpy as np

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from juice.fuse import (  # noqa: E402
    BLOCK_S,
    CLEAR_BLOCKS,
    Episode,
    FuseLimits,
    StuckEpisode,
    StuckLoad,
    VirtualFuse,
    is_stuck,
)
from juice.overload import MAX_GAP_S  # noqa: E402

CENTRAL = ZoneInfo("America/Chicago")
MARGIN = 1.15
# Readings from before tap (1 Hz) are too sparse for `StuckLoad` to judge.
FIRST_DAY = "2026-09-17"
# Less powered time than this says nothing about what is normal.
MIN_POWERED_S = 3600
# A fuse is still hot after the fault ends.
PAD_BEFORE_S, PAD_AFTER_S = 60, 900

# Known or suspected faults, museum time: (asset, what, from, to). Matched to
# FlipFix's reports on 2026-12-25 where it has one.
FAULTS: tuple[tuple[str, str, str, str], ...] = (
    ("M0005", "Derby Day plateau", "2026-10-02 14:33", "2026-10-02 15:02"),
    ("M0005", "Derby Day buzzing (#530)", "2026-11-20 09:58", "2026-11-20 10:03"),
    ("M0005", "Derby Day plateau", "2026-11-21 11:13", "2026-11-21 11:21"),
    ("M0005", "Derby Day plateau", "2026-11-21 12:19", "2026-11-21 12:53"),
    ("M0005", "Derby Day buzzing (#537)", "2026-11-22 10:18", "2026-11-22 10:22"),
    ("M0005", "Derby Day smoke (#574)", "2026-12-09 13:30", "2026-12-09 13:59"),
    ("M0005", "Derby Day plateau", "2026-12-14 19:15", "2026-12-14 19:24"),
    ("M0005", "Derby Day burning smell (#617)", "2026-12-19 18:40", "2026-12-19 19:15"),
    ("M0019", "Lightning, the day before", "2026-12-18 15:43", "2026-12-18 15:46"),
    ("M0019", "Lightning smoke (#611)", "2026-12-19 10:25", "2026-12-19 10:32"),
    ("M0003", "Trade Winds shutdown (#532)", "2026-11-21 11:16", "2026-11-21 11:19"),
    ("M0003", "Trade Winds plateau", "2026-11-30 14:25", "2026-11-30 14:42"),
    ("M0003", "Trade Winds plateau", "2026-12-06 15:08", "2026-12-06 18:14"),
    ("M0003", "Trade Winds plateau", "2026-12-07 10:10", "2026-12-07 14:35"),
    ("M0003", "Trade Winds plateau", "2026-12-11 13:10", "2026-12-11 15:30"),
    ("M0003", "Trade Winds plateau", "2026-12-13 13:38", "2026-12-13 15:04"),
    ("M0003", "Trade Winds plateau", "2026-12-13 17:04", "2026-12-13 17:16"),
    ("M0003", "Trade Winds high load", "2026-12-15 17:44", "2026-12-15 17:48"),
    ("M0042", "Kicker, flipper stop broke (#481)", "2026-10-12 18:45", "2026-10-12 18:50"),
    ("M0023", "Aztec high load", "2026-11-07 11:56", "2026-11-07 12:01"),
    ("M0023", "Aztec high load", "2026-12-16 11:52", "2026-12-16 11:58"),
    ("M0023", "Aztec high load", "2026-12-18 11:07", "2026-12-18 11:12"),
    ("M0021", "Comet flipper stuck (#478)", "2026-10-17 16:45", "2026-10-17 17:17"),
    ("M0043", "Stock Car on the bench (#520)", "2026-11-21 14:54", "2026-11-21 15:20"),
)

# Not one fault to catch, but not normal either: left out of the fit, and out
# of the count of other alerts.
ABNORMAL: tuple[tuple[str, str, str, str], ...] = (
    ("M0023", "Aztec not scoring (#521)", "2026-11-15 00:00", "2026-11-21 23:59"),
    ("M0043", "Stock Car broken, then on the bench (#520)", "2026-11-16 00:00", "2026-11-28 23:59"),
    (
        "M0021",
        "Comet bursts before its flipper failed (#541)",
        "2026-11-12 00:00",
        "2026-11-13 23:59",
    ),
    ("M0048", "Fireball flipper repair (#568)", "2026-12-07 09:15", "2026-12-07 11:00"),
    ("M0007", "Teacher's Pet score loop (#554)", "2026-12-01 17:30", "2026-12-01 18:30"),
    ("M0007", "Teacher's Pet score loop (#566)", "2026-12-10 11:30", "2026-12-14 23:59"),
    ("M0005", "Derby Day, a short plateau", "2026-11-15 16:05", "2026-11-15 16:20"),
    ("M0003", "Trade Winds, the evening of its plateau", "2026-12-06 18:14", "2026-12-06 23:59"),
)


def at(text: str) -> float:
    return datetime.fromisoformat(text).replace(tzinfo=CENTRAL).timestamp()


def show(ts: float) -> str:
    return datetime.fromtimestamp(ts, CENTRAL).strftime("%b %d %H:%M")


# (when, steady level, `highest_lately`) as each of `StuckLoad`'s blocks closed.
Block = tuple[float, float | None, float | None]


@dataclass
class Trace:
    """What the detectors made of one machine's readings."""

    asset_id: str
    name: str
    ts: np.ndarray
    fuse: np.ndarray
    blocks: list[Block]
    idle_w: float | None
    powered_s: int

    @property
    def steady(self) -> list[tuple[float, float]]:
        """(when, level) of each block that ended a steady stretch."""
        return [(ts, level) for ts, level, _lately in self.blocks if level is not None]


@dataclass
class Job:
    archive: str
    machine_id: int
    asset_id: str
    name: str
    since: datetime
    fit_until: float | None


def fault_mask(ts: np.ndarray, asset_id: str) -> np.ndarray:
    bad = np.zeros(len(ts), bool)
    for asset, _what, start, end in FAULTS + ABNORMAL:
        if asset == asset_id:
            bad |= (ts >= at(start) - PAD_BEFORE_S) & (ts <= at(end) + PAD_AFTER_S)
    return bad


def newest_tables(archive: Path) -> Path:
    found = sorted((archive / "tables").glob("*/assignments.parquet"))
    if not found:
        raise SystemExit(f"no archived tables under {archive}")
    return found[-1].parent


def worth_judging(ts: np.ndarray, watts: np.ndarray) -> np.ndarray:
    """Which readings to run the detectors on. Hours of nothing cool a fuse as a
    hole does; the zeros around a load are part of it, and enough of those after
    one, or after readings resume, are kept to show `StuckEpisode` that it ended."""
    drawing = watts > 0
    resumed = np.diff(ts, prepend=ts[:1]) > MAX_GAP_S
    last = np.maximum.accumulate(np.where(drawing | resumed, ts, -np.inf))
    kept = ts - last <= (CLEAR_BLOCKS + 2) * BLOCK_S
    kept[:-1] |= drawing[1:]
    return kept


def detect(ts: np.ndarray, watts: np.ndarray, idle_w: float) -> tuple[np.ndarray, list[Block]]:
    heat, blocks = np.zeros(len(ts)), []
    fuse, load = VirtualFuse(), StuckLoad()
    number = None
    for i, (t, w) in enumerate(zip(ts.tolist(), watts.tolist(), strict=True)):
        heat[i] = fuse.add(t, w)
        level = load.add(t, w, idle_w)
        if number != (number := int(t // BLOCK_S)):
            blocks.append((t, level, load.highest_lately()))
    return heat, blocks


def trace(job: Job) -> Trace:
    archive = Path(job.archive)
    tables = newest_tables(archive)
    with duckdb.connect() as con:
        con.execute("SET threads=1")
        con.execute("SET enable_progress_bar=false")
        got = con.execute(
            """
            SELECT epoch(r.ts) AS ts, r.watts::DOUBLE AS watts
            FROM read_parquet(?) r JOIN read_parquet(?) a
              ON a.plug_id = r.plug_id AND r.ts >= a.assigned_from
             AND (a.assigned_until IS NULL OR r.ts < a.assigned_until)
            WHERE a.machine_id = ? AND r.ts >= ? AND r.watts IS NOT NULL
              AND r.plug_id IN (SELECT plug_id FROM read_parquet(?) WHERE machine_id = ?)
            ORDER BY 1
            """,
            [
                [str(p) for p in sorted(archive.glob("readings-*.parquet"))],
                str(tables / "assignments.parquet"),
                job.machine_id,
                job.since,
                str(tables / "assignments.parquet"),
                job.machine_id,
            ],
        ).fetchnumpy()
    ts, watts = np.asarray(got["ts"]), np.asarray(got["watts"])
    kept = worth_judging(ts, watts)
    ts, watts = ts[kept], watts[kept]
    normal = ~fault_mask(ts, job.asset_id)
    if job.fit_until is not None:
        normal &= ts < job.fit_until
    on = watts[normal & (watts > 1)]
    held = np.minimum(np.diff(ts, append=ts[-1:]), MAX_GAP_S)
    powered_s = int(held[normal & (watts > 1)].sum())
    result = Trace(job.asset_id, job.name, ts, np.zeros(len(ts)), [], None, powered_s)
    if powered_s < MIN_POWERED_S:
        return result
    result.idle_w = float(np.percentile(on, 20))
    result.fuse, result.blocks = detect(ts, watts, result.idle_w)
    return result


def fit(t: Trace, until: float | None = None) -> FuseLimits | None:
    if t.idle_w is None:
        return None
    normal = ~fault_mask(t.ts, t.asset_id)
    if until is not None:
        normal &= t.ts < until
    times = np.array([s[0] for s in t.steady])
    ok = ~fault_mask(times, t.asset_id) & ((times < until) if until is not None else True)
    levels = np.array([s[1] for s in t.steady])[ok]
    return FuseLimits(
        play_w=round(float(t.fuse[normal].max()), 1),
        margin=MARGIN,
        idle_w=round(t.idle_w, 1),
        steady_w=round(float(levels.max()), 1) if len(levels) else None,
    )


def highest(points: list[tuple[float, float]], n: int = 4) -> str:
    """The highest moments, at least half an hour apart."""
    kept: list[tuple[float, float]] = []
    for ts, level in sorted(points, key=lambda p: -p[1]):
        if all(abs(ts - k[0]) > 1800 for k in kept):
            kept.append((ts, level))
        if len(kept) == n:
            break
    return ", ".join(f"{level:.0f} W {show(ts)}" for ts, level in kept) or "none"


def fuse_alerts(times: list[float]) -> list[float]:
    episode = Episode()
    return [ts for ts in times if episode.begins(True, ts)]


def stuck_alerts(blocks: list[Block], limits: FuseLimits) -> list[float]:
    """First alerts only: not the repeats, nor the all-clears."""
    episode, began = StuckEpisode(), []
    for ts, level, lately in blocks:
        stuck = level if level is not None and is_stuck(level, limits) else None
        if episode.add(ts, stuck, lately, limits.raised_w) == "began":
            began.append(ts)
    return began


def report_fit(traces: list[Trace], out: Path | None) -> None:
    rows = []
    for t in traces:
        limits = fit(t)
        if limits is None:
            print(
                f"\n{t.name} ({t.asset_id}): {t.powered_s / 60:.0f} min powered; too little to fit"
            )
            continue
        rows.append(
            {
                "asset_id": t.asset_id,
                "play_w": limits.play_w,
                "margin": limits.margin,
                "idle_w": limits.idle_w,
                "steady_w": limits.steady_w,
            }
        )
        normal = ~fault_mask(t.ts, t.asset_id)
        # One point a minute is plenty to list, and sorting millions is not.
        minute = (t.ts[normal] // 60).astype(np.int64)
        starts = np.unique(minute, return_index=True)[1]
        peaks = np.maximum.reduceat(t.fuse[normal], starts)
        play = list(zip(t.ts[normal][starts].tolist(), peaks.tolist(), strict=True))
        steady = [
            s
            for s, bad in zip(
                t.steady, fault_mask(np.array([s[0] for s in t.steady]), t.asset_id), strict=True
            )
            if not bad
        ]
        print(
            f"\n{t.name} ({t.asset_id}): fuse {limits.limit_w:.0f} W, idle {limits.idle_w:.0f} W, "
            f"steady {'-' if limits.steady_w is None else f'{limits.steady_w:.0f} W'}"
            f"\n    hardest play: {highest(play)}\n    highest steady: {highest(steady)}"
        )
    if out is not None:
        out.write_text(json.dumps({"limits": rows}, indent=2) + "\n")
        print(f"\nWrote {len(rows)} machines to {out}. Look at the moments above before pushing.")


def tally(found: set[str], split: float) -> str:
    """Faults caught after the split, and the earlier ones the fit left out."""
    later = {f"{what} {start[5:]}" for _a, what, start, _e in FAULTS if at(start) >= split}
    early = len(FAULTS) - len(later)
    return (
        f"{len(found & later)} of {len(later)} faults after the split, "
        f"{len(found - later)} of {early} before it"
    )


def report_backtest(traces: list[Trace], split: float) -> None:
    caught: dict[str, list[tuple[str, str]]] = {"fuse": [], "stuck": []}
    others: dict[str, dict[str, list[str]]] = {"fuse": {}, "stuck": {}}
    for t in traces:
        limits = fit(t, split)
        if limits is None:
            continue
        over = t.fuse > limits.limit_w
        found = {
            "fuse": t.ts[over].tolist(),
            "stuck": [ts for ts, level in t.steady if is_stuck(level, limits)],
        }
        for kind, times in found.items():
            for asset, what, start, end in FAULTS:
                if asset != t.asset_id:
                    continue
                hit = next((ts for ts in times if at(start) <= ts <= at(end) + 30), None)
                if hit is not None:
                    caught[kind].append(
                        (f"{what} {start[5:]}", f"{(hit - at(start)) / 60:.1f} min")
                    )
            # What juice would have said, and only then without the known faults:
            # one alert covers what follows it, and a stuck load needs to be seen to end.
            said = stuck_alerts(t.blocks, limits) if kind == "stuck" else fuse_alerts(times)
            bad = fault_mask(np.array(said), t.asset_id)
            when = [ts for ts, b in zip(said, bad, strict=True) if not b and ts >= split]
            if when:
                others[kind][t.name] = [show(ts) for ts in when]
    print(f"Fitted before {show(split)}; other alerts counted from then on.")
    for kind in ("fuse", "stuck"):
        print(f"\n{kind}: {tally({what for what, _ in caught[kind]}, split)}")
        for what, delay in caught[kind]:
            print(f"    {what}: after {delay}")
        print(f"  other alerts: {sum(len(v) for v in others[kind].values())}")
        for name, when in others[kind].items():
            print(f"    {name}: {len(when)}  {', '.join(when[:12])}")
    either = {w for k in caught.values() for w, _ in k}
    missed = [f"{w} {s[5:]}" for _a, w, s, _e in FAULTS if f"{w} {s[5:]}" not in either]
    print(f"\neither: {tally(either, split)}; missed {missed}")


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawTextHelpFormatter
    )
    parser.add_argument("--archive", type=Path, default=ROOT / "data" / "archive")
    parser.add_argument("--since", default="2026-10-01", help="first day used, museum time")
    parser.add_argument("--split", default="2026-11-10", help="--backtest: fit before this day")
    parser.add_argument("--backtest", action="store_true")
    parser.add_argument("--out", type=Path)
    parser.add_argument("--jobs", type=int, default=max(1, (os.cpu_count() or 2) // 3))
    args = parser.parse_args()

    if args.since < FIRST_DAY:
        parser.error(f"--since must be {FIRST_DAY} or later: readings before it are too far apart")
    since = datetime.fromtimestamp(at(args.since), UTC).replace(tzinfo=None)
    split = at(args.split)
    tables = newest_tables(args.archive)
    machines = duckdb.execute(
        "SELECT DISTINCT m.machine_id, m.asset_id, m.name FROM read_parquet(?) m "
        "JOIN read_parquet(?) a USING (machine_id) "
        "WHERE a.assigned_until IS NULL OR a.assigned_until > ? ORDER BY m.name",
        [str(tables / "machines.parquet"), str(tables / "assignments.parquet"), since],
    ).fetchall()
    jobs = [
        Job(str(args.archive), mid, asset, name, since, split if args.backtest else None)
        for mid, asset, name in machines
    ]
    with ProcessPoolExecutor(args.jobs) as pool:
        traces = list(pool.map(trace, jobs))
    if args.backtest:
        report_backtest(traces, split)
    else:
        report_fit(traces, args.out)


if __name__ == "__main__":
    main()
