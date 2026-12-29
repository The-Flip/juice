"""The backtest counts the alerts juice would send (scripts/fit-fuses.py)."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import numpy as np

from juice.fuse import FuseLimits

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "fit-fuses.py"
spec = importlib.util.spec_from_file_location("fit_fuses", SCRIPT)
assert spec is not None and spec.loader is not None
fit_fuses = importlib.util.module_from_spec(spec)
sys.modules["fit_fuses"] = fit_fuses
spec.loader.exec_module(fit_fuses)

LIMITS = FuseLimits(play_w=134.0, margin=1.15, idle_w=44.0, steady_w=None)


def stuck_alerts(watts: list[float]) -> list[float]:
    ts, w = np.arange(len(watts), dtype=float), np.array(watts)
    kept = fit_fuses.worth_judging(ts, w)
    _fuse, blocks = fit_fuses.detect(ts[kept], w[kept], LIMITS.idle_w)
    return fit_fuses.stuck_alerts(blocks, LIMITS)


def test_a_load_that_lasts_is_one_alert() -> None:
    assert stuck_alerts([88.0] * 3000) == [100.0]


def test_stuck_again_after_it_cleared_is_another() -> None:
    assert stuck_alerts([88.0] * 300 + [47.0] * 120 + [88.0] * 300) == [100.0, 520.0]


def test_being_turned_off_clears_it() -> None:
    assert stuck_alerts([88.0] * 300 + [0.0] * 5000 + [88.0] * 300) == [100.0, 5400.0]


def test_off_after_a_hole_clears_it() -> None:
    """Readings that stop while it is stuck, and resume with the machine off."""
    ts = np.concatenate([np.arange(5000.0, 5300), np.arange(5500.0, 8300)])
    w = np.where((ts < 5300) | (ts >= 8000), 88.0, 0.0)
    kept = fit_fuses.worth_judging(ts, w)
    _fuse, blocks = fit_fuses.detect(ts[kept], w[kept], LIMITS.idle_w)
    assert fit_fuses.stuck_alerts(blocks, LIMITS) == [5100.0, 8100.0]


def test_hours_of_nothing_are_not_judged() -> None:
    watts = np.array([88.0] * 10 + [0.0] * 5000 + [88.0])
    kept = fit_fuses.worth_judging(np.arange(5011.0), watts)
    assert kept.sum() < 150
    assert kept[-2]  # the zero a load rises from is part of it


def test_a_fuse_alert_in_a_known_fault_silences_its_tail_as_live_does(capsys) -> None:
    _asset, _what, _start, end = next(f for f in fit_fuses.FAULTS if f[0] == "M0005")
    split = fit_fuses.at("2026-10-01")
    over = fit_fuses.at(end) + np.array([-10.0, fit_fuses.PAD_AFTER_S + 60.0])
    before = split - 1000.0
    trace = fit_fuses.Trace(
        "M0005",
        "Derby Day",
        np.array([before, *over]),
        np.array([100.0, 300.0, 300.0]),
        [],
        44.0,
        0,
    )
    fit_fuses.report_backtest([trace], split)
    assert "other alerts: 1" not in capsys.readouterr().out
