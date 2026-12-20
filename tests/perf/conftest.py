from __future__ import annotations

import os
from pathlib import Path

import pytest

from tests.perf import dataset

# (what, seconds, the most it may take), for the table after the timed tests.
_timings: list[tuple[str, float, float]] = []


@pytest.fixture(scope="session")
def spread_db(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """90 days of readings, thinned. Tests may add to it but not prune it."""
    path = tmp_path_factory.mktemp("perf") / "spread.duckdb"
    dataset.build(str(path), dataset.SPREAD)
    return path


@pytest.fixture(scope="session")
def dense_db(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """PERF_ROWS readings at 1 Hz."""
    path = tmp_path_factory.mktemp("perf") / "dense.duckdb"
    dataset.build(str(path), dataset.dense(int(os.environ.get("PERF_ROWS", 60_000_000))))
    return path


class Budget:
    """Records every timing, then fails on those over budget, so one slow step
    doesn't hide the others."""

    def __init__(self) -> None:
        self._over: list[str] = []

    def check(self, what: str, seconds: float, most: float) -> None:
        _timings.append((what, seconds, most))
        if seconds > most:
            self._over.append(f"{what}: {seconds:.2f}s, over its {most:g}s")


@pytest.fixture
def budget():
    b = Budget()
    yield b
    assert not b._over, "; ".join(b._over)


def pytest_terminal_summary(terminalreporter) -> None:
    if not _timings:
        return
    terminalreporter.section("timings")
    for what, seconds, most in _timings:
        over = "  OVER" if seconds > most else ""
        terminalreporter.write_line(f"{what:44}{seconds:8.2f}s  of {most:g}s{over}")
