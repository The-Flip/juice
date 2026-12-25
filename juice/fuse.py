"""Two detectors of a machine drawing more than it should, on trial.

`VirtualFuse` is the slow-blow fuse the machine might have had: it heats with
the square of the load, cools with a 54 s time constant (about an MDL's), and is over
once it is hotter than hard play has ever made it. It catches what pulls hard.

`StuckLoad` finds the quiet fault: a coil held on adds a flat 40-80 W, which no
fuse that survives hard play would notice, and is what made Derby Day smoke on
2026-12-09. It looks for ~100 s of steady draw above any level the machine
normally sits at.

Both are pure -- no I/O, no clock, timestamps in seconds -- so
`scripts/fit-fuses.py` backtests the code that runs. `juice/fuse_watch.py`
feeds them the live readings and says what they find. The limits are per
machine, live in the `fuse_limits` table, and are only ever changed by a
person: a limit juice learned for itself would rise to meet a slow fault, as
Trade Winds' overload baseline did in December 2026.
"""

from __future__ import annotations

import math
from collections import deque
from dataclasses import dataclass

from juice.overload import MAX_GAP_S

# Close to a real MDL between 1.5 and 3 times its rating; slower than one beyond that.
TAU_S = 54.0

# The least a fuse's limit may be: a machine that idles at 3 W would otherwise
# open on any lamp.
MIN_LIMIT_W = 40.0

# Steadiness is judged over this many blocks in a row, each summarised by its
# percentiles so that a solenoid firing once does not make it unsteady.
BLOCK_S = 20
BLOCKS = 5
MIN_BLOCK_READINGS = 12
MAX_SPREAD = 0.15
MAX_RISE = 1.02

# A steady load counts only this far above idle, and above the highest level
# the machine normally sits at.
IDLE_FACTOR = 1.5
IDLE_MARGIN_W = 25.0
STEADY_FACTOR = 1.08

# One alert an episode; an episode is over after this long without the fault.
REARM_S = 1800.0


@dataclass(frozen=True, slots=True)
class FuseLimits:
    """What is normal for one machine."""

    play_w: float  # the hottest normal play has made the fuse
    margin: float
    idle_w: float
    steady_w: float | None  # the highest level it normally sits at; None if only idle

    @property
    def limit_w(self) -> float:
        return max(MIN_LIMIT_W, self.play_w * self.margin)


class VirtualFuse:
    """The heat in a fuse, as the constant load that would keep it there."""

    def __init__(self) -> None:
        self._heat = 0.0
        self._ts: float | None = None

    def add(self, ts: float, watts: float) -> float:
        """Take a reading and return the fuse's level in watts.

        A hole wider than the live path's bound counts as cooling: nobody knows
        what was drawn, and missing data must not open a fuse.
        """
        if self._ts is None:
            self._ts = ts
            return 0.0
        dt = ts - self._ts
        if dt > 0:
            keep = math.exp(-dt / TAU_S)
            self._heat *= keep
            if dt <= MAX_GAP_S:
                self._heat += watts * watts * (1.0 - keep)
            self._ts = ts
        return math.sqrt(self._heat)


@dataclass(frozen=True, slots=True)
class _Block:
    number: int
    low: float
    median: float
    high: float


class StuckLoad:
    """Whether the machine has been drawing the same raised load for a while."""

    def __init__(self) -> None:
        self._number: int | None = None
        self._readings: list[float] = []
        self._blocks: deque[_Block] = deque(maxlen=BLOCKS)

    def add(self, ts: float, watts: float, idle_w: float) -> float | None:
        """Take a reading. The steady level in watts, when this reading closes a
        block that ends a steady stretch above idle; otherwise None."""
        number = int(ts // BLOCK_S)
        level = None
        if self._number is not None and number != self._number:
            self._close()
            # After a hole, the blocks before it say nothing about now.
            if number == self._number + 1:
                level = self._level(idle_w)
        self._number = number
        self._readings.append(watts)
        return level

    def _close(self) -> None:
        readings, self._readings = sorted(self._readings), []
        assert self._number is not None
        if len(readings) < MIN_BLOCK_READINGS or (
            self._blocks and self._number != self._blocks[-1].number + 1
        ):
            self._blocks.clear()
        if len(readings) >= MIN_BLOCK_READINGS:
            last = len(readings) - 1
            self._blocks.append(
                _Block(
                    self._number,
                    readings[round(last * 0.1)],
                    readings[round(last * 0.5)],
                    readings[round(last * 0.9)],
                )
            )

    def _level(self, idle_w: float) -> float | None:
        blocks = self._blocks
        if len(blocks) < BLOCKS:
            return None
        medians = [b.median for b in blocks]
        if min(medians) <= max(IDLE_FACTOR * idle_w, idle_w + IDLE_MARGIN_W):
            return None
        mean = sum(medians) / BLOCKS
        if max(b.high for b in blocks) - min(b.low for b in blocks) > MAX_SPREAD * mean:
            return None
        if max(medians) > MAX_RISE * medians[0]:
            return None
        return mean


def is_stuck(level: float, limits: FuseLimits) -> bool:
    """Whether a steady level is one this machine does not normally sit at."""
    return limits.steady_w is None or level > STEADY_FACTOR * limits.steady_w


class Episode:
    """Turns "it is happening" on every reading into one alert."""

    def __init__(self) -> None:
        self._last: float | None = None

    def begins(self, active: bool, ts: float) -> bool:
        if not active:
            return False
        new = self._last is None or ts - self._last > REARM_S
        self._last = ts
        return new
