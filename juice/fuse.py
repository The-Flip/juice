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
from typing import Literal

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

# A stuck load is said again this often while it lasts.
REPEAT_S = 600.0

# It is over once this many blocks in a row are down at a level the machine is
# used to, and well below the fault: a held coil sags as it heats, and saying
# "over" about one that is still held is the worst mistake to make here.
CLEAR_BLOCKS = 3
CLEAR_DROP = 0.85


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

    @property
    def raised_w(self) -> float:
        """The least a steady load must be to be one this machine does not sit at."""
        raised = _above_idle(self.idle_w)
        return raised if self.steady_w is None else max(raised, STEADY_FACTOR * self.steady_w)


def _above_idle(idle_w: float) -> float:
    return max(IDLE_FACTOR * idle_w, idle_w + IDLE_MARGIN_W)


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

    def highest_lately(self) -> float | None:
        """The highest of the last CLEAR_BLOCKS blocks' medians, so that one coil
        firing does not count; None without that many in a row up to now."""
        if len(self._blocks) < CLEAR_BLOCKS:
            return None
        assert self._number is not None
        if self._blocks[-1].number != self._number - 1:
            return None  # there was a hole: they say nothing about now
        return max(b.median for b in list(self._blocks)[-CLEAR_BLOCKS:])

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
        if min(medians) <= _above_idle(idle_w):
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


StuckNews = Literal["began", "still", "cleared"]


class StuckEpisode:
    """What to say about a stuck load, and when: once as it begins, again every
    REPEAT_S while it lasts, and once when it is over.

    Between "steady and raised" and "over" it says nothing: somebody may be
    playing the machine with the coil still held.
    """

    def __init__(self) -> None:
        self.began_at: float | None = None  # None when nothing is stuck
        self._said_at = 0.0
        self._level = 0.0

    def add(
        self, ts: float, stuck_w: float | None, lately_w: float | None, raised_w: float
    ) -> StuckNews | None:
        """`stuck_w` is the stuck level when a reading has just shown one, and
        `lately_w` is `StuckLoad.highest_lately`."""
        if stuck_w is not None:
            self._level = stuck_w
            if self.began_at is None:
                self.began_at = self._said_at = ts
                return "began"
            if ts - self._said_at >= REPEAT_S:
                self._said_at = ts
                return "still"
        elif (
            self.began_at is not None
            and lately_w is not None
            and lately_w <= min(raised_w, CLEAR_DROP * self._level)
        ):
            self.began_at = None
            return "cleared"
        return None
