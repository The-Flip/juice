"""Detect what a pinball machine is doing, from power readings.

`Activity` is what a *drawing* machine is doing:
  ATTRACT   — on, running attract mode (this is the one that is actually idle)
  PLAYING   — active game, solenoids firing
  ABANDONED — game started but the player walked away (ultra-stable power)

A machine that isn't drawing has **no activity**: `classify` yields `None`, not
an activity called OFF. Reachability is likewise not an activity — the server
used to inject an OFFLINE member here at the presentation layer, conflating "we
don't know" with "we classified it". See status_vocabulary.md §3.
"""

from __future__ import annotations

import math
from collections import deque
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import Enum

# Below this many watts a reading counts as no draw — the machine is off,
# unplugged, or faulted, regardless of the outlet relay. Shared by the state
# classifier and the server's power-status derivation. Set low (2W) because some
# machines (e.g. Lightning) idle in attract at ~3.5W; relay-off reads a hard 0W,
# so this only promotes genuinely-drawing low-power readings to "on".
OFF_WATTS = 2.0


class Activity(Enum):
    ATTRACT = "attract"
    PLAYING = "playing"
    ABANDONED = "abandoned"


@dataclass(frozen=True)
class Calibration:
    """Per-machine thresholds derived from observed power signatures."""

    idle_max_rsd: float | None  # Max RSD% for ABANDONED. None = ABANDONED impossible.
    play_min_rsd: float  # Min RSD% for PLAYING.


DEFAULT_CALIBRATION = Calibration(idle_max_rsd=None, play_min_rsd=10.0)

# Fallback for a machine with no usable calibration (auto_calibrate raised — its
# attract and play signatures are indistinguishable, e.g. Lightning or a video
# game). play_min_rsd=inf means classify never returns PLAYING and idle_max_rsd=None
# means never IDLE, so a drawing machine reads ATTRACT ("on"/blue) rather than an
# unclassified gray — "on" being all we can honestly assert without a calibration.
UNCALIBRATED_CALIBRATION = Calibration(idle_max_rsd=None, play_min_rsd=math.inf)


# v1's JSON exposes the pre-rename tokens (and calls "no activity" OFF). The old
# UI and its six render sites still read them, so every v1 call site projects
# through this table rather than emitting Activity.value directly. Delete it with
# the v1 routes.
LEGACY_STATE_TOKEN: dict[Activity | None, str] = {
    None: "OFF",
    Activity.ATTRACT: "ATTRACT",
    Activity.PLAYING: "PLAYING",
    Activity.ABANDONED: "IDLE",
}


class CalibrationError(Exception):
    """Raised when auto-calibration cannot derive valid thresholds."""


def _despike(
    watts: Sequence[float | None], half: int = 5, threshold: float = 0.25
) -> list[float | None]:
    """Replace brief downward power dips with the local median.

    For each non-zero reading, if it falls more than *threshold* (fractionally)
    below the median of a surrounding window (2*half+1 readings), replace it
    with that median.  This removes isolated power dips (e.g. Blackout's
    periodic attract-mode glitch) without suppressing the upward solenoid
    spikes that characterise real gameplay.

    `None` means *unmeasured*, not zero: it is carried through untouched and
    left out of its neighbours' windows. Substituting the local median would
    invent a reading the hardware never reported, and treating it as 0 would
    stage a power-loss event that never happened.
    """
    result: list[float | None] = list(watts)
    for i in range(len(watts)):
        value = watts[i]
        if value is None or value <= 0:
            continue
        lo = max(0, i - half)
        hi = min(len(watts), i + half + 1)
        neighbors = sorted(w for w in watts[lo:hi] if w is not None and w > 0)
        if not neighbors:
            continue
        med = neighbors[len(neighbors) // 2]
        # Only despike when the upper half of the window is stable.
        # During gameplay the upper readings are spread out; during attract
        # with a dip they stay tight (the dip only affects the lower tail).
        upper = [v for v in neighbors if v >= med]
        if med > 0 and len(upper) >= 2:
            upper_spread = (upper[-1] - upper[0]) / med  # already sorted
            if upper_spread < 0.10 and (med - value) / med > threshold:
                result[i] = med
    return result


def _rolling_ma_sd(
    watts: Sequence[float | None],
    window: int,
    times: Sequence[datetime] | None = None,
    horizon: timedelta | None = None,
) -> list[tuple[float, float, int]]:
    """Compute rolling mean, std dev, and buffer size, skipping zero-watt readings.

    An unmeasured reading (`None`) contributes nothing to the window, the same
    as a zero, but still gets a row in the result so the output stays aligned
    with the input.

    With `times` and `horizon`, a reading older than `horizon` leaves the
    window too: the floor's buffer holds an hour, and a classification of
    hours at once has to forget what the floor forgot.
    """
    result: list[tuple[float, float, int]] = []
    buf: deque[tuple[datetime | None, float]] = deque()
    total = 0.0
    total_sq = 0.0
    for i, w in enumerate(watts):
        at = times[i] if times is not None else None
        if at is not None and horizon is not None:
            while buf and (seen := buf[0][0]) is not None and at - seen > horizon:
                old = buf.popleft()[1]
                total -= old
                total_sq -= old * old
            if not buf:
                total = total_sq = 0.0  # no drift from a long run of sums
        if w is not None and w > 0:
            buf.append((at, w))
            total += w
            total_sq += w * w
            if len(buf) > window:
                old = buf.popleft()[1]
                total -= old
                total_sq -= old * old
        n = len(buf)
        if n > 0:
            mean = total / n
            variance = max(0.0, total_sq / n - mean * mean)
            result.append((mean, math.sqrt(variance), n))
        else:
            result.append((0.0, 0.0, 0))
    return result


def classify(
    watts: Sequence[float | None],
    calibration: Calibration,
    window: int = 30,
    *,
    times: Sequence[datetime] | None = None,
    horizon: timedelta | None = None,
) -> list[Activity | None]:
    """Classify each reading into an activity, or None where we cannot say.

    A `None` reading is *unmeasured* -- a meterless plug, or an outlet whose
    meter read failed while the rest of its sweep succeeded -- and classifies
    as `None`, the same "we cannot say" the vocabulary uses for a machine that
    is not drawing (`status_vocabulary.md` §3). It is not a zero.

    `times` and `horizon` bound how far back the window remembers (see
    `_rolling_ma_sd`); the live floor needs neither, its buffer being the bound.
    """
    watts = _despike(watts)
    stats = _rolling_ma_sd(watts, window, times, horizon)
    states: list[Activity | None] = []
    for w, (mean, sd, buf_size) in zip(watts, stats, strict=False):
        # Check the raw watt value first — a reading below OFF_WATTS has no
        # activity regardless of what the rolling window says, and an
        # unmeasured one supports no claim about activity at all.
        if w is None or w < OFF_WATTS:
            states.append(None)
        else:
            rsd = (sd / mean) * 100 if mean > 0 else 0.0
            # Only classify as ABANDONED once the buffer is full — partial
            # windows have artificially low RSD.
            if (
                calibration.idle_max_rsd is not None
                and rsd < calibration.idle_max_rsd
                and buf_size >= min(window, 10)
            ):
                states.append(Activity.ABANDONED)
            elif rsd > calibration.play_min_rsd:
                states.append(Activity.PLAYING)
            else:
                states.append(Activity.ATTRACT)
    return states


def _tail_for_classification(watts: Sequence[float | None], window: int = 30, half: int = 5) -> int:
    """How many trailing samples decide the last sample's classification.

    The last verdict depends on the last `window` despiked non-zero values
    (`_rolling_ma_sd` skips zeros and `None`), and each despiked value reads
    raw neighbours within `half` of it. Despiking never turns a non-zero into
    a zero or back, so which samples are "non-zero" can be counted on the raw
    series. Walk back past `window` of them, then `half` more for the context
    of the earliest, and everything before that cannot reach the answer.
    """
    n = len(watts)
    seen = 0
    i = n
    while i > 0 and seen < window:
        i -= 1
        w = watts[i]
        if w is not None and w > 0:
            seen += 1
    return n - max(0, i - half)


def classify_last(
    watts: Sequence[float | None],
    calibration: Calibration,
    window: int = 30,
) -> Activity | None:
    """`classify(watts, calibration, window)[-1]`, without the walk.

    The live tick asks this once per machine per second, and classifying a
    full hour's buffer for a single answer was ~210 ms across the floor --
    enough that the tap-driven tick was published on every other frame.
    Equal to the full classification's last element by construction (see
    `_tail_for_classification`), up to the floating-point rounding of the
    running sums in `_rolling_ma_sd` -- a threshold would have to sit within
    an ulp of the series' RSD to tell them apart. `None` for an empty series.
    """
    if not watts:
        return None
    last = watts[-1]
    if last is None or last <= 0:
        # `classify` answers None for these before it looks at the window
        # (`_despike` leaves them alone, so nothing can lift them), and walking
        # back through a long OFF stretch to find thirty samples that then go
        # unused would cost the whole buffer once a second. A small positive
        # reading is *not* short-circuited: a dip beside a drawing neighbour
        # is despiked up to the median, and only the walk can tell.
        return None
    tail = _tail_for_classification(watts, window)
    return classify(watts[-tail:], calibration, window)[-1]


def auto_calibrate(watts: Sequence[float | None], window: int = 30) -> Calibration:
    """Derive calibration thresholds from ~1 hour of power data.

    Expects the data to contain at least 1 minute each of attract and play.
    Returns a Calibration with derived idle_max_rsd and play_min_rsd.
    Raises CalibrationError if the data is insufficient or ambiguous.

    Algorithm: builds a 1%-wide histogram of rolling RSD values, smooths it,
    finds the ATTRACT peak, then locates the valley (trough) between ATTRACT
    and PLAYING by scanning right for the first increase after a decrease.
    IDLE is detected by scanning left from the peak for a similar trough
    above a low-RSD cluster.
    """
    watts = _despike(watts)
    # Filter OFF readings. An unmeasured one is not an OFF one -- it is no
    # evidence either way, so it is dropped rather than counted as a zero.
    on_watts = [w for w in watts if w is not None and w >= OFF_WATTS]
    if len(on_watts) < 60:
        raise CalibrationError(f"Not enough non-OFF readings (need 60, got {len(on_watts)})")

    # Compute rolling RSD for each point
    stats = _rolling_ma_sd(on_watts, window)
    rsds: list[float] = []
    for mean, sd, buf_size in stats:
        if buf_size >= 10 and mean > 0:
            rsds.append((sd / mean) * 100)

    if len(rsds) < 60:
        raise CalibrationError(f"Not enough valid RSD samples (need 60, got {len(rsds)})")

    # Build histogram with 1% bins
    bin_w = 1.0
    n_bins = int(max(rsds) / bin_w) + 1
    counts = [0] * n_bins
    for r in rsds:
        counts[min(int(r / bin_w), n_bins - 1)] += 1

    # Smooth with 3-bin moving average
    sm = [0.0] * n_bins
    for i in range(n_bins):
        lo, hi = max(0, i - 1), min(n_bins - 1, i + 1)
        sm[i] = sum(counts[lo : hi + 1]) / (hi - lo + 1)

    # Find primary peak (ATTRACT mode — the densest RSD region)
    peak_idx = max(range(n_bins), key=lambda i: sm[i])
    peak_count = sm[peak_idx]

    # ATTRACT/PLAYING boundary: scan right from peak, find the first trough
    # (smoothed count increases after having dropped below 50% of peak)
    valley_idx: int | None = None
    for i in range(peak_idx + 1, n_bins - 1):
        if sm[i + 1] > sm[i] and sm[i] < peak_count * 0.5:
            valley_idx = i
            break
    # Fallback: first bin below 15% of peak
    if valley_idx is None:
        for i in range(peak_idx + 1, n_bins):
            if sm[i] < peak_count * 0.15:
                valley_idx = i
                break

    if valley_idx is None:
        raise CalibrationError("No clear separation between attract and playing")

    play_min_rsd = valley_idx * bin_w

    # Verify enough playing readings exist beyond the valley
    playing_count = sum(counts[valley_idx:])
    if playing_count < 30:
        raise CalibrationError(f"Too few playing readings ({playing_count}, need 30)")

    # Phase 2: IDLE detection on attract+idle subset only.
    # Filtering out playing readings makes the idle cluster visible even when
    # it's a small fraction of total readings.
    idle_max_rsd: float | None = None
    attract_idle_rsds = [r for r in rsds if r < play_min_rsd]

    if len(attract_idle_rsds) >= 30:
        ai_bin_w = 0.5
        ai_n_bins = int(max(attract_idle_rsds) / ai_bin_w) + 1
        ai_counts = [0] * ai_n_bins
        for r in attract_idle_rsds:
            ai_counts[min(int(r / ai_bin_w), ai_n_bins - 1)] += 1

        ai_sm = [0.0] * ai_n_bins
        for i in range(ai_n_bins):
            lo, hi = max(0, i - 1), min(ai_n_bins - 1, i + 1)
            ai_sm[i] = sum(ai_counts[lo : hi + 1]) / (hi - lo + 1)

        ai_peak_idx = max(range(ai_n_bins), key=lambda i: ai_sm[i])
        ai_peak_count = ai_sm[ai_peak_idx]

        if ai_peak_idx > 2:
            for i in range(ai_peak_idx - 1, 0, -1):
                if ai_sm[i - 1] > ai_sm[i] and ai_sm[i] < ai_peak_count * 0.5:
                    idle_boundary = (i + 1) * ai_bin_w
                    idle_count = sum(ai_counts[: i + 1])
                    if idle_boundary <= 5.0 and idle_count >= 10:
                        idle_max_rsd = idle_boundary
                    break

    return Calibration(idle_max_rsd=idle_max_rsd, play_min_rsd=play_min_rsd)
