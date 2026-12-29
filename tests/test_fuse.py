"""The virtual fuse and the stuck-load detector (juice/fuse.py), on the shapes
of the faults they were built from: seconds and watts in, a verdict out."""

from __future__ import annotations

import math

import pytest

from juice.fuse import (
    MIN_LIMIT_W,
    REARM_S,
    REPEAT_S,
    Episode,
    FuseLimits,
    StuckEpisode,
    StuckLoad,
    VirtualFuse,
    is_stuck,
)

DERBY = FuseLimits(play_w=180.0, margin=1.15, idle_w=44.0, steady_w=None)


def heat(fuse: VirtualFuse, watts, start: float = 0.0, step: float = 1.0) -> list[float]:
    return [fuse.add(start + i * step, w) for i, w in enumerate(watts)]


def first_over(levels: list[float], limit: float) -> int | None:
    return next((i for i, level in enumerate(levels) if level > limit), None)


def stuck_at(watts, limits: FuseLimits, start: float = 0.0) -> float | None:
    """When the detector first says so, in seconds."""
    load = StuckLoad()
    for i, w in enumerate(watts):
        level = load.add(start + i, w, limits.idle_w)
        if level is not None and is_stuck(level, limits):
            return i
    return None


class TestLimits:
    def test_the_limit_is_play_times_margin(self) -> None:
        assert FuseLimits(100.0, 1.15, 40.0, None).limit_w == pytest.approx(115.0)

    def test_a_machine_that_draws_almost_nothing_still_gets_a_usable_limit(self) -> None:
        assert FuseLimits(5.0, 1.15, 3.0, None).limit_w == MIN_LIMIT_W


class TestVirtualFuse:
    def test_settles_at_a_constant_load(self) -> None:
        assert heat(VirtualFuse(), [100.0] * 600)[-1] == pytest.approx(100.0, rel=0.01)

    def test_twice_the_rating_opens_in_the_time_an_mdl_would(self) -> None:
        """An MDL rated R carries 1.4 R for good; at 2 R it opens in ~36 s."""
        opened = first_over(heat(VirtualFuse(), [200.0] * 300), 140.0)
        assert opened == pytest.approx(36, abs=2)

    def test_hard_play_spikes_do_not_open_it(self) -> None:
        play = [500.0 if i % 20 == 0 else 60.0 for i in range(1800)]
        assert first_over(heat(VirtualFuse(), play), 180.0) is None

    def test_power_on_inrush_does_not_open_it(self) -> None:
        assert first_over(heat(VirtualFuse(), [700.0, 400.0] + [150.0] * 300), 200.0) is None

    def test_lightning_opens_it_in_seconds(self) -> None:
        limits = FuseLimits(5.0, 1.15, 3.0, None)
        levels = heat(VirtualFuse(), [3.3] * 60 + [140.0] * 60)
        assert first_over(levels, limits.limit_w) in range(60, 70)

    def test_a_hole_cools_it_however_hot_the_next_reading(self) -> None:
        fuse = VirtualFuse()
        before = heat(fuse, [200.0] * 300)[-1]
        after = fuse.add(300 + 54, 400.0)
        assert after < before * math.exp(-0.45)

    def test_the_cadence_does_not_matter(self) -> None:
        slow = heat(VirtualFuse(), [150.0] * 21, step=5.0)[-1]
        fast = heat(VirtualFuse(), [150.0] * 401, step=0.25)[-1]
        assert slow == pytest.approx(fast, rel=0.01)

    def test_a_clock_that_steps_back_is_ignored(self) -> None:
        fuse = VirtualFuse()
        before = heat(fuse, [100.0] * 60)[-1]
        assert fuse.add(10.0, 500.0) == before


class TestStuckLoad:
    def test_derby_days_smoke_is_caught_within_two_minutes(self) -> None:
        plateau = [88.0 - 5.0 * i / 1600 for i in range(1600)]
        at = stuck_at([47.0] * 300 + plateau, DERBY)
        assert at is not None and at - 300 <= 121

    def test_it_need_not_sag(self) -> None:
        assert stuck_at([47.0] * 300 + [86.0] * 300, DERBY) is not None

    def test_play_is_not_steady(self) -> None:
        play = [90.0 + 60.0 * (i % 7 == 0) + 25.0 * (i % 3 == 0) for i in range(1800)]
        assert stuck_at(play, DERBY) is None

    def test_a_level_the_machine_normally_sits_at_is_not_stuck(self) -> None:
        """Stock Car waits mid-game at 110 W for hours, idling at 72 W."""
        normal = FuseLimits(200.0, 1.15, 72.0, 113.0)
        assert stuck_at([110.0] * 1200, normal) is None
        assert stuck_at([130.0] * 1200, normal) is not None

    def test_idling_is_not_stuck(self) -> None:
        assert stuck_at([44.0] * 1200, DERBY) is None
        assert stuck_at([64.0] * 1200, DERBY) is None

    def test_a_climbing_load_is_not_steady(self) -> None:
        assert stuck_at([100.0 + i * 0.1 for i in range(600)], DERBY) is None

    def test_a_single_solenoid_does_not_hide_it(self) -> None:
        watts = [47.0] * 300 + [86.0 + 200.0 * (i % 40 == 0) for i in range(300)]
        assert stuck_at(watts, DERBY) is not None

    def test_a_minute_is_too_short(self) -> None:
        assert stuck_at([47.0] * 300 + [88.0] * 70 + [47.0] * 300, DERBY) is None

    def test_a_hole_starts_it_over(self) -> None:
        load = StuckLoad()
        ts = [float(i) for i in range(80)] + [float(i) for i in range(110, 190)]
        assert all(load.add(t, 88.0, 44.0) is None for t in ts)

    def test_the_reading_after_a_hole_does_not_judge_what_came_before(self) -> None:
        load = StuckLoad()
        for t in range(100):
            assert load.add(float(t), 88.0, 44.0) is None
        assert load.add(4000.0, 0.0, 44.0) is None


class TestEpisode:
    def test_one_alert_an_episode(self) -> None:
        episode = Episode()
        assert episode.begins(True, 0.0)
        assert not any(episode.begins(True, float(t)) for t in range(1, 7200, 60))

    def test_flickering_is_one_episode(self) -> None:
        episode = Episode()
        assert episode.begins(True, 0.0)
        assert not episode.begins(False, 60.0)
        assert not episode.begins(True, REARM_S - 1)

    def test_it_rearms_after_a_quiet_half_hour(self) -> None:
        episode = Episode()
        assert episode.begins(True, 0.0)
        assert not episode.begins(False, 60.0)
        assert episode.begins(True, REARM_S + 1)


def news(watts, limits: FuseLimits = DERBY) -> list[tuple[int, str]]:
    """What a stuck load's episode says about a trace, and when."""
    load, episode, said = StuckLoad(), StuckEpisode(), []
    for i, w in enumerate(watts):
        level = load.add(float(i), w, limits.idle_w)
        if level is not None and not is_stuck(level, limits):
            level = None
        if what := episode.add(float(i), level, load.highest_lately(), limits.raised_w):
            said.append((i, what))
    return said


class TestStuckEpisode:
    def test_said_again_while_it_lasts_and_once_when_it_is_over(self) -> None:
        said = news([88.0] * 1500 + [47.0] * 600)
        assert [what for _, what in said] == ["began", "still", "still", "cleared"]
        assert said[1][0] - said[0][0] == REPEAT_S
        assert 40 <= said[-1][0] - 1500 <= 80

    def test_a_coil_sagging_below_the_line_as_it_heats_is_not_over(self) -> None:
        """DERBY's line is 69 W."""
        assert DERBY.raised_w == 69.0
        assert news([72.0] * 300 + [68.0] * 600) == [(100, "began")]

    def test_a_brief_dip_is_not_over(self) -> None:
        assert news([88.0] * 300 + [36.0] * 30 + [88.0] * 200) == [(100, "began")]

    def test_play_after_the_coil_lets_go_does_not_hide_that_it_did(self) -> None:
        play = [300.0 if i % 7 == 0 else 50.0 for i in range(300)]
        assert [what for _, what in news([88.0] * 300 + play)] == ["began", "cleared"]

    def test_a_load_that_stays_raised_but_unsteady_says_nothing(self) -> None:
        assert news([88.0] * 300 + [80.0, 160.0] * 900) == [(100, "began")]

    def test_stuck_again_after_it_was_over_is_a_new_alert(self) -> None:
        said = news([88.0] * 300 + [47.0] * 120 + [88.0] * 300)
        assert [what for _, what in said] == ["began", "cleared", "began"]

    def test_missing_readings_are_not_taken_for_over(self) -> None:
        load, episode = StuckLoad(), StuckEpisode()
        for t in [*range(300), *range(4000, 4030)]:
            level = load.add(float(t), 88.0 if t < 300 else 47.0, DERBY.idle_w)
            assert episode.add(float(t), level, load.highest_lately(), DERBY.raised_w) != "cleared"

    def test_quiet_from_before_a_hole_does_not_clear_a_load_that_is_back(self) -> None:
        load, episode = StuckLoad(), StuckEpisode()
        for t in [*range(360), *range(4000, 4010)]:
            level = load.add(float(t), 47.0 if 300 <= t < 360 else 88.0, DERBY.idle_w)
            assert episode.add(float(t), level, load.highest_lately(), DERBY.raised_w) != "cleared"

    def test_the_line_is_above_the_level_a_machine_normally_sits_at(self) -> None:
        assert FuseLimits(180.0, 1.15, 44.0, 100.0).raised_w == pytest.approx(108.0)
