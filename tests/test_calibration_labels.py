"""Labelled calibration data (`juice/calibration_labels.py`, docs/app-v2/calibration.md).

Someone tells juice "this game is in attract / being played / abandoned, from
now", and juice keeps the readings that covered. A session is open until it is
stopped (kept), switched (kept, and the next one opened), cancelled
(discarded), or forgotten (discarded after an hour). Kept segments' readings
are copied out of `readings`, which is pruned, once the readings have caught up
with the segment's end.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from juice import calibration_labels as labels
from juice.floor_state import FloorState
from juice.store import Store

T0 = datetime(2026, 12, 7, 18, 0, tzinfo=UTC)
DEV = "DEVICE_A"


@pytest.fixture
def store():
    with Store(":memory:") as s:
        plug_id = s.ensure_plug(DEV, DEV + "00", "Godzilla - M0001")
        assert plug_id == 1
        s.ensure_plug(DEV, DEV + "01", "Unused")
        s.ensure_machine("M0001", "Godzilla")
        yield s


@pytest.fixture
def state() -> FloorState:
    state = FloorState()
    state.assignments[1] = ("Godzilla", "M0001", 2021)
    state.plug_has_emeter[1] = True
    return state


def _start(state, store, label: str, at: datetime) -> bool:
    return labels.start(
        state, store, asset_id="M0001", plug_id=1, name="Godzilla", label=label,
        actor="dev@localhost", now=at,
    )  # fmt: skip


def _readings(store: Store, start: datetime, seconds: int, watts: float = 180.0) -> None:
    """One reading a second, as tap sends them, stored naive UTC."""
    store.insert_readings(
        [
            ((start + timedelta(seconds=i)).replace(tzinfo=None), 1, watts, 120.0, 1.5, 1.0)
            for i in range(seconds)
        ]
    )


def _seconds(store: Store) -> dict[str, int]:
    return labels.seconds_by_machine(store).get("M0001", labels.no_seconds())


class TestSessions:
    def test_start_opens_a_session_with_who_and_when(self, state, store) -> None:
        assert _start(state, store, "attract", T0)

        session = labels.open_session(store, "M0001")
        assert session is not None
        assert (session.label, session.started_at, session.started_by) == (
            "attract",
            T0,
            "dev@localhost",
        )

    def test_switching_keeps_the_first_and_opens_the_next_at_the_same_moment(
        self, state, store
    ) -> None:
        _start(state, store, "attract", T0)
        _start(state, store, "playing", T0 + timedelta(minutes=5))

        first, second = sorted(labels.segments(store, "M0001"), key=lambda s: s.started_at)
        assert (first.label, first.ended_at, first.discarded) == (
            "attract",
            T0 + timedelta(minutes=5),
            None,
        )
        assert (second.label, second.started_at, second.ended_at) == (
            "playing",
            T0 + timedelta(minutes=5),
            None,
        )
        assert labels.open_session(store, "M0001").label == "playing"

    def test_starting_the_label_already_running_changes_nothing(self, state, store) -> None:
        _start(state, store, "attract", T0)
        assert not _start(state, store, "attract", T0 + timedelta(minutes=1))

        assert len(labels.segments(store, "M0001")) == 1
        assert labels.open_session(store, "M0001").started_at == T0

    def test_an_unknown_label_is_refused(self, state, store) -> None:
        with pytest.raises(ValueError):
            _start(state, store, "idle", T0)

    def test_stop_keeps_and_counts_the_wall_clock_until_the_readings_are_copied(
        self, state, store
    ) -> None:
        _start(state, store, "playing", T0)
        assert labels.stop(state, store, asset_id="M0001", now=T0 + timedelta(seconds=90))

        assert labels.open_session(store, "M0001") is None
        assert _seconds(store) == {"attract": 0, "playing": 90, "abandoned": 0}
        (segment,) = labels.segments(store, "M0001")
        assert (segment.seconds, segment.measured) == (90, False)

    def test_cancel_discards_and_counts_for_nothing(self, state, store) -> None:
        _start(state, store, "playing", T0)
        assert labels.cancel(state, store, asset_id="M0001", now=T0 + timedelta(minutes=3))

        assert labels.open_session(store, "M0001") is None
        assert _seconds(store) == labels.no_seconds()
        (segment,) = labels.segments(store, "M0001")
        assert segment.discarded == "cancelled"

    def test_stop_and_cancel_with_nothing_running_say_so(self, state, store) -> None:
        assert not labels.stop(state, store, asset_id="M0001", now=T0)
        assert not labels.cancel(state, store, asset_id="M0001", now=T0)

    def test_several_games_may_calibrate_at_once(self, state, store) -> None:
        store.ensure_plug(DEV, DEV + "02", "Medieval Madness - M0002")
        store.ensure_machine("M0002", "Medieval Madness")
        state.assignments[3] = ("Medieval Madness", "M0002", 1997)
        _start(state, store, "attract", T0)
        labels.start(
            state, store, asset_id="M0002", plug_id=3, name="Medieval Madness",
            label="attract", actor="dev@localhost", now=T0,
        )  # fmt: skip

        assert labels.open_session(store, "M0001").label == "attract"
        assert labels.open_session(store, "M0002").label == "attract"


class TestForgotten:
    def test_a_session_open_past_the_hour_is_discarded(self, state, store) -> None:
        _start(state, store, "playing", T0)

        assert labels.expire(state, store, now=T0 + labels.MAX_SESSION) == []
        assert labels.expire(state, store, now=T0 + labels.MAX_SESSION + timedelta(seconds=1)) == [
            "M0001"
        ]

        assert labels.open_session(store, "M0001") is None
        (segment,) = labels.segments(store, "M0001")
        assert segment.discarded == "forgotten"
        assert _seconds(store) == labels.no_seconds()

    def test_a_game_that_leaves_its_outlet_loses_its_session(self, state, store) -> None:
        _start(state, store, "attract", T0)
        state.assignments.pop(1)

        assert labels.expire(state, store, now=T0 + timedelta(minutes=2)) == ["M0001"]
        (segment,) = labels.segments(store, "M0001")
        assert segment.discarded == "moved"

    def test_a_kept_segment_is_left_alone(self, state, store) -> None:
        _start(state, store, "attract", T0)
        labels.stop(state, store, asset_id="M0001", now=T0 + timedelta(minutes=2))

        assert labels.expire(state, store, now=T0 + timedelta(hours=5)) == []


class TestSamples:
    def test_copied_once_the_readings_reach_the_end_and_counted_by_drawing_readings(
        self, state, store
    ) -> None:
        _start(state, store, "attract", T0)
        labels.stop(state, store, asset_id="M0001", now=T0 + timedelta(seconds=60))
        # 50 s drawing, 5 s below OFF_WATTS, and the last 5 s not here yet.
        _readings(store, T0, 50)
        _readings(store, T0 + timedelta(seconds=50), 5, watts=0.0)

        assert labels.copy_samples(store, now=T0 + timedelta(minutes=2)) == 0
        assert _seconds(store)["attract"] == 60

        _readings(store, T0 + timedelta(seconds=55), 10)
        assert labels.copy_samples(store, now=T0 + timedelta(minutes=3)) == 1

        assert _seconds(store)["attract"] == 55
        (segment,) = labels.segments(store, "M0001")
        assert (segment.seconds, segment.measured) == (55, True)

    def test_gives_up_waiting_after_a_day_and_keeps_what_arrived(self, state, store) -> None:
        _start(state, store, "playing", T0)
        labels.stop(state, store, asset_id="M0001", now=T0 + timedelta(seconds=60))
        _readings(store, T0, 30)

        assert labels.copy_samples(store, now=T0 + labels.COPY_GIVE_UP) == 0
        assert labels.copy_samples(store, now=T0 + labels.COPY_GIVE_UP + timedelta(minutes=2)) == 1
        assert _seconds(store)["playing"] == 30

    def test_samples_outlive_the_raw_readings(self, state, store) -> None:
        _start(state, store, "abandoned", T0)
        labels.stop(state, store, asset_id="M0001", now=T0 + timedelta(seconds=20))
        _readings(store, T0, 25)
        labels.copy_samples(store, now=T0 + timedelta(minutes=1))

        store._conn.execute("DELETE FROM readings")

        assert _seconds(store)["abandoned"] == 20
        assert labels.sample_count(store, "M0001") == 20

    def test_discarded_and_open_segments_are_not_copied(self, state, store) -> None:
        _start(state, store, "playing", T0)
        labels.cancel(state, store, asset_id="M0001", now=T0 + timedelta(seconds=30))
        _start(state, store, "attract", T0 + timedelta(seconds=30))
        _readings(store, T0, 120)

        assert labels.copy_samples(store, now=T0 + timedelta(minutes=5)) == 0
        assert labels.sample_count(store, "M0001") == 0
