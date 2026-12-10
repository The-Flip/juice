"""The e2e fixture carries some labelled calibration data, or the calibration
screens show nothing but zeros and an empty Recent.

Two games are seeded (`tests/e2e/seed.py`, `CALIBRATED`), both on outlets no
app e2e test labels: Monopoly with kept data under all three labels, and
Godzilla with two, one session discarded and one forgotten. The fixture runs
no housekeeping, so the seed copies the kept sessions' readings itself, as the
minute's housekeeping would.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from juice import calibration_labels as labels
from juice.store import Store
from tests.e2e.seed import seed_fixture_db

MONOPOLY = "M0044"
GODZILLA = "M0018"


@pytest.fixture(scope="module")
def store(tmp_path_factory: pytest.TempPathFactory):
    path = Path(tmp_path_factory.mktemp("fixture")) / "fixture.duckdb"
    seed_fixture_db(str(path))
    with Store(str(path)) as opened:
        yield opened


def test_monopoly_has_kept_data_under_every_label(store: Store) -> None:
    seconds = labels.seconds_by_machine(store)[MONOPOLY]
    assert all(seconds[label] >= 60 for label in labels.LABELS), seconds


def test_godzilla_has_attract_and_playing_but_no_abandoned(store: Store) -> None:
    seconds = labels.seconds_by_machine(store)[GODZILLA]
    assert seconds["attract"] >= 60
    assert seconds["playing"] >= 60
    assert seconds["abandoned"] == 0


def test_godzilla_shows_every_way_a_session_ends(store: Store) -> None:
    ended = {(s.label, s.discarded) for s in labels.segments(store, GODZILLA)}
    assert ended == {
        ("attract", None),
        ("playing", None),
        ("abandoned", "cancelled"),
        ("playing", "forgotten"),
    }


def test_the_forgotten_session_ran_over_the_hour_as_expire_ends_one(store: Store) -> None:
    (forgotten,) = [s for s in labels.segments(store, GODZILLA) if s.discarded == "forgotten"]
    assert forgotten.ended_at is not None
    assert forgotten.ended_at - forgotten.started_at > labels.MAX_SESSION


def test_kept_sessions_are_copied_and_measured_at_one_reading_a_second(store: Store) -> None:
    kept = [
        s
        for asset_id in (MONOPOLY, GODZILLA)
        for s in labels.segments(store, asset_id)
        if s.discarded is None
    ]
    assert kept
    for segment in kept:
        assert segment.measured, segment
        assert segment.ended_at is not None
        wall = (segment.ended_at - segment.started_at).total_seconds()
        # Every live-hour reading of a seeded game draws power: exactly, since
        # the app's e2e expects these minutes to the minute.
        assert segment.seconds == wall, segment
    assert labels.sample_count(store, MONOPOLY) > 0


def test_no_session_is_left_running(store: Store) -> None:
    assert labels.open_session(store, MONOPOLY) is None
    assert labels.open_session(store, GODZILLA) is None


def test_every_other_game_has_no_labelled_data(store: Store) -> None:
    assert set(labels.seconds_by_machine(store)) == {MONOPOLY, GODZILLA}
