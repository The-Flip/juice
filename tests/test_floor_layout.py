"""Where every game stands: the layout juice keeps, and the seed it starts from.

docs/app-v2/floor_map.md has the decisions. The layout is keyed by FlipFix
asset id, so it covers games juice has no outlet for; editing comes later.
"""

from __future__ import annotations

import re
from pathlib import Path

import duckdb
import pytest

from juice.floor_layout import DECEMBER_2026, SEED_MIGRATION, FloorLayout, FloorPlace
from juice.store import Store

SMALL = FloorLayout(
    columns=2,
    rows=3,
    places=(FloorPlace("M0013", column=1, row=1), FloorPlace("M0025", column=2, row=3)),
)


@pytest.fixture
def store():
    with Store(":memory:") as s:
        yield s


class TestTheDecember2026Seed:
    def test_the_room_is_six_columns_by_eighteen_rows(self) -> None:
        assert (DECEMBER_2026.columns, DECEMBER_2026.rows) == (6, 18)

    def test_it_is_a_valid_layout(self) -> None:
        DECEMBER_2026.check()

    def test_spot_checks_against_floor_map_md(self) -> None:
        spots = {p.asset_id: (p.column, p.row) for p in DECEMBER_2026.places}
        assert spots["M0037"] == (1, 1)  # Duck Locker, top left
        assert spots["M0023"] == (4, 6)  # Aztec (EM)
        assert spots["M0033"] == (1, 9)  # High Score, left of Star Trip
        assert spots["M0027"] == (1, 16)  # Medieval Madness
        assert spots["M0015"] == (1, 17)  # Eight Ball Deluxe, moved down one
        assert spots["M0018"] == (1, 18)  # Godzilla, moved down one
        assert spots["M0046"] == (4, 18)  # Pachinko, below Ms. Pac-Man
        assert len(spots) == 40

    def test_it_is_the_table_in_floor_map_md(self) -> None:
        """The doc is where people read the layout; the seed is what juice
        loads. Every asset id in the table's cells, at that cell, and no more."""
        doc = (Path(__file__).parents[1] / "docs/app-v2/floor_map.md").read_text()
        table = doc.split("## The layout as of December 2026")[1].split("\n## ")[0]
        in_doc = set()
        for line in table.splitlines():
            cells = [c.strip() for c in line.strip().strip("|").split("|")]
            if not cells[0].isdigit():
                continue
            for column, cell in enumerate(cells[1:], start=1):
                for asset_id in re.findall(r"M\d{4}", cell):
                    in_doc.add((asset_id, column, int(cells[0])))
        assert in_doc == {(p.asset_id, p.column, p.row) for p in DECEMBER_2026.places}

    def test_games_off_the_floor_are_not_on_it(self) -> None:
        asset_ids = {p.asset_id for p in DECEMBER_2026.places}
        # The Incredible Hulk (Workshop) and Aztec (SS) (Storage).
        assert asset_ids.isdisjoint({"M0011", "M0032"})


class TestCheckingALayout:
    def test_two_games_on_one_spot_is_refused(self) -> None:
        layout = FloorLayout(2, 2, (FloorPlace("M0001", 1, 1), FloorPlace("M0002", 1, 1)))
        with pytest.raises(ValueError, match="M0002.*taken by M0001"):
            layout.check()

    def test_one_game_in_two_places_is_refused(self) -> None:
        layout = FloorLayout(2, 2, (FloorPlace("M0001", 1, 1), FloorPlace("M0001", 2, 2)))
        with pytest.raises(ValueError, match="M0001.*twice"):
            layout.check()

    @pytest.mark.parametrize(("column", "row"), [(0, 1), (3, 1), (1, 0), (1, 3)])
    def test_a_spot_outside_the_room_is_refused(self, column: int, row: int) -> None:
        layout = FloorLayout(2, 2, (FloorPlace("M0001", column, row),))
        with pytest.raises(ValueError, match="outside"):
            layout.check()


class TestTheStore:
    def test_a_new_database_starts_with_the_seed(self, store: Store) -> None:
        assert store.floor_layout() == DECEMBER_2026

    def test_setting_a_layout_replaces_the_whole_layout(self, store: Store) -> None:
        store.set_floor_layout(SMALL)
        assert store.floor_layout() == SMALL

    def test_an_invalid_layout_changes_nothing(self, store: Store) -> None:
        store.set_floor_layout(SMALL)
        bad = FloorLayout(2, 3, (FloorPlace("M0001", 1, 1), FloorPlace("M0002", 1, 1)))
        with pytest.raises(ValueError):
            store.set_floor_layout(bad)
        assert store.floor_layout() == SMALL

    def test_the_seed_is_loaded_once(self, tmp_path) -> None:
        """Reopening must not bring the seed back over a layout set since:
        once editing exists, that would undo it on every restart."""
        path = str(tmp_path / "juice.duckdb")
        with Store(path) as store:
            store.set_floor_layout(SMALL)
        with Store(path) as store:
            assert store.floor_layout() == SMALL
            assert store.has_migration(SEED_MIGRATION)

    def test_an_existing_database_gets_the_tables_and_the_seed(self, tmp_path) -> None:
        """A production database from before the layout existed."""
        path = str(tmp_path / "juice.duckdb")
        with Store(path) as store:
            store._conn.execute("DROP TABLE floor_places")
            store._conn.execute("DROP TABLE floor_room")
            store._conn.execute("DELETE FROM applied_migrations")
        with Store(path) as store:
            assert store.floor_layout() == DECEMBER_2026

    def test_the_layout_is_in_a_backup(self, store: Store, tmp_path) -> None:
        store.set_floor_layout(SMALL)
        dest = str(tmp_path / "backup.duckdb")
        store.snapshot_to(dest)
        con = duckdb.connect(dest, read_only=True)
        try:
            assert con.execute("SELECT columns, rows FROM floor_room").fetchall() == [(2, 3)]
            assert sorted(
                con.execute("SELECT asset_id, column_no, row_no FROM floor_places").fetchall()
            ) == [
                ("M0013", 1, 1),
                ("M0025", 2, 3),
            ]
        finally:
            con.close()


def test_a_layout_names_itself_by_what_it_holds() -> None:
    """The same places in any order are the same version; any move is a new one."""
    a = FloorLayout(2, 2, (FloorPlace("M1", 1, 1), FloorPlace("M2", 2, 2)))
    shuffled = FloorLayout(2, 2, (FloorPlace("M2", 2, 2), FloorPlace("M1", 1, 1)))
    moved = FloorLayout(2, 2, (FloorPlace("M1", 1, 2), FloorPlace("M2", 2, 2)))
    bigger = FloorLayout(3, 2, a.places)
    assert a.version() == shuffled.version()
    assert len({a.version(), moved.version(), bigger.version()}) == 3
