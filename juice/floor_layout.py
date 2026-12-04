"""Where every game stands in the museum's room.

The web app's floor map draws the room as a grid and every game in its place,
including FlipFix games juice has no outlet for, so a place is keyed by FlipFix
asset id, not by outlet. Columns count from the left and rows from the top,
both from 1. The decisions behind it are in docs/app-v2/floor_map.md.

The seed below is loaded once into a database that has never had one
(`Store.open`); after that the layout is whatever the editor last saved
(`PUT /api/v2/floor-map`), always replaced whole.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class FloorPlace:
    asset_id: str
    column: int
    row: int


@dataclass(frozen=True, slots=True)
class FloorLayout:
    columns: int
    rows: int
    # In reading order: by row, then column.
    places: tuple[FloorPlace, ...]

    def version(self) -> str:
        """A name for this exact layout, so a save can say which one it was
        based on. Derived from the layout rather than counted, so it needs no
        storage of its own."""
        text = f"{self.columns}x{self.rows};" + ";".join(
            f"{p.asset_id}@{p.column},{p.row}" for p in in_reading_order(list(self.places))
        )
        return hashlib.sha256(text.encode()).hexdigest()[:16]

    def check(self) -> None:
        """Raise ValueError unless every game has one place, inside the room,
        on a spot no other game holds."""
        taken: dict[tuple[int, int], str] = {}
        seen: set[str] = set()
        for place in self.places:
            if place.asset_id in seen:
                raise ValueError(f"{place.asset_id} is placed twice")
            seen.add(place.asset_id)
            if not (1 <= place.column <= self.columns and 1 <= place.row <= self.rows):
                raise ValueError(
                    f"{place.asset_id} at column {place.column}, row {place.row} is outside "
                    f"the {self.columns} × {self.rows} room"
                )
            spot = (place.column, place.row)
            if spot in taken:
                raise ValueError(
                    f"{place.asset_id} at column {place.column}, row {place.row}: "
                    f"taken by {taken[spot]}"
                )
            taken[spot] = place.asset_id


def in_reading_order(places: list[FloorPlace]) -> tuple[FloorPlace, ...]:
    return tuple(sorted(places, key=lambda p: (p.row, p.column)))


def _row(row: int, **by_column: str) -> list[FloorPlace]:
    return [
        FloorPlace(asset_id, "ABCDEF".index(col) + 1, row) for col, asset_id in by_column.items()
    ]


# The room as of December 2026: floor_map.md's table, asset ids from FlipFix.
DECEMBER_2026 = FloorLayout(
    columns=6,
    rows=18,
    places=in_reading_order(
        [
            *_row(1, A="M0037", D="M0026", E="M0017", F="M0034"),
            *_row(2, A="M0025"),
            *_row(4, A="M0040", D="M0048", F="M0045"),
            *_row(5, D="M0051", F="M0001"),
            *_row(6, A="M0013", D="M0023", F="M0003"),
            *_row(7, F="M0005"),
            *_row(8, F="M0007"),
            *_row(9, A="M0033", B="M0009", D="M0039", F="M0008"),
            *_row(10, F="M0016"),
            *_row(12, A="M0014", C="M0019", D="M0050"),
            *_row(13, A="M0043", C="M0029", D="M0021"),
            *_row(14, A="M0020", C="M0022", D="M0006"),
            *_row(15, A="M0041", C="M0010", D="M0028"),
            *_row(16, A="M0027", C="M0042", D="M0044"),
            *_row(17, A="M0015", C="M0035", D="M0036"),
            *_row(18, A="M0018", D="M0046"),
        ]
    ),
)

# The applied_migrations name that records the seed as loaded, so a layout
# set since is never overwritten by it on a restart.
SEED_MIGRATION = "seed_floor_layout_2026_12"
