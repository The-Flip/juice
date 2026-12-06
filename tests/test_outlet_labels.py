"""The labels juice writes to outlets, and the writes a change makes.

docs/app-v2/outlet_assignment.md, "Rules the server keeps": `<short name> -
<asset id>`, the name cut short and never the tag, the old outlet cleared
first, a freed outlet labelled `Unused`.
"""

from __future__ import annotations

import pytest

from juice.identity import extract_asset_tag
from juice.outlet_labels import (
    LABEL_MAX,
    UNUSED,
    LabelWrite,
    game_label,
    outlet_name,
    writes_to_free,
    writes_to_name,
    writes_to_put,
)


class TestGameLabel:
    def test_the_name_then_the_tag(self) -> None:
        assert game_label("M0003", "Comet", None) == ("Comet - M0003", False)

    def test_the_short_name_when_flipfix_has_one(self) -> None:
        assert game_label("M0011", "The Incredible Hulk (Gottlieb)", "Incredible Hulk") == (
            "Incredible Hulk - M0011",
            False,
        )

    def test_a_leading_the_and_brackets_dropped_as_tiles_drop_them(self) -> None:
        assert game_label("M0007", "The Addams Family (Bally, 1992)", None) == (
            "Addams Family - M0007",
            False,
        )

    def test_the_longest_label_today_fits(self) -> None:
        assert game_label("M0011", "The Incredible Hulk", None) == (
            "Incredible Hulk - M0011",
            False,
        )

    def test_a_long_name_is_cut_and_the_tag_kept(self) -> None:
        label, shortened = game_label(
            "M0042", "Star Wars Episode I: The Phantom Menace Pinball", None
        )
        assert shortened is True
        assert label.endswith(" - M0042")
        assert len(label.encode()) <= LABEL_MAX
        assert label.startswith("Star Wars Episode I")

    def test_a_cut_never_ends_the_name_in_a_space(self) -> None:
        # 32 - len(" - M0042") leaves 24 bytes of name, which end in the gap.
        label, _ = game_label("M0042", "abcdefghijklmnopqrstuvw xyz", None)
        assert label == "abcdefghijklmnopqrstuvw - M0042"

    def test_a_cut_falls_between_words(self) -> None:
        """Never half a word: "Tales of the Arabian Nig" reads badly on a
        museum's label."""
        assert game_label("M0014", "Tales of the Arabian Nights", None) == (
            "Tales of the Arabian - M0014",
            True,
        )

    def test_a_cut_just_after_a_space_keeps_the_word_before_it(self) -> None:
        # The 24 bytes of name end in the space after "Deltas".
        label, _ = game_label("M0042", "Alpha Beta Gamma Deltas Next", None)
        assert label == "Alpha Beta Gamma Deltas - M0042"

    def test_a_cut_leaves_no_dangling_punctuation(self) -> None:
        # 24 bytes of name end inside "Speedway"; the last whole word ends in a colon.
        label, _ = game_label("M0042", "Getaway Getaway: Speedway Two", None)
        assert label == "Getaway Getaway - M0042"

    def test_one_long_word_is_cut_inside_it(self) -> None:
        label, shortened = game_label("M0042", "Supercalifragilisticexpialidocious", None)
        assert shortened is True
        assert label == "Supercalifragilisticexpi - M0042"

    def test_measured_in_bytes_so_an_accent_cannot_overflow_the_strip(self) -> None:
        label, shortened = game_label("M0042", "é" * 30, None)
        assert shortened is True
        assert len(label.encode()) <= LABEL_MAX
        # Never half a character.
        label.encode().decode()

    def test_a_name_with_a_tag_in_it_is_left_out(self) -> None:
        """The roster takes the first tag it finds: a name like "M1 Abrams"
        would assign another game, so the label is the tag alone."""
        label, _ = game_label("M0042", "M1 Abrams", None)
        assert label == "M0042"
        assert extract_asset_tag(label) == "M0042"

    def test_no_name_is_the_tag_alone(self) -> None:
        assert game_label("M0042", "", None) == ("M0042", False)

    @pytest.mark.parametrize(
        "name",
        ["Comet", "The Getaway: High Speed II", "x" * 80, "Medieval Madness (Remake) [LE]"],
    )
    def test_every_label_assigns_its_own_game(self, name: str) -> None:
        label, _ = game_label("M0123", name, None)
        assert extract_asset_tag(label) == "M0123"
        assert len(label.encode()) <= LABEL_MAX


# plug_id -> (device_id, child_id, alias), as FloorState.plugs has it.
PLUGS = {
    1: ("STRIP_A", "STRIP_A00", "Comet - M0003"),
    2: ("STRIP_A", "STRIP_A01", "Unused"),
    3: ("STRIP_B", "STRIP_B00", "West Neon"),
}
# plug_id -> (name, asset_id, year)
ASSIGNMENTS = {1: ("Comet", "M0003", 1985)}


class TestWritesToPut:
    def test_a_move_clears_the_old_outlet_first(self) -> None:
        writes = writes_to_put(PLUGS, ASSIGNMENTS, 2, "M0003", "Comet - M0003")
        assert writes == [
            LabelWrite(plug_id=1, before="Comet - M0003", after=UNUSED, action="unassign"),
            LabelWrite(plug_id=2, before="Unused", after="Comet - M0003", action="assign"),
        ]

    def test_a_game_on_no_outlet_is_one_write(self) -> None:
        writes = writes_to_put(PLUGS, ASSIGNMENTS, 3, "M0009", "Star Trip - M0009")
        assert writes == [
            LabelWrite(plug_id=3, before="West Neon", after="Star Trip - M0009", action="assign")
        ]

    def test_a_game_on_two_outlets_has_both_cleared(self) -> None:
        assignments = {**ASSIGNMENTS, 3: ("Comet", "M0003", 1985)}
        writes = writes_to_put(PLUGS, assignments, 2, "M0003", "Comet - M0003")
        assert [w.plug_id for w in writes] == [1, 3, 2]
        assert [w.action for w in writes] == ["unassign", "unassign", "assign"]


class TestWritesToFree:
    def test_one_write_of_unused(self) -> None:
        assert writes_to_free(PLUGS, 1) == [
            LabelWrite(plug_id=1, before="Comet - M0003", after=UNUSED, action="unassign")
        ]


class TestOutletName:
    """A name for an outlet with no game ("East Neon"), as the person typed it."""

    def test_trimmed(self) -> None:
        assert outlet_name("  East Neon ") == "East Neon"

    def test_empty_marks_it_unused(self) -> None:
        assert outlet_name("") == UNUSED
        assert outlet_name("   ") == UNUSED

    def test_too_long_is_refused_not_cut(self) -> None:
        with pytest.raises(ValueError, match="at most 32 letters .*1 too long"):
            outlet_name("x" * 33)
        assert outlet_name("x" * 32) == "x" * 32

    def test_measured_in_bytes(self) -> None:
        with pytest.raises(ValueError):
            outlet_name("é" * 17)

    def test_a_name_with_an_asset_tag_in_it_is_refused(self) -> None:
        """It would put a game on the outlet: that is Put a game, not a name."""
        with pytest.raises(ValueError, match="game"):
            outlet_name("M0042 sign")


class TestWritesToName:
    def test_one_write_of_the_name(self) -> None:
        assert writes_to_name(PLUGS, 2, "East Neon") == [
            LabelWrite(plug_id=2, before="Unused", after="East Neon", action="label")
        ]
