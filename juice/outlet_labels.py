"""The labels juice writes to outlets, and the writes a change makes.

The Kasa label is what assigns a game to an outlet (`collector_tap.apply_devices`
reads the asset tag out of it), so moving, freeing and filling an outlet are
label writes (docs/app-v2/outlet_assignment.md). This module decides what to
write and in what order; `juice.relabel` writes it.

Pure, so the rules are tested without a strip:

- A game's label is `<name> - <asset id>`, the form every assigned outlet
  already has, with the name as the map's tiles show it.
- The name is cut, never the tag, to `LABEL_MAX`, which is what an HS300
  outlet keeps.
- A move clears the old outlet first: if the second write fails the game is on
  no outlet, which is honest; the other order leaves it on two.
- A freed outlet is labelled `Unused`, as most spare outlets already are.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Literal

from juice.identity import ASSET_TAG_RE, extract_asset_tag

# The longest label an HS300 outlet keeps, measured on bumper in December 2026:
# 33 characters is refused with err_code -41 "string is too long". Counted here
# in UTF-8 bytes, which is never fewer than the characters, since only plain
# letters were measured.
LABEL_MAX = 32

UNUSED = "Unused"

_SEPARATOR = " - "


@dataclass(frozen=True)
class LabelWrite:
    """One outlet's label, before and after. `assign` puts a game on it,
    `unassign` takes one off, `label` names an outlet with none: the audit
    row it leaves."""

    plug_id: int
    before: str
    after: str
    action: Literal["assign", "unassign", "label"]


def tile_name(name: str) -> str:
    """A name without a leading "The" or anything in brackets, as the floor
    map's tiles show it (`trimmed` in app/src/domain/floorMap.ts)."""
    name = re.sub(r"^The\s+", "", name)
    name = re.sub(r"\s*\([^)]*\)", "", name)
    return name.strip()


def game_label(asset_id: str, name: str, short_name: str | None) -> tuple[str, bool]:
    """The label that puts a game on an outlet, and whether its name was cut.

    A name with a tag of its own in it ("M1 Abrams") is left out: the roster
    takes the first tag in a label, which would be the wrong game.
    """
    shown = tile_name(short_name or name)
    if not shown or ASSET_TAG_RE.search(shown):
        return asset_id, False
    room = LABEL_MAX - len((_SEPARATOR + asset_id).encode())
    cut = _cut(shown, room)
    if not cut:
        return asset_id, True
    return f"{cut}{_SEPARATOR}{asset_id}", cut != shown


# What a cut name may not end in: "Getaway:" reads as a name with a piece missing.
_DANGLING = " \t:;,-–—/&+"


def _cut(text: str, room: int) -> str:
    """`text` in at most `room` UTF-8 bytes: at the last whole word that fits,
    without punctuation left hanging, or inside a word too long to fit whole."""
    encoded = text.encode()
    if len(encoded) <= room:
        return text
    cut = encoded[: max(room, 0)].decode(errors="ignore")
    mid_word = not text[len(cut)].isspace() and not cut[-1:].isspace()
    if mid_word and " " in cut.strip():
        cut = cut[: cut.rstrip().rfind(" ")]
    return cut.rstrip(_DANGLING)


def writes_to_put(
    plugs: Mapping[int, tuple[str, str, str]],
    assignments: Mapping[int, tuple[str, str, int | None]],
    plug_id: int,
    asset_id: str,
    label: str,
) -> list[LabelWrite]:
    """The writes that put `asset_id` on `plug_id`: every outlet it is on now
    cleared first, then this one labelled."""
    cleared = [
        LabelWrite(other, plugs[other][2], UNUSED, "unassign")
        for other, (_name, tag, _year) in sorted(assignments.items())
        if tag == asset_id and other != plug_id and other in plugs
    ]
    return [*cleared, LabelWrite(plug_id, plugs[plug_id][2], label, "assign")]


def writes_to_free(plugs: Mapping[int, tuple[str, str, str]], plug_id: int) -> list[LabelWrite]:
    """The write that takes the game off `plug_id`."""
    return [LabelWrite(plug_id, plugs[plug_id][2], UNUSED, "unassign")]


def outlet_name(typed: str) -> str:
    """The label for an outlet with no game, from what someone typed ("East
    Neon"): trimmed, `Unused` when empty. Refused (ValueError, saying why)
    rather than cut when too long, since it is a name someone chose, and when
    it holds an asset tag, which would put a game on the outlet."""
    name = typed.strip()
    if not name:
        return UNUSED
    if len(name.encode()) > LABEL_MAX:
        over = len(name.encode()) - LABEL_MAX
        raise ValueError(
            f"a name can be at most {LABEL_MAX} letters (fewer with accents): "
            f"this one is {over} too long"
        )
    if extract_asset_tag(name) is not None:
        raise ValueError(
            f"“{name}” has an asset id in it, which would put a game on this outlet: "
            "use Put a game on this outlet for that"
        )
    return name


def writes_to_name(
    plugs: Mapping[int, tuple[str, str, str]], plug_id: int, label: str
) -> list[LabelWrite]:
    """The write that names `plug_id`."""
    return [LabelWrite(plug_id, plugs[plug_id][2], label, "label")]
