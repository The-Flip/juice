"""Naming a strip: one function for the old pages' route and `/api/v2`'s.

A strip's name is juice's own (the `strips` table), kept beside the name the
Kasa app gives the device, which tap reports and juice never writes. An empty
name clears juice's, and the strip is called by its Kasa name again.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from juice.floor_state import publish

if TYPE_CHECKING:
    from juice.floor_state import FloorState
    from juice.store import Store

log = logging.getLogger(__name__)

MAX_STRIP_NAME_LEN = 100


def rename_strip(state: FloorState, store: Store, *, device_id: str, name: str, actor: str) -> str:
    """Name the strip, or clear its name, and say so on the stream. Returns
    the name kept: `name` without the whitespace around it, maybe empty."""
    name = name.strip()
    store.set_strip_name(device_id, name)
    if name:
        state.strip_names[device_id] = name
    else:
        state.strip_names.pop(device_id, None)
    log.info("Strip %s named %r by %s", device_id, name, actor)
    publish(
        state,
        {"type": "strip_name_change", "device_id": device_id, "name": name, "actor": actor},
    )
    return name
