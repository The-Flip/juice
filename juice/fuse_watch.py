"""Feeds the live readings to the two detectors on trial (juice/fuse.py) and
says what they find: a log line, a row in the game's history, a Discord post.
A stuck load is said again while it lasts, and once more when it is over; those
are logged and posted, and add no row.

**It never switches anything.** The guard that does is `juice/overload.py`,
which neither knows about this nor waits for it.
"""

from __future__ import annotations

import asyncio
import logging
import os
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING, Literal
from urllib.parse import quote

from juice import discord
from juice.fuse import (
    Episode,
    FuseLimits,
    StuckEpisode,
    StuckLoad,
    StuckNews,
    VirtualFuse,
    is_stuck,
)

if TYPE_CHECKING:
    from juice.floor_state import FloorState
    from juice.store import Store

log = logging.getLogger(__name__)

Kind = Literal["fuse", "stuck_load"]

# A detector that raises does so on every reading, for every outlet.
_ERROR_EVERY_S = 600.0

# Below this a machine is off, not idling.
_OFF_W = 1.0


@dataclass(slots=True)
class PlugWatch:
    """The detectors of one outlet, for the game they were started for."""

    asset_id: str
    fuse: VirtualFuse = field(default_factory=VirtualFuse)
    fuse_episode: Episode = field(default_factory=Episode)
    load: StuckLoad = field(default_factory=StuckLoad)
    load_episode: StuckEpisode = field(default_factory=StuckEpisode)


def configure(state: FloorState, store: Store) -> None:
    """Load the limits and the settings: part of the collector's startup."""
    setting = os.environ.get("JUICE_FUSE_WATCH", "on").strip().lower()
    if setting not in ("on", "off"):
        log.warning("Invalid JUICE_FUSE_WATCH=%r; expected on or off -- using 'on'", setting)
    state.fuse_watch_on = setting != "off"
    state.alert_webhook_url = os.environ.get("JUICE_ALERT_WEBHOOK_URL") or None
    load_limits(state, store)
    log.info(
        "Fuse watch: %s, %d machines have limits, Discord alerts %s",
        "on" if state.fuse_watch_on else "off",
        len(state.fuse_limits),
        "on" if state.alert_webhook_url else "off",
    )


def load_limits(state: FloorState, store: Store) -> None:
    state.fuse_limits = {asset: row.limits for asset, row in store.get_fuse_limits().items()}


def uncovered(state: FloorState) -> list[tuple[str, str]]:
    """The games on the floor with no limits, as (asset_id, name)."""
    return sorted(
        (asset, name)
        for name, asset, _year in state.assignments.values()
        if asset not in state.fuse_limits
    )


def log_uncovered(state: FloorState) -> None:
    if state.fuse_watch_on and (games := uncovered(state)):
        log.warning(
            "Fuse watch: no limits for %d games: %s",
            len(games),
            ", ".join(f"{name} ({asset})" for asset, name in games),
        )


def watch(state: FloorState, store: Store, plug_id: int, ts: datetime, watts: float) -> None:
    """Take a live reading. Never raises: the overload guard runs after it."""
    try:
        _watch(state, store, plug_id, ts, watts)
    except Exception:  # noqa: BLE001 - see above
        now = ts.timestamp()
        if now - state.fuse_error_logged_at >= _ERROR_EVERY_S:
            state.fuse_error_logged_at = now
            log.exception("Fuse watch failed on plug %d", plug_id)


def _watch(state: FloorState, store: Store, plug_id: int, ts: datetime, watts: float) -> None:
    assignment = state.assignments.get(plug_id) if state.fuse_watch_on else None
    limits = state.fuse_limits.get(assignment[1]) if assignment is not None else None
    if assignment is None or limits is None:
        # Nobody saw what happened meanwhile, so an episode does not outlive this.
        state.fuse_watches.pop(plug_id, None)
        return
    name, asset_id, _year = assignment
    watched = state.fuse_watches.get(plug_id)
    if watched is None or watched.asset_id != asset_id:
        watched = state.fuse_watches[plug_id] = PlugWatch(asset_id)
    now = ts.timestamp()

    heat = watched.fuse.add(now, watts)
    if watched.fuse_episode.begins(heat > limits.limit_w, now):
        _alert(state, store, plug_id, ts, name, asset_id, "fuse", heat, limits)

    level = watched.load.add(now, watts, limits.idle_w)
    if level is not None and not is_stuck(level, limits):
        level = None
    began_at = watched.load_episode.began_at
    news = watched.load_episode.add(now, level, watched.load.highest_lately(), limits.raised_w)
    if news == "began" and level is not None:
        _alert(state, store, plug_id, ts, name, asset_id, "stuck_load", level, limits)
    elif news is not None and began_at is not None:
        minutes = round((now - began_at) / 60)
        _follow_up(state, name, asset_id, news, watts if level is None else level, minutes)


def _alert(
    state: FloorState,
    store: Store,
    plug_id: int,
    ts: datetime,
    name: str,
    asset_id: str,
    kind: Kind,
    level: float,
    limits: FuseLimits,
) -> None:
    if kind == "fuse":
        found = f"averaging about {level:.0f} W; its limit is {limits.limit_w:.0f} W"
        said = f"**{name}** is drawing more than hard play: {found}."
    else:
        usual = f"it idles at {limits.idle_w:.0f} W"
        if limits.steady_w is not None:
            usual += f" and normally sits no higher than {limits.steady_w:.0f} W"
        found = f"a steady {level:.0f} W for over 90 seconds; {usual}"
        said = f"**{name}** may have a coil stuck on: {found}."
    log.warning("FUSE WATCH (%s) %s (%s): %s", kind, name, asset_id, found)
    # Said first: the audit write is the one that can fail.
    _post(state, asset_id, f"{said} Juice has NOT turned it off.")
    store.record_power_event(ts, plug_id, "turn_off", kind, "system", "shadow", error=found)


def _follow_up(
    state: FloorState, name: str, asset_id: str, news: StuckNews, watts: float, minutes: int
) -> None:
    since = f"{minutes} minute{'' if minutes == 1 else 's'} after the first alert"
    if news == "still":
        found = f"still a steady {watts:.0f} W, {since}"
        said = f"**{name}** may still have a coil stuck on: {found}. Juice has NOT turned it off."
    else:
        now = "it is off" if watts < _OFF_W else f"it is drawing {watts:.0f} W"
        found = f"the steady load is gone, {since}; {now}"
        said = f"**{name}**: {found}."
    log.warning("FUSE WATCH (stuck_load, %s) %s (%s): %s", news, name, asset_id, found)
    _post(state, asset_id, said)


def _post(state: FloorState, asset_id: str, text: str) -> None:
    if not state.alert_webhook_url:
        return
    link = f"\n{state.public_url}/m/{quote(asset_id, safe='')}" if state.public_url else ""
    task = asyncio.create_task(
        discord.post(state.alert_webhook_url, text + link), name=f"fuse-alert-{asset_id}"
    )
    state.alert_tasks.add(task)
    task.add_done_callback(state.alert_tasks.discard)


async def cancel_alerts(state: FloorState) -> None:
    """For the collector's own shutdown."""
    tasks = list(state.alert_tasks)
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
