"""Relays that follow their commands, for tests that run a bulk operation.

A bulk run counts a machine as switched only once a reading shows its relay
where it was asked (`server._settle_step`). With no collector in a unit test
nothing would ever say so, and every step would wait out its deadline.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

from juice.floor_state import FloorState


@contextlib.asynccontextmanager
async def relays_follow(
    state: FloorState, stuck: frozenset[int] = frozenset()
) -> AsyncIterator[None]:
    """Answer each command waiting on its relay with a reading that agrees, as
    tap's next live frame would, except on the `stuck` plugs.

    Listens to the command events rather than polling, because some tests
    replace `asyncio.sleep` to count the stagger.
    """
    events: asyncio.Queue = asyncio.Queue()
    state.event_subscribers.add(events)

    async def follow() -> None:
        while True:
            event = await events.get()
            if event.get("type") != "command" or event.get("phase") != "awaiting_relay":
                continue
            plug_id = event["plug_id"]
            if plug_id in stuck:
                continue
            state.commands.reconcile(
                plug_id,
                relay_on=event["expect"]["relay"] == "on",
                reading_ts=datetime.now(UTC) + timedelta(milliseconds=1),
            )

    task = asyncio.create_task(follow())
    try:
        yield
    finally:
        task.cancel()
        state.event_subscribers.discard(events)
