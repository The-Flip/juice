"""Post a message to a Discord channel through a webhook.

The webhook's URL is the only secret and the whole of it: anyone who has it can
post. So nothing here logs the URL, nor an exception's text, which may quote it.
"""

from __future__ import annotations

import asyncio
import logging

import aiohttp

log = logging.getLogger(__name__)

_TIMEOUT = aiohttp.ClientTimeout(total=10)
RETRY_AFTER_S = 3.0


async def post(webhook_url: str, text: str) -> bool:
    """Send `text`, trying twice. True if Discord took it. Never raises."""
    # Nothing in a machine's name may ping anyone.
    body = {"content": text[:2000], "allowed_mentions": {"parse": []}}
    problem = "no answer"
    for attempt in range(2):
        if attempt:
            await asyncio.sleep(RETRY_AFTER_S)
        try:
            async with (
                aiohttp.ClientSession(timeout=_TIMEOUT) as session,
                session.post(webhook_url, json=body) as resp,
            ):
                if 200 <= resp.status < 300:
                    return True
                problem = f"HTTP {resp.status}"
                if resp.status < 500 and resp.status != 429:
                    break  # a wrong or deleted webhook will not get better
        except Exception as exc:  # noqa: BLE001 - an alert must not break its caller
            problem = type(exc).__name__
    log.error("Discord alert not delivered: %s", problem)
    return False
