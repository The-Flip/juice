"""Shipping buffered readings to juice.

A plain authenticated HTTPS POST of a JSON batch — air is ~4.3k rows/day, so
tap's cursor-and-WebSocket machinery would be overkill. The durability rule is
the same as tap's, though: a row is marked `sent` in the buffer **only** after
juice acknowledges it (2xx). A failed or timed-out POST leaves the rows unsent,
to go out on the next flush, so a juice deploy or a network blip loses nothing.

juice dedupes on `(ts, mac)`, so re-sending a batch juice already holds is
harmless — which is what lets "mark sent only on 2xx" be safe even if an ack is
lost after juice committed.
"""

from __future__ import annotations

import asyncio
import logging

import aiohttp

from airtap.buffer import Buffer
from airtap.config import Uplink as UplinkConfig

log = logging.getLogger(__name__)

# Backoff bounds for a juice that is down; the flush loop otherwise runs on the
# poll cadence. Kept modest — the buffer holds weeks, so there is no rush.
_BACKOFF_START = 5.0
_BACKOFF_MAX = 300.0


class Uplink:
    """Drains the buffer to juice. One per process; its own task."""

    def __init__(self, cfg: UplinkConfig, buffer: Buffer) -> None:
        self._cfg = cfg
        self._buffer = buffer

    async def flush_once(self, session: aiohttp.ClientSession) -> int:
        """Send every pending batch juice will take; return rows accepted.

        Raises on a transport/HTTP error so the caller can back off; rows not
        acked stay unsent.
        """
        accepted = 0
        while True:
            pending = self._buffer.unsent(limit=self._cfg.batch_rows)
            if not pending:
                return accepted
            body = [p.row for p in pending]
            async with session.post(
                self._cfg.url,  # type: ignore[arg-type]  # active ⇒ url set
                json=body,
                headers={"Authorization": f"Bearer {self._cfg.token}"},
                timeout=aiohttp.ClientTimeout(total=self._cfg.timeout_seconds),
                allow_redirects=False,
            ) as resp:
                # Only a 2xx is an ack. Don't follow redirects: a 302 with a
                # Location would otherwise be chased to its target, and a 200 (an
                # HTML page, say) from there would look like an ack though juice
                # never stored the rows. With following off the guard sees the
                # 3xx itself (as it does a 302 without Location) and we raise.
                if not 200 <= resp.status < 300:
                    text = (await resp.text())[:200]
                    raise RuntimeError(f"air ingest HTTP {resp.status}: {text}")
                payload = await _json_or_empty(resp)
            self._buffer.mark_sent([p.id for p in pending])
            accepted += len(pending)
            log.info(
                "Air uplink: sent %d, juice stored %s (pending %d)",
                len(pending),
                payload.get("new", "?"),
                self._buffer.pending_count(),
            )
            if len(pending) < self._cfg.batch_rows:
                return accepted

    async def run(self, interval: float) -> None:
        """Flush on a cadence forever, backing off while juice is unreachable."""
        if not self._cfg.active:
            log.info("Air uplink: disabled (no url); buffering only")
            return
        backoff = _BACKOFF_START
        async with aiohttp.ClientSession() as session:
            while True:
                try:
                    await self.flush_once(session)
                    backoff = _BACKOFF_START
                    await asyncio.sleep(interval)
                except Exception as exc:
                    log.warning("Air uplink failed: %s (retry in %.0fs)", exc, backoff)
                    await asyncio.sleep(backoff)
                    backoff = min(_BACKOFF_MAX, backoff * 2)


async def _json_or_empty(resp: aiohttp.ClientResponse) -> dict:
    try:
        return await resp.json()
    except aiohttp.ContentTypeError, ValueError:
        return {}
