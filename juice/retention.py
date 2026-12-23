"""Raw-reading retention.

`readings` has never had a row deleted. That was tenable while the cloud
recorder produced ~200k rows/day; tap at 1 Hz produces ~4.23M, into a table
with no index that several code paths scan in full.

The deletion itself is trivial. The interesting part is all in
`Store.prunable_before`, which decides whether it is safe to delete anything at
all -- raw readings are the only copy, and a prune that runs an hour too early
is not a slow query, it is history that no longer exists.

Off by default in the sense that matters: an unset or zero
`JUICE_RAW_RETENTION_DAYS` prunes nothing, and every guard failure means "don't".
"""

from __future__ import annotations

import asyncio
import logging
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

import duckdb

from juice.store import Store

log = logging.getLogger(__name__)

# Six hours. The window moves by a day at a time, so there is nothing to gain
# from checking often, and each pass ends in a CHECKPOINT.
PRUNE_INTERVAL_SECONDS = 6 * 3600

DEFAULT_RETENTION_DAYS = 90

# air_readings is pruned on a much longer, flat window: at 1-minute cadence for a
# handful of monitors it is ~1.6M rows/year — a rounding error next to power's
# ~4.2M/day — so a year of history is cheap to keep and the prune only bounds
# multi-year growth. None of power's rollup/backfill guards apply (nothing reads
# back into it), so the cutoff is the whole safety story.
AIR_RETENTION_DAYS = 365


def _air_cutoff(days: int) -> datetime:
    """The naive-UTC timestamp air readings older than which may be pruned."""
    return (datetime.now(UTC) - timedelta(days=days)).replace(tzinfo=None)


def prune_once(
    store: Store, retention_days: int, *, conn: duckdb.DuckDBPyConnection | None = None
) -> int:
    """One prune pass. Returns rows deleted (0 when the guards say no).

    Fully synchronous, and meant to be: `retention_loop` runs it in a worker
    thread on `conn`, and `juice prune` runs it inline with none.
    """
    cutoff = store.prunable_before(retention_days, conn=conn)
    if cutoff is None:
        return 0
    return store.prune_readings(cutoff, conn=conn)


async def retention_loop(
    store: Store, retention_days: int, *, interval: float = PRUNE_INTERVAL_SECONDS
) -> None:
    """Prune raw readings periodically.

    Its own task rather than a step in a collector's loop: the cloud recorder's
    poll loop went away at cutover, and a prune living inside it would have
    silently stopped with it -- exactly when the data volume that makes pruning
    necessary arrived.
    """
    if retention_days <= 0:
        log.info("raw retention disabled; readings will not be pruned")
        return

    log.info(
        "raw retention: keeping %d days, checking every %.0fh", retention_days, interval / 3600
    )
    # The pass is guard queries, a DELETE over tens of millions of rows and a
    # CHECKPOINT. Run inline it would stall live-frame applies, SSE delivery and
    # every HTTP request for its whole duration, so it goes to a worker thread
    # -- and therefore needs a connection of its own: `Store._conn` belongs to
    # the event loop, shared with the live projection and the backup snapshot.
    #
    # A dedicated single-thread executor rather than `asyncio.to_thread`, so
    # the close below can be queued behind the work on the same thread.
    loop = asyncio.get_running_loop()
    pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="juice-retention")
    conn = store.new_connection()

    def one_pass() -> tuple[int, int]:
        # Settled before the six-hour sleep, whatever the pass ended on. A
        # guard that returns without pruning ends on a `fetchone()`, and an
        # undrained result keeps its transaction open for the whole sleep --
        # which pins every write in the process behind it (`Store.settle`).
        try:
            raw = prune_once(store, retention_days, conn=conn)
            air = store.prune_air_readings(_air_cutoff(AIR_RETENTION_DAYS), conn=conn)
            return raw, air
        finally:
            store.settle(conn)

    try:
        while True:
            try:
                deleted, air_deleted = await loop.run_in_executor(pool, one_pass)
                if deleted:
                    log.info("retention: pruned %d raw readings", deleted)
                if air_deleted:
                    log.info(
                        "retention: pruned %d air readings past %dd",
                        air_deleted,
                        AIR_RETENTION_DAYS,
                    )
            except Exception:  # noqa: BLE001 - a failed prune must not kill the server
                log.warning("retention pass failed", exc_info=True)
            await asyncio.sleep(interval)
    finally:
        # `serve` cancels this task at shutdown, and a thread running a DELETE
        # cannot be interrupted -- cancellation resumes this coroutine while
        # the worker is still mid-statement. Closing the connection from here
        # would then close it underneath that thread, which DuckDB does not
        # refuse: it wedges the worker, and the pool's threads are joined at
        # interpreter exit, so the process hangs instead of shutting down.
        # Queue the close on the same single thread and it runs after the
        # in-flight pass, whatever that pass is doing.
        pool.submit(conn.close)
        pool.shutdown(wait=False)
