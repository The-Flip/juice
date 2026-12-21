"""How many rows of `readings` each statement read, and on which thread.

From DuckDB's own profiler, whose `operator_rows_scanned` leaves out the blocks
a time filter skipped. It is the same number on any machine, which a duration
is not.
"""

from __future__ import annotations

import json
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from itertools import count
from pathlib import Path
from typing import Any

import duckdb

from juice.store import Store


@dataclass(frozen=True)
class Statement:
    sql: str
    thread: int
    rows_read: int

    def __str__(self) -> str:
        return f"{self.rows_read:,} rows: {' '.join(self.sql.split())[:200]}"


def _readings_scanned(node: dict) -> int:
    table = (node.get("extra_info") or {}).get("Table", "")
    own = node.get("operator_rows_scanned", 0) if table.endswith(".readings") else 0
    return own + sum(_readings_scanned(child) for child in node.get("children", []))


class Ledger:
    """Every statement run on a store since `watch` began or `clear` was called."""

    def __init__(self, directory: Path) -> None:
        self._directory = directory
        self._numbers = count()
        self._connections: list[_Connection] = []
        self._statements: list[Statement] = []

    def profile_path(self) -> Path:
        return self._directory / f"profile-{next(self._numbers)}.json"

    def add(self, sql: str, thread: int, profile: Path) -> None:
        # Absent for what DuckDB doesn't profile, such as BEGIN.
        if not profile.exists():
            return
        text = profile.read_text()
        profile.unlink()
        rows = _readings_scanned(json.loads(text)) if text.strip() else 0
        if rows:
            self._statements.append(Statement(sql, thread, rows))

    def statements(self) -> list[Statement]:
        """Those that read `readings`. Call it with the workers idle."""
        for conn in self._connections:
            conn.flush()
        return list(self._statements)

    def on_this_thread(self) -> list[Statement]:
        here = threading.get_ident()
        return [s for s in self.statements() if s.thread == here]

    def clear(self) -> None:
        self.statements()
        self._statements.clear()


class _Connection:
    """A DuckDB connection that profiles each statement to a file of its own.

    The profile is written when the statement's result is finished with, which
    for a SELECT is when the next statement runs, so each is read then.
    """

    def __init__(self, conn: duckdb.DuckDBPyConnection, ledger: Ledger) -> None:
        self._conn = conn
        self._ledger = ledger
        self._last: tuple[str, int, Path] | None = None
        conn.execute("PRAGMA enable_profiling = 'json'")
        ledger._connections.append(self)

    def _profile_to(self, path: Path) -> None:
        escaped = str(path).replace("'", "''")
        self._conn.execute(f"PRAGMA profiling_output = '{escaped}'")

    def flush(self) -> None:
        try:
            self._profile_to(self._ledger.profile_path())
        except duckdb.Error:
            pass  # closed, or a transaction that has failed and awaits its ROLLBACK
        if self._last is not None:
            self._ledger.add(*self._last)
            self._last = None

    def execute(self, sql: str, params: Any = None) -> duckdb.DuckDBPyConnection:
        self.flush()
        profile = self._ledger.profile_path()
        try:
            self._profile_to(profile)
        except duckdb.Error:
            return self._conn.execute(sql, params)
        self._last = (sql, threading.get_ident(), profile)
        return self._conn.execute(sql, params)

    def executemany(self, sql: str, params: Any = None) -> duckdb.DuckDBPyConnection:
        self.flush()
        return self._conn.executemany(sql, params)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._conn, name)


@contextmanager
def watch(store: Store, directory: Path) -> Iterator[Ledger]:
    """Profile `store`'s own connection and every one it hands to a worker."""
    ledger = Ledger(directory)
    real, real_new = store._conn, store.new_connection
    store._conn = _Connection(real, ledger)  # type: ignore[assignment]
    store.new_connection = lambda: _Connection(real_new(), ledger)  # type: ignore[method-assign,assignment,return-value]
    try:
        yield ledger
    finally:
        store.new_connection = real_new  # type: ignore[method-assign]
        store._conn = real
        real.execute("PRAGMA disable_profiling")
