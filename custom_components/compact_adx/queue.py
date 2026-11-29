"""Small persistent SQLite queue."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any


class QueueFullError(RuntimeError):
    """Raised when the configured durable queue limit is reached."""


class DurableQueue:
    """A compact JSON row queue backed by SQLite."""

    def __init__(self, path: Path, max_records: int) -> None:
        self.path = path
        self.max_records = max_records

    def initialize(self) -> None:
        """Create and tune the queue database."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as connection:
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS pending (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    payload TEXT NOT NULL,
                    created_at REAL NOT NULL DEFAULT (julianday('now'))
                )
                """
            )
            connection.execute("PRAGMA journal_mode=WAL")
            connection.execute("PRAGMA synchronous=NORMAL")
            connection.execute("PRAGMA temp_store=MEMORY")

    def enqueue_many(self, records: list[dict[str, Any]]) -> None:
        """Atomically enqueue records, refusing to exceed the configured cap."""
        if not records:
            return
        serialized = [
            json.dumps(record, separators=(",", ":"), ensure_ascii=False)
            for record in records
        ]
        with self._connect() as connection:
            existing = connection.execute("SELECT COUNT(*) FROM pending").fetchone()[0]
            if existing + len(serialized) > self.max_records:
                raise QueueFullError(
                    f"queue limit reached ({existing}/{self.max_records})"
                )
            connection.executemany(
                "INSERT INTO pending(payload) VALUES (?)",
                ((payload,) for payload in serialized),
            )

    def fetch_batch(self, limit: int) -> tuple[list[int], list[dict[str, Any]]]:
        """Read one batch without deleting it."""
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT id, payload FROM pending ORDER BY id LIMIT ?", (limit,)
            ).fetchall()
        return [row[0] for row in rows], [json.loads(row[1]) for row in rows]

    def commit_batch(self, ids: list[int]) -> None:
        """Delete only rows included in a successfully ingested batch."""
        if not ids:
            return
        placeholders = ",".join("?" for _ in ids)
        with self._connect() as connection:
            connection.execute(
                f"DELETE FROM pending WHERE id IN ({placeholders})", ids
            )

    def count(self) -> int:
        """Return current queue depth."""
        with self._connect() as connection:
            return connection.execute("SELECT COUNT(*) FROM pending").fetchone()[0]

    def size_bytes(self) -> int:
        """Return the current database file and WAL size."""
        return sum(
            path.stat().st_size
            for path in (
                self.path,
                Path(f"{self.path}-wal"),
                Path(f"{self.path}-shm"),
            )
            if path.exists()
        )

    def close(self) -> None:
        """Checkpoint the WAL for a clean shutdown."""
        if not self.path.exists():
            return
        with self._connect() as connection:
            connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.path, timeout=15)
        connection.execute("PRAGMA busy_timeout=15000")
        return connection
