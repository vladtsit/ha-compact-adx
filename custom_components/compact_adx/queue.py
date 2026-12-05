"""Small persistent SQLite queue."""

from __future__ import annotations

import json
import os
import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any


class QueueFullError(RuntimeError):
    """Raised when the configured durable queue limit is reached."""


class DurableQueue:
    """A compact JSON row queue backed by SQLite."""

    def __init__(
        self, path: Path, max_records: int, backup_path: Path | None = None
    ) -> None:
        self.path = path
        self.max_records = max_records
        self.backup_path = backup_path

    def initialize(self) -> None:
        """Create and tune the queue database."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        # A first upgrade can read the original WAL-backed database here. A
        # restore uses the last standalone snapshot at the very same path.
        if (
            self.backup_path is not None
            and not self.path.exists()
            and self.backup_path.exists()
        ):
            self._copy_database(self.backup_path, self.path)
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
        size = 0
        for path in (self.path, Path(f"{self.path}-wal"), Path(f"{self.path}-shm")):
            try:
                size += path.stat().st_size
            except FileNotFoundError:
                # Another operation can close its last connection at any time.
                continue
        return size

    def write_backup_snapshot(self) -> None:
        """Publish a standalone point-in-time database for HA's archive."""
        if self.backup_path is not None:
            self._copy_database(self.path, self.backup_path)

    @staticmethod
    def _copy_database(source: Path, destination: Path) -> None:
        """Copy committed rows, including WAL, and replace only after success."""
        destination.parent.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(dir=destination.parent) as temp_dir:
            temporary_db = Path(temp_dir, "snapshot.sqlite3")
            with (
                closing(sqlite3.connect(f"{source.as_uri()}?mode=rw", uri=True)) as src,
                closing(sqlite3.connect(temporary_db)) as dst,
            ):
                src.backup(dst)
                # Do not let reading the restored snapshot create WAL sidecars.
                dst.execute("PRAGMA journal_mode=DELETE")
            temporary_db.chmod(0o600)
            os.replace(temporary_db, destination)

    def close(self) -> None:
        """Checkpoint the WAL for a clean shutdown."""
        if not self.path.exists():
            return
        with self._connect() as connection:
            connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        with closing(sqlite3.connect(self.path, timeout=15)) as connection, connection:
            connection.execute("PRAGMA busy_timeout=15000")
            yield connection
