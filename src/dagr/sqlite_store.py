"""SQLite-backed store — proves the ``Store`` contract survives real I/O.

Same five methods as ``InMemoryStore``, backed by one table with a
``PRIMARY KEY (run_id, version)`` so the database itself enforces the
duplicate-version invariant. Checkpoints are stored as JSON.
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any

from dagr.errors import DuplicateVersion
from dagr.models import Checkpoint
from dagr.store import Store


class SqliteStore(Store):
    def __init__(self, path: str | Path = ":memory:") -> None:
        # check_same_thread=False so a run can be resumed from another thread;
        # the append-only, single-writer usage keeps this safe.
        self._conn = sqlite3.connect(str(path), check_same_thread=False)
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS checkpoints (
                run_id  TEXT NOT NULL,
                version INTEGER NOT NULL,
                data    TEXT NOT NULL,
                PRIMARY KEY (run_id, version)
            )
            """
        )
        self._conn.commit()

    def put(self, checkpoint: Checkpoint) -> None:
        try:
            self._conn.execute(
                "INSERT INTO checkpoints (run_id, version, data) VALUES (?, ?, ?)",
                (checkpoint.run_id, checkpoint.version, checkpoint.model_dump_json()),
            )
            self._conn.commit()
        except sqlite3.IntegrityError as exc:
            raise DuplicateVersion(
                f"{checkpoint.run_id!r} already has version {checkpoint.version}"
            ) from exc

    def latest(self, run_id: str) -> Checkpoint | None:
        row = self._conn.execute(
            "SELECT data FROM checkpoints WHERE run_id = ? ORDER BY version DESC LIMIT 1",
            (run_id,),
        ).fetchone()
        return _load(row)

    def at_version(self, run_id: str, version: int) -> Checkpoint | None:
        row = self._conn.execute(
            "SELECT data FROM checkpoints WHERE run_id = ? AND version = ?",
            (run_id, version),
        ).fetchone()
        return _load(row)

    def history(self, run_id: str) -> list[Checkpoint]:
        rows = self._conn.execute(
            "SELECT data FROM checkpoints WHERE run_id = ? ORDER BY version ASC",
            (run_id,),
        ).fetchall()
        return [Checkpoint.model_validate_json(r[0]) for r in rows]

    def run_ids(self) -> list[str]:
        rows = self._conn.execute("SELECT DISTINCT run_id FROM checkpoints").fetchall()
        return [r[0] for r in rows]

    def close(self) -> None:
        self._conn.close()


def _load(row: Any) -> Checkpoint | None:
    if row is None:
        return None
    return Checkpoint.model_validate(json.loads(row[0]))
