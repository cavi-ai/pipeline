"""Checkpoint and registry stores for workflow runs."""

import sqlite3
from pathlib import Path

from langgraph.checkpoint.sqlite import SqliteSaver

from .reservations import Registry


class SqliteStore:
    """Local SQLite checkpoints, registry rows, and run lock files."""

    def __init__(self, path):
        path = Path(path).absolute()
        path.parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        self.store_dir = path.parent.resolve(strict=True)
        self.lock_dir = path.parent / f"{path.name}.locks"
        self.lock_dir.mkdir(exist_ok=True)
        self._db = sqlite3.connect(path, check_same_thread=False, timeout=30)
        self.saver = SqliteSaver(self._db)
        self.saver.setup()

    def registry(self, *, workspace=None) -> Registry:
        return Registry(self.path, workspace=workspace)

    def close(self):
        self._db.close()


def open_store(store):
    """Return ``store`` when it already is a store adapter, otherwise open SQLite at that path."""
    if isinstance(store, SqliteStore):
        return store
    return SqliteStore(store)
