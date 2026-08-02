"""Both shipped stores must pass the same conformance suite."""

from __future__ import annotations

from dagr import InMemoryStore, SqliteStore, Store
from dagr.conformance import StoreContract


class TestInMemory(StoreContract):
    def make_store(self) -> Store:
        return InMemoryStore()


class TestSqlite(StoreContract):
    def make_store(self) -> Store:
        return SqliteStore(":memory:")
