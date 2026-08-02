"""A reusable conformance suite for ``Store`` implementations.

Pattern borrowed from LangGraph's checkpoint-conformance package: any store —
including one *you* write — certifies itself by subclassing ``StoreContract``
and implementing ``make_store``. Import it in your test module and pytest
collects the shared tests automatically.

    from dagr.conformance import StoreContract
    from mypkg import RedisStore

    class TestRedis(StoreContract):
        def make_store(self):
            return RedisStore(...)
"""

from __future__ import annotations

from abc import ABC, abstractmethod

import pytest

from dagr.errors import DuplicateVersion
from dagr.models import Checkpoint, RunStatus
from dagr.store import Store


def _cp(run_id: str, version: int, **kw: object) -> Checkpoint:
    return Checkpoint(
        run_id=run_id,
        version=version,
        step_index=kw.get("step_index", version - 1),  # type: ignore[arg-type]
        step_name=kw.get("step_name", f"s{version}"),  # type: ignore[arg-type]
        status=kw.get("status", RunStatus.running),  # type: ignore[arg-type]
        state=kw.get("state", {"v": version}),  # type: ignore[arg-type]
    )


class StoreContract(ABC):
    """Subclass in a test module and implement ``make_store``."""

    @abstractmethod
    def make_store(self) -> Store:
        """Return a fresh, empty store."""

    def test_unknown_run_returns_none(self) -> None:
        store = self.make_store()
        assert store.latest("missing") is None
        assert store.at_version("missing", 0) is None
        assert store.history("missing") == []

    def test_put_and_latest(self) -> None:
        store = self.make_store()
        store.put(_cp("r", 0))
        store.put(_cp("r", 1))
        latest = store.latest("r")
        assert latest is not None and latest.version == 1

    def test_latest_is_highest_version_not_last_written(self) -> None:
        store = self.make_store()
        store.put(_cp("r", 0))
        store.put(_cp("r", 2))
        store.put(_cp("r", 1))  # out-of-order write
        latest = store.latest("r")
        assert latest is not None and latest.version == 2

    def test_history_is_ordered_by_version(self) -> None:
        store = self.make_store()
        for v in (2, 0, 1):
            store.put(_cp("r", v))
        assert [c.version for c in store.history("r")] == [0, 1, 2]

    def test_at_version_retrieves_exact_checkpoint(self) -> None:
        store = self.make_store()
        store.put(_cp("r", 0, state={"marker": "zero"}))
        store.put(_cp("r", 1, state={"marker": "one"}))
        got = store.at_version("r", 0)
        assert got is not None and got.state == {"marker": "zero"}

    def test_duplicate_version_is_rejected(self) -> None:
        store = self.make_store()
        store.put(_cp("r", 0))
        with pytest.raises(DuplicateVersion):
            store.put(_cp("r", 0))

    def test_runs_are_isolated(self) -> None:
        store = self.make_store()
        store.put(_cp("a", 0))
        store.put(_cp("b", 0))
        store.put(_cp("b", 1))
        assert store.latest("a") is not None and store.latest("a").version == 0  # type: ignore[union-attr]
        assert store.latest("b") is not None and store.latest("b").version == 1  # type: ignore[union-attr]
        assert set(store.run_ids()) == {"a", "b"}

    def test_state_roundtrips_faithfully(self) -> None:
        store = self.make_store()
        nested = {"items": [1, 2, {"k": "v"}], "flag": True, "n": None}
        store.put(_cp("r", 0, state=nested))
        got = store.at_version("r", 0)
        assert got is not None and got.state == nested
