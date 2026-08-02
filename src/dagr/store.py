"""The persistence seam: a ``Store`` is an append-only checkpoint log.

The interface is deliberately tiny — five methods — because the smaller the
contract, the easier it is to implement correctly and to certify with the
conformance suite (see ``dagr.conformance``). ``InMemoryStore`` is the
reference implementation; ``SqliteStore`` proves the same contract survives a
real database.
"""

from __future__ import annotations

from abc import ABC, abstractmethod

from dagr.errors import DuplicateVersion
from dagr.models import Checkpoint


class Store(ABC):
    """Append-only log of checkpoints, keyed by run id then version."""

    @abstractmethod
    def put(self, checkpoint: Checkpoint) -> None:
        """Append a checkpoint. Must raise ``DuplicateVersion`` if
        ``(run_id, version)`` already exists — durability depends on
        versions being unique and monotonic."""

    @abstractmethod
    def latest(self, run_id: str) -> Checkpoint | None:
        """Highest-version checkpoint for a run, or None if unknown."""

    @abstractmethod
    def at_version(self, run_id: str, version: int) -> Checkpoint | None:
        """A specific checkpoint (for fork / time-travel), or None."""

    @abstractmethod
    def history(self, run_id: str) -> list[Checkpoint]:
        """All checkpoints for a run, ordered by ascending version."""

    @abstractmethod
    def run_ids(self) -> list[str]:
        """All known run ids (unordered)."""


class InMemoryStore(Store):
    """Reference store — a dict of run_id -> {version: checkpoint}."""

    def __init__(self) -> None:
        self._runs: dict[str, dict[int, Checkpoint]] = {}

    def put(self, checkpoint: Checkpoint) -> None:
        versions = self._runs.setdefault(checkpoint.run_id, {})
        if checkpoint.version in versions:
            raise DuplicateVersion(
                f"{checkpoint.run_id!r} already has version {checkpoint.version}"
            )
        versions[checkpoint.version] = checkpoint

    def latest(self, run_id: str) -> Checkpoint | None:
        versions = self._runs.get(run_id)
        if not versions:
            return None
        return versions[max(versions)]

    def at_version(self, run_id: str, version: int) -> Checkpoint | None:
        return self._runs.get(run_id, {}).get(version)

    def history(self, run_id: str) -> list[Checkpoint]:
        versions = self._runs.get(run_id, {})
        return [versions[v] for v in sorted(versions)]

    def run_ids(self) -> list[str]:
        return list(self._runs)
