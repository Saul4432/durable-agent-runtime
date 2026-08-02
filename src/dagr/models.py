"""Core data models for the durable runtime.

A run is not a mutable object — it is an append-only sequence of
``Checkpoint`` records. The state at any point in time is a checkpoint;
resuming, forking and time-travel are all just "read a checkpoint and
continue". Everything here is JSON-serializable so any store can persist it.
"""

from __future__ import annotations

from enum import Enum
from typing import Any

from pydantic import BaseModel, Field


class RunStatus(str, Enum):
    """Lifecycle of a run, as recorded on each checkpoint."""

    running = "running"  # a step just completed; more remain
    suspended = "suspended"  # waiting for a human (interrupt) — resumable
    failed = "failed"  # a step exhausted its retries — resumable
    completed = "completed"  # all steps done — terminal, idempotent on resume


class Checkpoint(BaseModel):
    """One immutable snapshot of a run after (or at) a given step.

    ``version`` is a per-run monotonic counter (0 = initial state). ``state``
    is the accumulated workflow state. For ``suspended``/``failed`` the state
    is the input to ``step_index`` (that step did NOT complete); for
    ``running``/``completed`` it is the output of ``step_index``.
    """

    run_id: str
    version: int = Field(ge=0)
    step_index: int  # -1 for the initial checkpoint (version 0)
    step_name: str
    status: RunStatus
    state: dict[str, Any] = Field(default_factory=dict)
    interrupt: dict[str, Any] | None = None  # payload a step raised to pause
    error: str | None = None  # last error for a failed step

    model_config = {"frozen": True}


class RunResult(BaseModel):
    """What ``run``/``resume``/``fork`` return to the caller."""

    run_id: str
    status: RunStatus
    state: dict[str, Any]
    version: int
    interrupt: dict[str, Any] | None = None
    error: str | None = None

    @property
    def is_done(self) -> bool:
        return self.status is RunStatus.completed

    @property
    def needs_input(self) -> bool:
        return self.status is RunStatus.suspended


class RetryPolicy(BaseModel):
    """Per-step retry policy. Retries only the listed exception types."""

    max_attempts: int = Field(default=1, ge=1)
    # stored as a tuple of exception types; excluded from serialization
    retry_on: tuple[type[BaseException], ...] = (Exception,)

    model_config = {"arbitrary_types_allowed": True}

    def should_retry(self, exc: BaseException, attempt: int) -> bool:
        return attempt < self.max_attempts and isinstance(exc, self.retry_on)
