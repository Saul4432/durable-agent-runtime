"""Control-flow signals and error types.

``Interrupt`` is not an error — it is how a step *deliberately* pauses a run
to wait for a human (approval, extra input). The engine catches it, persists
the run as ``suspended``, and returns; a later ``resume(run_id, value)``
re-invokes the same step with ``ctx.resume_value`` set.
"""

from __future__ import annotations

from typing import Any


class Interrupt(Exception):
    """Raised by a step to suspend the run and request human input.

    The ``payload`` is persisted on the checkpoint and returned to the caller,
    so a UI can show *why* the run paused (e.g. the amount awaiting approval).
    """

    def __init__(self, payload: dict[str, Any] | None = None) -> None:
        super().__init__("run suspended awaiting input")
        self.payload: dict[str, Any] = payload or {}


class DurableError(Exception):
    """Base class for runtime errors (distinct from step business errors)."""


class RunNotFound(DurableError):
    def __init__(self, run_id: str) -> None:
        super().__init__(f"no run with id {run_id!r}")
        self.run_id = run_id


class DuplicateVersion(DurableError):
    """A store rejected a checkpoint whose (run_id, version) already exists."""


class StepFailed(DurableError):
    """A step exhausted its retries; the run is persisted as ``failed``."""

    def __init__(self, run_id: str, step_name: str, cause: BaseException) -> None:
        super().__init__(f"step {step_name!r} failed in run {run_id!r}: {cause}")
        self.run_id = run_id
        self.step_name = step_name
        self.cause = cause


class WorkflowMismatch(DurableError):
    """Resuming/forking a run under a workflow it wasn't created with."""
