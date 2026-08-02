"""The durable execution engine.

A ``Workflow`` is an ordered list of steps. Running it threads a JSON state
through the steps, **checkpointing after every one**. The three durability
guarantees fall out of that single discipline:

* **Resume after crash/failure** — ``resume(run_id)`` reads the latest
  checkpoint and continues; already-completed steps are never re-run, because
  execution starts from the persisted state at the right index.
* **Human-in-the-loop** — a step raises ``Interrupt(payload)`` to pause; the
  run persists as ``suspended``; ``resume(run_id, value)`` re-invokes that
  step with ``ctx.resume_value`` set.
* **Time-travel** — ``fork(run_id, at_version)`` seeds a new run from any past
  checkpoint and continues, so you can replay from a point with changed
  behaviour.

Determinism first: the engine takes no wall-clock decisions; ordering is a
per-run monotonic ``version`` counter, so runs are reproducible and testable.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from dagr.errors import (
    Interrupt,
    RunNotFound,
    StepFailed,
    WorkflowMismatch,
)
from dagr.models import Checkpoint, RetryPolicy, RunResult, RunStatus
from dagr.store import Store


@dataclass
class Context:
    """Passed to every step invocation."""

    run_id: str
    step_name: str
    attempt: int  # 1-based; increments on retry
    #: set only on the first step re-run after ``resume(run_id, value)``
    resume_value: Any = None


StepFn = Callable[[dict[str, Any], Context], dict[str, Any]]


@dataclass
class Step:
    name: str
    fn: StepFn
    retry: RetryPolicy = field(default_factory=RetryPolicy)


class Workflow:
    """A named, ordered pipeline of durable steps."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.steps: list[Step] = []

    def step(
        self,
        name: str | None = None,
        retry: RetryPolicy | None = None,
    ) -> Callable[[StepFn], StepFn]:
        """Decorator registering a step. Order of registration = order of run."""

        def register(fn: StepFn) -> StepFn:
            step_name = name or fn.__name__
            if any(s.name == step_name for s in self.steps):
                raise ValueError(f"duplicate step name: {step_name!r}")
            self.steps.append(Step(step_name, fn, retry or RetryPolicy()))
            return fn

        return register

    # ── public API ──────────────────────────────────────────────────────────

    def run(self, run_id: str, initial_state: dict[str, Any], store: Store) -> RunResult:
        """Start a new run from scratch."""
        if store.latest(run_id) is not None:
            raise ValueError(f"run {run_id!r} already exists; use resume()")
        if not self.steps:
            raise ValueError("workflow has no steps")
        self._checkpoint(store, run_id, 0, -1, "__start__", RunStatus.running, initial_state)
        return self._execute(store, run_id, start_index=0, state=dict(initial_state))

    def resume(self, run_id: str, store: Store, resume_value: Any = None) -> RunResult:
        """Continue a suspended, failed, or crashed run."""
        latest = store.latest(run_id)
        if latest is None:
            raise RunNotFound(run_id)
        if latest.status is RunStatus.completed:
            return self._result(latest)  # idempotent

        if latest.status in (RunStatus.suspended, RunStatus.failed):
            start = latest.step_index  # that step did not complete: re-run it
        else:  # running — the step at step_index completed; go to the next
            start = latest.step_index + 1
        return self._execute(store, run_id, start, dict(latest.state), resume_value)

    def fork(
        self,
        run_id: str,
        at_version: int,
        new_run_id: str,
        store: Store,
    ) -> RunResult:
        """Time-travel: seed ``new_run_id`` from a past checkpoint and continue.

        Replays from the step *after* the forked checkpoint's step, using the
        forked state — so a changed step implementation can be explored without
        touching the original run.
        """
        source = store.at_version(run_id, at_version)
        if source is None:
            raise RunNotFound(f"{run_id}@{at_version}")
        if store.latest(new_run_id) is not None:
            raise ValueError(f"fork target {new_run_id!r} already exists")
        self._checkpoint(
            store,
            new_run_id,
            0,
            source.step_index,
            "__fork__",
            RunStatus.running,
            source.state,
        )
        return self._execute(store, new_run_id, source.step_index + 1, dict(source.state))

    # ── core loop ────────────────────────────────────────────────────────────

    def _execute(
        self,
        store: Store,
        run_id: str,
        start_index: int,
        state: dict[str, Any],
        resume_value: Any = None,
    ) -> RunResult:
        for index in range(start_index, len(self.steps)):
            step = self.steps[index]
            attempt = 0
            while True:
                attempt += 1
                ctx = Context(
                    run_id=run_id,
                    step_name=step.name,
                    attempt=attempt,
                    resume_value=resume_value if index == start_index else None,
                )
                try:
                    update = step.fn(state, ctx)
                except Interrupt as interrupt:
                    return self._suspend(store, run_id, index, step.name, state, interrupt.payload)
                except Exception as exc:
                    if step.retry.should_retry(exc, attempt):
                        continue
                    self._fail(store, run_id, index, step.name, state, exc)
                    raise StepFailed(run_id, step.name, exc) from exc
                state = {**state, **update}
                self._checkpoint(
                    store,
                    run_id,
                    self._next_version(store, run_id),
                    index,
                    step.name,
                    RunStatus.running,
                    state,
                )
                resume_value = None
                break
        final = self._checkpoint(
            store,
            run_id,
            self._next_version(store, run_id),
            len(self.steps) - 1,
            self.steps[-1].name,
            RunStatus.completed,
            state,
        )
        return self._result(final)

    # ── checkpoint helpers ───────────────────────────────────────────────────

    def _suspend(
        self,
        store: Store,
        run_id: str,
        index: int,
        name: str,
        state: dict[str, Any],
        payload: dict[str, Any],
    ) -> RunResult:
        cp = self._checkpoint(
            store,
            run_id,
            self._next_version(store, run_id),
            index,
            name,
            RunStatus.suspended,
            state,
            interrupt=payload,
        )
        return self._result(cp)

    def _fail(
        self,
        store: Store,
        run_id: str,
        index: int,
        name: str,
        state: dict[str, Any],
        exc: BaseException,
    ) -> None:
        self._checkpoint(
            store,
            run_id,
            self._next_version(store, run_id),
            index,
            name,
            RunStatus.failed,
            state,
            error=f"{type(exc).__name__}: {exc}",
        )

    def _checkpoint(
        self,
        store: Store,
        run_id: str,
        version: int,
        step_index: int,
        step_name: str,
        status: RunStatus,
        state: dict[str, Any],
        interrupt: dict[str, Any] | None = None,
        error: str | None = None,
    ) -> Checkpoint:
        cp = Checkpoint(
            run_id=run_id,
            version=version,
            step_index=step_index,
            step_name=step_name,
            status=status,
            state=dict(state),
            interrupt=interrupt,
            error=error,
        )
        store.put(cp)
        return cp

    @staticmethod
    def _next_version(store: Store, run_id: str) -> int:
        latest = store.latest(run_id)
        return 0 if latest is None else latest.version + 1

    @staticmethod
    def _result(cp: Checkpoint) -> RunResult:
        return RunResult(
            run_id=cp.run_id,
            status=cp.status,
            state=cp.state,
            version=cp.version,
            interrupt=cp.interrupt,
            error=cp.error,
        )


def ensure_same_workflow(expected: str, checkpoint_name: str) -> None:
    """Guard used by callers that persist the workflow name out of band."""
    if expected != checkpoint_name:
        raise WorkflowMismatch(f"expected {expected!r}, got {checkpoint_name!r}")
