from __future__ import annotations

import pytest

from dagr import (
    Context,
    InMemoryStore,
    RunNotFound,
    RunStatus,
    SqliteStore,
    StepFailed,
    Store,
    Workflow,
)
from tests.conftest import approval_workflow, flaky_workflow, linear_workflow


def test_linear_run_completes_in_order(store: Store) -> None:
    calls: list[str] = []
    result = linear_workflow(calls).run("r1", {"n": 0}, store)
    assert result.is_done
    assert result.state == {"n": 1, "loaded": True, "saved": True}
    assert calls == ["load", "transform", "save"]


def test_every_step_is_checkpointed(store: Store) -> None:
    calls: list[str] = []
    linear_workflow(calls).run("r1", {"n": 0}, store)
    versions = [c.version for c in store.history("r1")]
    # v0 initial + 3 running + 1 completed
    assert versions == [0, 1, 2, 3, 4]
    assert store.history("r1")[-1].status is RunStatus.completed


def test_completed_run_resume_is_idempotent(store: Store) -> None:
    calls: list[str] = []
    wf = linear_workflow(calls)
    wf.run("r1", {"n": 0}, store)
    calls.clear()
    again = wf.resume("r1", store)
    assert again.is_done
    assert calls == []  # nothing re-run


def test_interrupt_suspends_and_persists_payload(store: Store) -> None:
    calls: list[str] = []
    result = approval_workflow(calls).run("r1", {"amount": 500}, store)
    assert result.needs_input
    assert result.status is RunStatus.suspended
    assert result.interrupt == {"reason": "amount over 100", "amount": 500}
    assert calls == ["validate", "approve"]  # execute NOT reached


def test_resume_after_interrupt_reruns_only_the_waiting_step(store: Store) -> None:
    calls: list[str] = []
    wf = approval_workflow(calls)
    wf.run("r1", {"amount": 500}, store)
    calls.clear()
    result = wf.resume("r1", store, resume_value="saul")
    assert result.is_done
    assert result.state["approved_by"] == "saul"
    assert result.state["refunded"] == 500
    # validate already done -> not re-run; approve re-run once, then execute
    assert calls == ["approve", "execute"]


def test_small_refund_auto_approves_without_interrupt(store: Store) -> None:
    calls: list[str] = []
    result = approval_workflow(calls).run("r1", {"amount": 50}, store)
    assert result.is_done
    assert result.state["approved_by"] == "auto"


def test_retry_reruns_only_the_failing_step(store: Store) -> None:
    calls: list[str] = []
    result = flaky_workflow(calls, fail_times=2).run("r1", {}, store)
    assert result.is_done
    assert calls == ["first", "middle:1", "middle:2", "middle:3", "last"]


def test_exhausted_retries_persist_failed_and_raise(store: Store) -> None:
    calls: list[str] = []
    wf = flaky_workflow(calls, fail_times=99)
    with pytest.raises(StepFailed, match="middle"):
        wf.run("r1", {}, store)
    latest = store.latest("r1")
    assert latest is not None and latest.status is RunStatus.failed
    assert latest.error is not None and "RuntimeError" in latest.error


def test_resume_after_failure_retries_from_the_failed_step(store: Store) -> None:
    # simulate: fail hard once (retries exhausted at 1 attempt), then a resume
    wf = Workflow("selfheal")
    state_box = {"fail": True}
    seen: list[str] = []

    @wf.step()
    def a(state: dict, ctx: Context) -> dict:
        seen.append("a")
        return {"a": 1}

    @wf.step()
    def b(state: dict, ctx: Context) -> dict:
        seen.append("b")
        if state_box["fail"]:
            raise ValueError("boom")
        return {"b": 2}

    with pytest.raises(StepFailed):
        wf.run("r1", {}, store)
    assert seen == ["a", "b"]
    state_box["fail"] = False  # the transient condition clears
    seen.clear()
    result = wf.resume("r1", store)
    assert result.is_done
    assert seen == ["b"]  # 'a' not re-run; only 'b' retried


def test_crash_between_steps_resumes_from_next(store: Store) -> None:
    """Simulate a crash: only the first two checkpoints exist, resume finishes."""
    calls: list[str] = []
    wf = linear_workflow(calls)
    # manually run only until 'load' committed by monkeypatching is overkill;
    # instead: run fully, then truncate history to emulate a crash mid-run.
    wf.run("r1", {"n": 0}, store)
    # rebuild a store containing only up to the 'transform' running checkpoint
    truncated = InMemoryStore()
    for cp in store.history("r1")[:3]:  # v0 start, v1 load, v2 transform
        truncated.put(cp)
    calls.clear()
    result = wf.resume("r1", truncated)
    assert result.is_done
    assert calls == ["save"]  # load+transform already checkpointed


def test_run_twice_rejected(store: Store) -> None:
    calls: list[str] = []
    wf = linear_workflow(calls)
    wf.run("r1", {"n": 0}, store)
    with pytest.raises(ValueError, match="already exists"):
        wf.run("r1", {"n": 0}, store)


def test_resume_unknown_run_raises(store: Store) -> None:
    with pytest.raises(RunNotFound):
        linear_workflow([]).resume("ghost", store)


def test_empty_workflow_rejected(store: Store) -> None:
    with pytest.raises(ValueError, match="no steps"):
        Workflow("empty").run("r1", {}, store)


def test_duplicate_step_name_rejected() -> None:
    wf = Workflow("dup")

    @wf.step(name="x")
    def a(state: dict, ctx: Context) -> dict:
        return {}

    with pytest.raises(ValueError, match="duplicate step name"):

        @wf.step(name="x")
        def b(state: dict, ctx: Context) -> dict:
            return {}


def test_durability_survives_sqlite_roundtrip() -> None:
    calls: list[str] = []
    store = SqliteStore(":memory:")
    wf = approval_workflow(calls)
    first = wf.run("r1", {"amount": 250}, store)
    assert first.needs_input
    calls.clear()
    done = wf.resume("r1", store, resume_value="manager")
    assert done.is_done and done.state["approved_by"] == "manager"
    assert calls == ["approve", "execute"]
