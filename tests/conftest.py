"""Shared building blocks: workflows with observable side effects.

The ``calls`` list records every step invocation, so tests can assert the
central durability property: *a completed step is never run twice*.
"""

from __future__ import annotations

import pytest

from dagr import Context, InMemoryStore, Interrupt, RetryPolicy, Store, Workflow


@pytest.fixture()
def store() -> Store:
    return InMemoryStore()


def linear_workflow(calls: list[str]) -> Workflow:
    """three deterministic steps that append to state and log their calls."""
    wf = Workflow("linear")

    @wf.step()
    def load(state: dict, ctx: Context) -> dict:
        calls.append("load")
        return {"loaded": True}

    @wf.step()
    def transform(state: dict, ctx: Context) -> dict:
        calls.append("transform")
        return {"n": state.get("n", 0) + 1}

    @wf.step()
    def save(state: dict, ctx: Context) -> dict:
        calls.append("save")
        return {"saved": True}

    return wf


def approval_workflow(calls: list[str]) -> Workflow:
    """A refund flow: high amounts interrupt for human approval."""
    wf = Workflow("refund")

    @wf.step()
    def validate(state: dict, ctx: Context) -> dict:
        calls.append("validate")
        if state["amount"] <= 0:
            raise ValueError("amount must be positive")
        return {"validated": True}

    @wf.step()
    def approve(state: dict, ctx: Context) -> dict:
        calls.append("approve")
        # small refunds auto-approve; large ones need a human
        if state["amount"] > 100 and ctx.resume_value is None:
            raise Interrupt({"reason": "amount over 100", "amount": state["amount"]})
        approver = ctx.resume_value or "auto"
        return {"approved_by": approver}

    @wf.step()
    def execute(state: dict, ctx: Context) -> dict:
        calls.append("execute")
        return {"refunded": state["amount"]}

    return wf


def flaky_workflow(calls: list[str], fail_times: int) -> Workflow:
    """Middle step fails ``fail_times`` before succeeding (for retry tests)."""
    wf = Workflow("flaky")
    attempts = {"n": 0}

    @wf.step()
    def first(state: dict, ctx: Context) -> dict:
        calls.append("first")
        return {"a": 1}

    @wf.step(retry=RetryPolicy(max_attempts=5, retry_on=(RuntimeError,)))
    def middle(state: dict, ctx: Context) -> dict:
        calls.append(f"middle:{ctx.attempt}")
        attempts["n"] += 1
        if attempts["n"] <= fail_times:
            raise RuntimeError("transient")
        return {"b": 2}

    @wf.step()
    def last(state: dict, ctx: Context) -> dict:
        calls.append("last")
        return {"c": 3}

    return wf
