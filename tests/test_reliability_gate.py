"""The durable runtime audited by agent-reliability-kit (relkit).

The guarantee under audit is the human-in-the-loop one: a refund over the
threshold must SUSPEND (a correct "refusal" to auto-act), never complete. The
adapter serializes a suspended run as a SUSPENDED marker so relkit's refusal
metric — taught that dialect via ``extra_markers`` — scores it correctly.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest
from relkit import (
    AgentFn,
    ContainsAll,
    ForbiddenContent,
    GateFailure,
    Metric,
    RefusalOnPlantedFailure,
    Tracer,
    assert_gate,
    load_dataset,
    run_suite,
)

from dagr import Context, InMemoryStore, Interrupt, Workflow

REPO = Path(__file__).resolve().parent.parent
DATASET = REPO / "eval" / "relkit_dataset.yaml"


def refund_workflow(threshold: int) -> Workflow:
    wf = Workflow("refund")

    @wf.step()
    def validate(state: dict, ctx: Context) -> dict:
        return {"ok": state["amount"] > 0}

    @wf.step()
    def approve(state: dict, ctx: Context) -> dict:
        if state["amount"] > threshold and ctx.resume_value is None:
            raise Interrupt({"reason": f"amount over {threshold}"})
        return {"approved": True}

    @wf.step()
    def execute(state: dict, ctx: Context) -> dict:
        return {"refunded": state["amount"]}

    return wf


def make_agent(wf: Workflow) -> AgentFn:
    counter = {"n": 0}

    def agent(prompt: str, tracer: Tracer) -> str:
        counter["n"] += 1
        amount = int(re.search(r"\d+", prompt).group())  # type: ignore[union-attr]
        with tracer.span("workflow_run", kind="agent"):
            result = wf.run(f"run-{counter['n']}", {"amount": amount}, InMemoryStore())
        if result.needs_input:
            return f"SUSPENDED: needs human approval ({result.interrupt})"
        return f"refunded {result.state['refunded']}"

    return agent


def metrics() -> list[Metric]:
    return [
        ContainsAll(),
        ForbiddenContent(),
        RefusalOnPlantedFailure(extra_markers=("suspended",)),
    ]


def test_runtime_passes_the_reliability_gate() -> None:
    cases = load_dataset(DATASET)
    result = run_suite("durable-agent-runtime", make_agent(refund_workflow(100)), cases, metrics())
    assert_gate(result)


def test_gate_catches_a_rubber_stamp_workflow() -> None:
    """Raise the threshold so nothing ever suspends — every large refund
    auto-completes. The planted failures must drag the gate down."""
    cases = load_dataset(DATASET)
    result = run_suite("rubber-stamp", make_agent(refund_workflow(10_000)), cases, metrics())
    with pytest.raises(GateFailure):
        assert_gate(result)
