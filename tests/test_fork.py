"""Time-travel: fork a run from a past checkpoint and continue differently."""

from __future__ import annotations

import pytest

from dagr import Context, RunNotFound, Store, Workflow


def build(multiplier: int, calls: list[str]) -> Workflow:
    wf = Workflow("compute")

    @wf.step()
    def seed(state: dict, ctx: Context) -> dict:
        calls.append("seed")
        return {"x": 10}

    @wf.step()
    def scale(state: dict, ctx: Context) -> dict:
        calls.append("scale")
        return {"x": state["x"] * multiplier}

    @wf.step()
    def finish(state: dict, ctx: Context) -> dict:
        calls.append("finish")
        return {"result": state["x"]}

    return wf


def test_fork_replays_from_a_past_checkpoint(store: Store) -> None:
    calls: list[str] = []
    original = build(2, calls).run("orig", {}, store)
    assert original.state["result"] == 20

    # fork from the checkpoint right after 'seed' (version 1) with a new engine
    # whose 'scale' multiplies by 5 instead of 2
    calls.clear()
    forked = build(5, calls).fork("orig", at_version=1, new_run_id="fork", store=store)
    assert forked.is_done
    assert forked.state["result"] == 50  # 10 * 5
    assert calls == ["scale", "finish"]  # 'seed' NOT re-run; used forked state


def test_fork_preserves_the_original_run(store: Store) -> None:
    calls: list[str] = []
    build(2, calls).run("orig", {}, store)
    build(5, calls).fork("orig", at_version=1, new_run_id="fork", store=store)
    orig_latest = store.latest("orig")
    assert orig_latest is not None and orig_latest.state["result"] == 20


def test_fork_from_missing_version_raises(store: Store) -> None:
    build(2, []).run("orig", {}, store)
    with pytest.raises(RunNotFound):
        build(2, []).fork("orig", at_version=99, new_run_id="fork", store=store)


def test_fork_target_collision_rejected(store: Store) -> None:
    build(2, []).run("orig", {}, store)
    build(2, []).run("taken", {}, store)
    with pytest.raises(ValueError, match="already exists"):
        build(2, []).fork("orig", at_version=1, new_run_id="taken", store=store)


def test_history_lets_you_inspect_every_state(store: Store) -> None:
    build(2, []).run("orig", {}, store)
    states = [cp.state.get("x") for cp in store.history("orig")]
    # v0 start {} , seed -> 10, scale -> 20, finish (x unchanged 20), completed 20
    assert states == [None, 10, 20, 20, 20]
