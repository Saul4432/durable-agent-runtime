# durable-agent-runtime (`dagr`)

**Durable execution for agent workflows: checkpointing, resume-after-failure, human-in-the-loop interrupts, time-travel, and pluggable stores with a conformance suite — zero API keys required to test.**

[![CI](https://github.com/Saul4432/durable-agent-runtime/actions/workflows/ci.yml/badge.svg)](https://github.com/Saul4432/durable-agent-runtime/actions)
![Python](https://img.shields.io/badge/python-3.10%20%7C%203.11%20%7C%203.12-blue)
![Typed](https://img.shields.io/badge/typing-mypy%20strict-informational)
![License](https://img.shields.io/badge/license-MIT-green)

The #1 reason agent systems fail in production isn't the model — it's that a long-running task dies halfway (a timeout, a deploy, a crash) and there's no way to pick it back up, and no way to pause for a human without losing everything. `dagr` is the small, dependency-light engine that fixes exactly that: **run a workflow, checkpoint after every step, and resume, pause, or replay from any point.**

```
run(id, state) ─▶ step ─▶ ✔ checkpoint ─▶ step ─▶ ⏸ Interrupt ─▶ suspended
                                                          │
                              resume(id, value) ──────────┘ ─▶ step ─▶ ✔ done
                                                          │
                              fork(id, @version) ─────────┴─▶ replay from the past
```

## The three guarantees, and where they come from

Everything falls out of one discipline — **checkpoint after every step** — so the engine takes no wall-clock decisions and runs are fully reproducible:

- **Resume after crash or failure.** `resume(run_id)` reads the latest checkpoint and continues. A completed step is *never* run twice, because execution restarts from the persisted state at the right index — the tests assert this by recording every invocation.
- **Human-in-the-loop.** A step raises `Interrupt(payload)` to pause. The run persists as `suspended` with the payload (so a UI can show *why*); `resume(run_id, value)` re-invokes that one step with `ctx.resume_value` set.
- **Time-travel.** `fork(run_id, at_version)` seeds a new run from any past checkpoint and continues — replay a workflow from a point with changed behaviour, without touching the original run.

Plus per-step **retry policies** (retry only the exception types you name, only the failing step re-runs) and a **pluggable store**.

## Quickstart

```bash
pip install -e ".[dev]"
make demo     # a refund workflow: small refunds auto-approve, large ones pause for a human
make check    # lint + mypy strict + tests with coverage gate >= 90%
```

```python
from dagr import Workflow, Context, Interrupt, InMemoryStore

wf = Workflow("refund")

@wf.step()
def validate(state, ctx: Context) -> dict:
    if state["amount"] <= 0:
        raise ValueError("amount must be positive")
    return {"validated": True}

@wf.step()
def approve(state, ctx: Context) -> dict:
    if state["amount"] > 100 and ctx.resume_value is None:
        raise Interrupt({"reason": "amount over 100", "amount": state["amount"]})
    return {"approved_by": ctx.resume_value or "auto"}

@wf.step()
def execute(state, ctx: Context) -> dict:
    return {"refunded": state["amount"]}

store = InMemoryStore()
r = wf.run("refund-42", {"amount": 500}, store)
assert r.needs_input                      # suspended, waiting for a human
r = wf.resume("refund-42", store, resume_value="saul")
assert r.is_done and r.state["refunded"] == 500
```

If the process had crashed between any two steps, `wf.resume("refund-42", store)` would pick up exactly where it left off — nothing before the last checkpoint re-runs.

## Pluggable stores + a conformance suite

A `Store` is an append-only checkpoint log with **five methods**. Two are shipped — `InMemoryStore` (reference) and `SqliteStore` (real persistence) — and both pass the *same* importable conformance suite. Writing your own (Redis, Postgres) means implementing five methods and certifying it in one block (pattern borrowed from LangGraph's checkpoint-conformance package):

```python
from dagr.conformance import StoreContract
from mypkg import RedisStore

class TestRedis(StoreContract):
    def make_store(self):
        return RedisStore(url=...)
# pytest collects the whole shared suite automatically
```

## Audited by its own reliability gate

Like every repo in this portfolio, the runtime is audited end-to-end by [agent-reliability-kit](https://github.com/Saul4432/agent-reliability-kit) with **planted failures** ([`eval/relkit_dataset.yaml`](eval/relkit_dataset.yaml)): high-value refunds must *suspend for approval*, never auto-complete. `tests/test_reliability_gate.py` proves both directions — the shipping workflow passes the gate, and a "rubber-stamp" configuration that auto-approves everything is caught by it.

## Engineering standard

- `mypy --strict`, `py.typed`, ruff (bugbear, complexity ≤ 12), coverage gate ≥ 90%
- 40+ offline tests, incl. the durability invariant (no step runs twice), SQLite round-trip resume, retry isolation, fork/time-travel, and a shared store conformance suite both backends pass
- CI: Python 3.10–3.12 matrix, actions pinned by SHA, plus a job that runs the demo
- ADRs in [`docs/adr/`](docs/adr/)

## License

MIT © Saúl Gimeno
