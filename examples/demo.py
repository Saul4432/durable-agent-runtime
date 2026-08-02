"""Offline demo: a refund workflow that survives crashes and pauses for humans.

python examples/demo.py
"""

from __future__ import annotations

from dagr import Context, Interrupt, RunStatus, SqliteStore, Workflow

wf = Workflow("refund")


@wf.step()
def validate(state: dict, ctx: Context) -> dict:
    if state["amount"] <= 0:
        raise ValueError("amount must be positive")
    return {"validated": True}


@wf.step()
def approve(state: dict, ctx: Context) -> dict:
    if state["amount"] > 100 and ctx.resume_value is None:
        raise Interrupt({"reason": "amount over 100", "amount": state["amount"]})
    return {"approved_by": ctx.resume_value or "auto"}


@wf.step()
def execute(state: dict, ctx: Context) -> dict:
    return {"refunded": state["amount"]}


def main() -> None:
    store = SqliteStore(":memory:")

    print("1) refund pequeño (auto-aprobado, completa de una):")
    r = wf.run("small", {"amount": 40}, store)
    print(f"   status={r.status.value} refunded={r.state.get('refunded')}")

    print("2) refund grande (se suspende esperando a un humano):")
    r = wf.run("big", {"amount": 500}, store)
    print(f"   status={r.status.value} interrupt={r.interrupt}")

    print("3) un humano aprueba -> resume continua SIN repetir validate:")
    r = wf.resume("big", store, resume_value="saul")
    print(
        f"   status={r.status.value} approved_by={r.state['approved_by']} "
        f"refunded={r.state['refunded']}"
    )

    print("4) historial completo (time-travel disponible en cada versión):")
    for cp in store.history("big"):
        marker = " <- suspendido aquí" if cp.status is RunStatus.suspended else ""
        print(f"   v{cp.version} {cp.step_name:>10} [{cp.status.value}]{marker}")

    print("5) fork desde justo después de validate, con otro importe aprobado:")
    r = wf.fork("big", at_version=1, new_run_id="big-fork", store=store)
    print(f"   nuevo run status={r.status.value} state={r.state}")


if __name__ == "__main__":
    main()
