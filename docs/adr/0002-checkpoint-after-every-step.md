# ADR-0002: Checkpoint after every step; the engine takes no wall-clock decisions

**Status:** accepted · **Date:** 2026-08-02

## Context

For resume to be correct, the engine must know *exactly* which steps already
ran, and must never re-run a completed one (re-running a side-effecting step —
charge a card, send an email — on resume is a data-corruption bug). It also
must be testable: a durability engine whose behaviour depends on timing can't
be verified deterministically.

## Decision

The engine checkpoints **after every step**, and makes no decisions from the
wall clock — ordering is the monotonic `version` counter alone. On resume,
execution restarts from the persisted state at the correct index, so steps
before it are never invoked. The test suite proves this by recording every
step call and asserting completed steps are absent on resume, fork, and
crash-recovery.

## Consequences

- The central guarantee ("a completed step never runs twice") is enforced by
  construction and directly tested.
- Runs are fully reproducible, so the whole suite runs offline with no flakiness.
- A step must be the unit of idempotency: side effects belong *inside* one
  step, so that step either fully completes (and checkpoints) or is retried
  from its start. This is documented as the one rule a step author must follow.
