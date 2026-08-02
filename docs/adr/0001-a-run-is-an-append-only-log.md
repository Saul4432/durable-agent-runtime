# ADR-0001: A run is an append-only checkpoint log, not a mutable object

**Status:** accepted · **Date:** 2026-08-02

## Context

Durable execution needs three features that are usually bolted on separately
and inconsistently: resume-after-failure, human-in-the-loop pause/resume, and
time-travel/replay. Modelling a run as a mutable object with a "current state"
makes all three awkward — resume has to reconstruct history, and time-travel
is impossible because the past has been overwritten.

## Decision

A run **is** an ordered, append-only sequence of immutable `Checkpoint`
records (`frozen=True`), one per step, keyed by a per-run monotonic `version`.
"The state" is just the latest checkpoint. Resume reads the latest and
continues; time-travel reads any past version; human-in-the-loop is a
checkpoint with `status=suspended`. One data model, three features.

## Consequences

- All three durability features are the *same* operation ("read a checkpoint,
  continue from an index") — less code, fewer edge cases.
- Full audit trail for free: `history(run_id)` shows every state the run passed
  through.
- Cost: storage grows with steps, not just final state. Acceptable for
  agent-length workflows; a compaction policy is future work (noted in the
  README's honest-limitations spirit).
