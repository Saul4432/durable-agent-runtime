# ADR-0003: A tiny store interface, certified by a shared conformance suite

**Status:** accepted · **Date:** 2026-08-02

## Context

Persistence is where durable runtimes actually get deployed — teams need
SQLite for a prototype, Postgres or Redis in production. If each backend
reimplements subtle invariants (version uniqueness, ordering, run isolation)
by hand, they drift, and durability silently breaks in exactly the backend
that matters.

## Decision

The `Store` interface is **five methods** (`put`, `latest`, `at_version`,
`history`, `run_ids`), and the invariants are captured once in an importable
`StoreContract` pytest suite. Any backend certifies itself by subclassing it
and implementing `make_store` — pytest then collects the whole shared suite.
Both shipped stores (`InMemoryStore`, `SqliteStore`) pass it; `SqliteStore`
pushes the duplicate-version invariant down to a `PRIMARY KEY (run_id,
version)` so the database enforces it. Pattern borrowed from LangGraph's
checkpoint-conformance package.

## Consequences

- Writing a new backend is implementing five methods and running one test
  block — the correctness bar is shared, not re-derived.
- The interface stays small on purpose; richer queries (list by status,
  pagination) are the caller's concern, layered on top of `history`.
- Trade-off: five methods can't express server-side filtering, so very large
  deployments may want a fatter interface. Deliberately deferred until a real
  need appears rather than speculated into the contract.
