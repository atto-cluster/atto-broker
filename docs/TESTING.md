# Testing

This repo is qualified by a Rust contract model plus an Atto fixture, per
the mandatory language policy in README.md: Rust and Atto are the only
implementation and testing languages, negative cases are required, skipped
cases never count as passing, and runs record exact revisions and outcomes.

## How to run

```bash
cargo test --all-targets
```

The CI contract workflow (`.github/workflows/contract.yml`) runs the same
command on every push and pull request.

## Rust contract model — `tests/model.rs`

A std-only model of the broker contract: bounded live subscriptions with
slot and byte credit, admission vs processing acknowledgments, replay from
a durable log, and at-least-once duplicate delivery. Each rule carries a
positive and a negative case:

- `admission_is_bounded_and_distinct_from_processing` — admission spends
  slot/byte credit; processing acknowledgment is a separate fact.
- `slow_consumer_gets_backpressure_not_unbounded_growth` — a full queue
  applies backpressure; it never grows without bound.
- `restart_replays_from_the_log` — a restarted broker replays from the
  durable log from the committed position.
- `seeded_replay_conserves_admitted_messages` — seeded replay conserves
  the admitted count (duplicates allowed, drops are not).

Seeded tests use a deterministic LCG so a failure is replayable from the
same seed.

## Atto fixture — `atto/broker.atto` (executed)

The same rules expressed in Atto. `atto/run.atto` drives every contract
function in the fixture — one positive and one negative case per function —
each scoring a bit (1, 2, 4, … 128); the exported `main` returns the sum of
passing-case bits. `tests/atto.rs` compiles the fixture with the Atto
compiler (`atto-compiler-browser`, dev-dependency pinned to
`atto-lang/atto-source.rs` rev `a034f20bbf1821848e59a424dc2b8dbd0a371860`)
via `compile_with_imports` rooted at `atto/`, instantiates the result in
Wasmtime 29, and asserts the score.

Outcome: **passed** — score 255 (all 8 cases: 1+2+4+8+16+32+64+128), on
branch `cluster/fixture-exec`. Skipped cases never count as passing; this
run executes every case.

## Qualification areas

README.md names: broker loss, reconnect and slow consumers. Covered today
by the bounded-admission and replay cases; the remaining gaps (federation,
sharded-consensus durable partitions) are tracked as issues in this repo.
