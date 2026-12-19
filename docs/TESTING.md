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

## Atto fixture — `atto/broker.atto`

The same rules expressed in Atto. Marked NOT_EXECUTED: the Atto backend
for this repo is not yet verified, so the fixture is a written contract,
not a passing test, until a backend runs it. Outcomes will be recorded
here with the exact revision.

## Qualification areas

README.md names: broker loss, reconnect and slow consumers. Covered today
by the bounded-admission and replay cases; the remaining gaps (federation,
sharded-consensus durable partitions) are tracked as issues in this repo.
