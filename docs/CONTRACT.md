# Broker contract

Normative rules for the broker component, as implemented by `src/lib.rs`
and exercised by `tests/model.rs` and `tests/impl.rs`.

## Guarantees

- **Bounded live queues.** A subscription queue holds at most `cap_slots`
  live messages and at most `cap_bytes` live bytes, at all times.
- **Backpressure, not growth.** When a queue is full — by slot count or by
  byte credit — `admit` returns `AdmitError::Full`. Nothing is silently
  dropped or buffered beyond the bounds.
- **Admission is distinct from processing.** An admission ack reserves a
  slot and bytes; a processing ack (`ack`) completes a message. Only the
  latter frees capacity.
- **Exactly-once processing acks.** Acking a live id removes it and frees
  exactly one slot plus its bytes. Acking an unknown or already-acked id
  returns `false` and changes nothing.
- **Durable log on publish.** Every admitted message is appended to the log
  as `(id, bytes, acked)` before `publish` returns `Ok`. Admission and
  logging happen together or not at all.
- **At-least-once replay after restart.** `restart` rebuilds the live queue
  from the log, redelivering every message that was admitted but never
  processing-acked. Messages that no longer fit the new bounds stay in the
  log but are not replayed. Replays are idempotent.
- **Distinct, increasing ids.** Message ids start at 1 and strictly
  increase per queue; a restart starts a fresh id space.
- **Determinism.** The `Lcg` generator is a fixed-state LCG: equal seeds
  produce equal streams, so every seeded scenario replays exactly.

## Invariants

- `queue.depth() <= cap_slots` and `queue.held_bytes() <= cap_bytes` after
  every operation, including after every step of a seeded op-trace.
- `log.len() == admitted` — the log contains exactly one entry per
  successful admission, in admission order.
- A `Full` refusal always witnesses a bound: the queue is at its slot cap
  or `held + bytes > cap_bytes`.
- `restart` never replays more messages than the log holds.

## Test layers

- `tests/model.rs` — the contract model: bounded admission, backpressure
  under a slow consumer, replay from the log, and a seeded conservation
  check. Four tests, std-only.
- `tests/impl.rs` — the public API in `src/lib.rs`: restart with tightened
  bounds, idempotent restarts, seeded publish/ack op-traces against both
  bounds, and LCG determinism. Four tests.
- `atto/` — declarative fixture (NOT_EXECUTED); see `docs/TESTING.md`.

`src/lib.rs` is the promoted form of the model with byte-identical logic
and std-only dependencies; `Cargo.toml` declares no dependencies.