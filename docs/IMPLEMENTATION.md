# atto-broker: implementation contract

Status: proposed, not executed.

## Responsibilities

Bounded live subscriptions; durable delivery delegated to streams; distinguish admission from processing acknowledgments. Acceptance: slow consumer, broker restart, duplicate delivery.

## Integration

Reuse the common Atto wire protocol, Proxy actors, Theatre, Ensemble and Director. Keep transport, admission, durability and processing outcomes distinct. Use explicit resource bounds and typed errors. Do not introduce a parallel actor identity or supervision system.

## Required deployment matrix

Native-only, OCI-only and mixed native/OCI nodes must use identical protocol semantics. Native launch must not require a container runtime. Test actual separate processes, restart and rejoin, and record exact revisions and outcomes.

## Implementation gates

1. Define typed interfaces and versioned wire contracts.
2. Implement a bounded Rust or Atto reference library with positive and negative unit tests.
3. Integrate with actual cluster processes and mixed compiler backends.
4. Record failure recovery, resource bounds and compatibility evidence before release.

Only Rust and Atto are approved for implementation and executable testing. No skipped or unexecuted case counts as a pass.
