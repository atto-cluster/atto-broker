# atto-broker

**Status: proposed architecture, not verified implementation.**

## Mission and scope

Optional active-active live and durable brokers; bounded queues, subscription routing, consumer acknowledgments, replay and federation. Use sharded consensus for strongly consistent durable partitions. Test broker loss, reconnect and slow consumers.

## Mandatory implementation and testing language policy

**Only Rust and Atto (AttoLang) are approved for implementation or testing.** This applies to production code, prototypes, executable fixtures, test harnesses, integration tests, fuzzers, simulations, benchmarks and executable verification tooling. No other programming language is approved for these purposes. Documentation, declarative configuration and non-executable data are not programming-language exceptions. External technology references do not authorize other implementation or testing languages.

## Integration architecture

Part of [Atto Cluster](https://github.com/atto-cluster/atto-cluster). Reuse Proxy actors, Theatre, Ensemble and Director rather than creating parallel actor systems. Support brokerless, brokered and hybrid communication with a common typed wire protocol. Authenticate peers, authorize actor operations separately, bound resource consumption and preserve isolated actor memory independence. Atto Mini must not require cluster dependencies.

## Roadmap

1. Define versioned contracts and failure semantics.
2. Implement a minimal Rust or Atto reference component.
3. Integrate real multi-process and mixed-backend conformance tests in approved languages.
4. Qualify recovery, compatibility and performance.

## Verification

Record exact revisions, topology, test commands and outcomes. Include negative cases, deterministic replay where applicable and explicit unsupported cases. Skipped cases never count as passing. Build instructions will follow verified implementation.

## Related components

- [atto-cluster](https://github.com/atto-cluster/atto-cluster)
- [atto-wire](https://github.com/atto-cluster/atto-wire)
- [atto-transport](https://github.com/atto-cluster/atto-transport)
- [atto-discovery](https://github.com/atto-cluster/atto-discovery)
- [atto-consensus](https://github.com/atto-cluster/atto-consensus)
- [atto-messaging](https://github.com/atto-cluster/atto-messaging)
- [atto-registry](https://github.com/atto-cluster/atto-registry)
- [atto-gossip](https://github.com/atto-cluster/atto-gossip)
- [atto-streams](https://github.com/atto-cluster/atto-streams)
- [atto-replication](https://github.com/atto-cluster/atto-replication)
