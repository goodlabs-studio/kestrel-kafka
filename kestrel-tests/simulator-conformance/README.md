# simulator-conformance

The comparison contract of [ADR-0009](../../docs/adr/0009-conformance-contract.md) as code, and the real-Kafka reference (#26):

- `Comparison` is the pure verdict function: a valid reference run and a subject run are compared on the invariants a scenario names, and everything that is not a comparable pair (a failed or void reference, a fault that was not established, missing provenance, an invariant nobody observed, a subject gap) is `Inconclusive`, never a pass. A divergence is a failed verification.
- `RunRecord` is the result record of ADR-0009; `ConformanceReport` writes it as `kestrel.conformance-result.v1` JSON, on a pass and on a failure alike.
- `FidelityCatalogue` validates `docs/conformance/fidelity-catalogue.tsv`: every classification other than `Unverified` must point at a retained result (`docs/conformance/results/`) that says the same. It needs no Docker and runs on every build.
- `PhysicalLogScan` is independent evidence from the log: bounded offset ranges, completeness decided by how far the consumer reached (not by counting records, since offsets are not contiguous), structured identities (topic, partition, offset, logical id), and `Verdict.UNDECIDED` for anything a partial scan cannot establish. The isolation level (physical append or committed visibility) is part of the result.
- `InjectionMechanism` names how a fault is delivered (client-side, wire loss, synthetic broker response, broker state, topology, transport) and which claims each can establish: an error raised in the client is never evidence of a broker-originated one.
- `RealKafkaFixture` is one pinned `apache/kafka` broker in KRaft mode in a container. It is a reference an independent workload runs against, not a KESTREL backend, and never its own oracle. It needs Docker and fails, never skips, without it.

The differential runs live with the backend whose sidecar they launch: `RealKafkaDifferentialTest` in `kestrel-tests/kfake-backend`, run by `./gradlew :kestrel-tests:kfake-backend:realKafkaConformance` (opt-in, never part of `build`; workflow `real-kafka-conformance`: manual, or a PR label).
