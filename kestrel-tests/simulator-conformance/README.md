# simulator-conformance

This is a KESTREL-owned fidelity suite, not the test suite of a downstream application. Its reference runs establish scoped Kafka equivalence so consumers can run extensive, fast simulated experiments with their own implementations. Support contracts, ordinary simulated passes, and existing real-time results do not automatically qualify changed client/configuration or accelerated execution. See the [product vision](../../docs/policy/PROJECT_VISION.md) and [acceleration design direction](../../docs/design/accelerated-scenario-execution.md).

The comparison contract of [ADR-0009](../../docs/adr/0009-conformance-contract.md) as code, and the real-Kafka reference (#26):

- `Comparison` is the pure verdict function: a valid reference run and a subject run are compared on the invariants a scenario names, and everything that is not a comparable pair (a failed or void reference, a fault that was not established, missing provenance, an invariant nobody observed, a subject gap) is `Inconclusive`, never a pass. A divergence is a failed verification.
- `RunRecord` is the result record of ADR-0009; `ConformanceReport` writes it as `kestrel.conformance-result.v1` JSON, on a pass and on a failure alike.
- `FidelityCatalogue` validates `docs/conformance/fidelity-catalogue.tsv`: every classification other than `Unverified` must point at a retained result (`docs/conformance/results/`) that says the same. It needs no Docker and runs on every build.
- `PhysicalLogScan` is independent evidence from the log: bounded offset ranges, completeness decided by how far the consumer reached (not by counting records, since offsets are not contiguous), structured identities (topic, partition, offset, logical id), and `Verdict.UNDECIDED` for anything a partial scan cannot establish. The isolation level (physical append or committed visibility) is part of the result.
- `InjectionMechanism` names how a fault is delivered (client-side, wire loss, synthetic broker response, broker state, topology, transport) and which claims each can establish: an error raised in the client is never evidence of a broker-originated one.
- `RealKafkaFixture` is one pinned `apache/kafka` broker in KRaft mode in a container. It is a reference an independent workload runs against, not a KESTREL backend, and never its own oracle. It needs Docker and fails, never skips, without it.

- `LostAckRetry` is the scenario `produce.lost-ack-retry`, variant `withhold-before-send`: its contract (what each side must show on its own), the facts a workload establishes and how they become observables, the fault evidence and the trace completeness. `SideRunner.runObserved` records what a workload established after it ran (fault evidence, trace completeness) and never turns an error the JVM cannot go on after into evidence. `FidelityCatalogue.verifiedCells`, `isVerified` and `rollUp` keep what was verified (the exact release, client and configuration of a retained result) apart from what a row declares.

The differential runs live with the backend whose sidecar they launch: `RealKafkaDifferentialTest` and `LostAckRetryDifferentialTest` in `kestrel-tests/kfake-backend`, run by `./gradlew :kestrel-tests:kfake-backend:realKafkaConformance` (opt-in, never part of `build`; workflow `real-kafka-conformance`: manual, or a PR label).

## Known limitations, for the next fidelity initiative

Found in review on 2026-11-26 and left unchanged: the framework is not modified here, and what it claims is limited to the two baseline
scenarios (`produce.acked-durable`, `txn.commit-abort-visibility`) on Apache Kafka 3.9.0. #26 stays outstanding; none of the following may be
read as covered by those two results.

- `PhysicalLogScan` collapses the coverage of a partition to one maximum position, so a scan of several ranges is reported complete when
  only the highest was read, and overlapping ranges can be read twice.
- The scan deadline does not bound `consumer.position`, `endOffsets` or `poll`: a stalled broker can hold a scan past it.
- `SideRunner` assumes `traceComplete = true` when the run returns normally, and takes the fault evidence before the execution it describes.
- The provenance completeness check accepts `unknown` and `unreported` as complete, and the comparator does not evaluate whether the effective
  profiles of the two sides are compatible.
