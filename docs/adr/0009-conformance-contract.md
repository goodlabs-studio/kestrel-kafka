# ADR-0009: Conformance matrix, comparison contract and result record

**Status:** Accepted.

**Implementation:** Partial (#26, #299). What is implemented is the comparison of two fault-free baseline scenarios and of two fault scenarios, `produce.lost-ack-retry` in its variant `withhold-before-send` and `produce.before-apply-disconnect`, against real Kafka through the interposer of the real Kafka backend (ADR-0021); each fault claim is limited to its scenario, variant, Apache Kafka 3.9.2 with `kafka-clients` 3.9.2 and the retained configuration, and no other fault conformance is claimed. The result record, the verdict function (`Comparison`), the structured result (`kestrel.conformance-result.v1`), the validated fidelity catalogue (`docs/conformance/fidelity-catalogue.tsv`) and the real-Kafka reference fixture (one pinned `apache/kafka` broker in KRaft mode in a container, `RealKafkaFixture`) exist in `kestrel-tests/simulator-conformance`, and two differential comparisons run, `produce.acked-durable` and `txn.commit-abort-visibility`, on kfake against Apache Kafka 3.9.2 with `kafka-clients` 3.9.2 (`:kestrel-tests:kfake-backend:realKafkaConformance`, opt-in, Docker, never part of `build`), each classified **Reproduced** with its result retained; the evidence is a bounded physical-log scan (`PhysicalLogScan`) that reports completeness and never establishes anything from a partial read. Not done: every other fault scenario against real Kafka (the reference has no injection mechanism for it, so such a comparison is `Inconclusive` by the rules above, and the declared variant `disconnect-after-apply` and connection refusal are Unverified), a multi-broker reference, a 4.x release, a second client, consumer-group comparisons.

**Future design boundary (not an amendment to this decision):** the [product vision](../policy/PROJECT_VISION.md) assigns simulator fidelity qualification to KESTREL so consumers can run extensive, fast tests of their own implementations. Any new accelerated timing configuration or time-aware client requires distinct comparison evidence; existing conformance records establish only the configurations actually run. The [accelerated execution design direction](../design/accelerated-scenario-execution.md) proposes requirements for future qualification, not a change to the current record schema, matrix, gate or acceptance status.

## Context

A simulator accepting an API version does not establish that its behavior matches real Kafka. Real Kafka is the reference for protocol-visible behavior (ADR-0002, `docs/ARCHITECTURE.md`), so KESTREL needs a repeatable way to check a simulator backend against representative real Kafka releases and client configurations (#26).

The check needs a production backend, a control protocol and a scenario runner, and those exist (#35, #36, #37, #38). A harness built around the experimental spike broker would have tested the wrong implementation, so the harness (`kestrel-tests/simulator-conformance`) runs against the production backend. This ADR defines **what conformance compares** and **what a conformance run records**; the Implementation line says how much of that is built.

## Decision

### Conformance compares semantic outcomes, not traces

A conformance run executes one semantic scenario (one variant, ADR-0007) against a **reference** (real Kafka) and a **subject** (a simulator backend), on the same Kafka target and client configuration, through the same scenario definition. The scenario is shared; the *mechanism* that induces its faults may differ (below).

**The reference must pass first.** Conformance tests a simulator, not a scenario definition, so a valid reference run is a prerequisite: real Kafka passes the shared assertions, produces valid client-visible evidence, and the intended fault is established on it (see fault equivalence). Then the subject **conforms** when it also passes the shared assertions and its externally observable results satisfy the comparison contract. A subject `Failed` against a valid reference `Passed` is a **deviation**, never an "equivalent failure". Two failures are never a match: they say the scenario or the environment is wrong, and no verdict about the simulator follows.

The comparison contract, for a valid reference and a passing subject:

- the client-visible result the scenario's contract names agrees (for example the set of records durably acknowledged and then readable, or the number of retries the client was forced into);
- **tolerances belong to the individual assertion that states them**, never to a backend or globally. Durable record content and exactly-once style invariants (no loss, no duplication) require exact agreement. Timing, internal retry counts and scheduling-dependent quantities are not universal equality requirements; an assertion that compares one states its tolerance explicitly.

Equivalence deliberately does **not** require identical request sequences, event traces, event counts, sequence numbers or timings. Two correct implementations may order independent requests differently or take different time (ADR-0006: `sequence` is observation order only).

### Fault equivalence: same semantics, not the same mechanism

A scenario names a fault by its semantics (for example "the Produce is applied, then its acknowledgment is lost", ADR-0003), not by KESTREL's mechanism. A simulator induces it with a deterministic rule; real Kafka ordinarily needs separate fault-injection infrastructure, and `RuleMatched` and `FaultApplied` are KESTREL instrumentation events a real broker does not emit. The contract therefore requires:

- **Equivalent fault semantics** on subject and reference, not identical implementation steps.
- **Evidence that the intended fault occurred at the required lifecycle stage on both sides**, from whatever each side can offer (KESTREL's own events on the simulator; on the reference, evidence from its injection mechanism, the broker's log, or client-visible consequences that distinguish the stage). Evidence that cannot distinguish the stage (for example both clients simply completing) does not establish it.
- A reference that **cannot induce or verify** the fault makes the comparison **inconclusive**: it is recorded `Unsupported` for the reference, never conformance.
- **No conformance verdict from matching client outcomes alone** when the reference's fault was not established. A simulator that loses an acknowledgment while real Kafka delivers it normally can leave both clients successful; that proves nothing about conformance under acknowledgment loss.

A real-Kafka fault-injection mechanism now exists for one family: the interposer of the real Kafka backend (ADR-0021) withholds a genuine Produce response at `BEFORE_SEND`, and `produce.lost-ack-retry` is compared on it; the same interposer cuts a connection before a request is forwarded, and `produce.before-apply-disconnect` is compared on that. The declared variant `disconnect-after-apply` and every other fault scenario of the fidelity catalogue have no such mechanism and are `Unverified`, never `Reproduced`.

A catalogue row is one scenario in one variant. A verified cell is derived from a retained result: the exact Kafka release, client library version and configuration it ran with. The `kafka_targets` column is the range a claim is intended for and is never read as verified; `FidelityCatalogue.verifiedCells` and `isVerified` compare exactly, so a result for 3.9.2 verifies nothing of 3.9.1 or of "3.9". A scenario is inapplicable to a target only when all of its variants are (`FidelityCatalogue.rollUp`).

### Only comparable runs are compared

Conformance compares a valid reference `Passed` with a subject `Passed` or `Failed`. Everything else is recorded and stays visible, and none of it is a pass:

| Run | Recorded as |
| --- | --- |
| Reference `Failed` (whatever the subject did) | no verdict: the scenario or its assumptions are wrong for real Kafka; classified as a scenario assumption to fix |
| Reference `Unsupported` | the reference environment could not establish a valid comparison (for example no way to induce the fault); **not** a simulator gap |
| Subject `Unsupported` | an unsupported combination, a simulator gap, not a deviation |
| `Inapplicable` | not comparable: the target cannot run the scenario |
| `Invalid` | a defect in the scenario or workload, fixed before any comparison |
| `InfrastructureError` or an incomplete trace (ADR-0006) on either side | the run is void |
| `Cancelled` on either side | incomplete, therefore void: never comparable and never a pass |

### Deviations are recorded, never hidden

A **deviation** is a comparable pair (valid reference `Passed`) in which the subject does not conform. Each is recorded with the scenario, variant, target and client, which assertion or observable differed, a classification (simulator defect, scenario assumption that real Kafka does not honor, or an accepted known difference) and a link to the tracking issue. A **known deviation** may be accepted and kept in the record, but it stays visible in every report and never turns a deviation into a match.

### The matrix is small, explicit and unverified until run

The matrix is a set of cells over four axes: Kafka target, client library, backend and scenario variant. **Cells are generated as the product of the axes' values that apply to a scenario, and every generated cell starts as `not run`. A cell is not supported until a run has verified it.** The axes' candidates, of which only Kafka 3.9.2 with `kafka-clients` 3.9.2 has been run (a 4.x target and a second client are not):

| Axis | Initial values |
| --- | --- |
| Kafka target | the 3.9 and 4.0 releases |
| Client library | the Java `kafka-clients` the repository builds against (3.9.x) and a 4.0.x client |
| Backend | the production kfake backend, and real Kafka as the reference |
| Scenario and variant | the scenarios of `docs/conformance/fidelity-catalogue.tsv`; their variants are the scenario's own |

Consumer-group comparisons (the classic and KIP-848 variants of ADR-0007) are a later expansion of the matrix, once a consumer-group workload exists; they are not part of the initial matrix, and 4.0 is not initially claimed to exercise them. Adding a release or a scenario adds the cells it generates, each `not run`; no release database is maintained beyond the cells that have been run.

### The result record

Every run, and each comparison, records enough to be reproduced and audited:

| Field | Meaning |
| --- | --- |
| KESTREL version | the framework release, or the commit for an unreleased build |
| Backend | identity and version of the subject (and the reference) |
| Kafka target | the release and the **effective** feature profile the run actually had (ADR-0007), not only the label |
| Client | library, version and the configuration that selects protocol modes |
| Scenario and variant | which variant ran and why, as the selection record (ADR-0007, #25; the fuller evidence is #33) |
| Outcome | the `ScenarioOutcome` status, never collapsed to pass or fail |
| Observation integrity | whether the trace was complete (ADR-0006); a lossy trace voids the run |
| Deviations | each recorded as above, with its classification and tracking issue |
| Fault evidence | for subject and reference, the evidence that the intended fault occurred at the required stage, or that it could not be established |

### Real-Kafka runs are opt-in

Ordinary builds and PR CI never need a real Kafka. The lightweight checks (the matrix and the record format are well formed, a record round trips) can run in ordinary CI. Real-broker comparison runs are separate, explicitly requested (`:kestrel-tests:kfake-backend:realKafkaConformance`, or the `real-kafka-conformance` workflow started by hand or by a pull request label) and report into the same record. The design accommodates later workloads (Kafka Streams, Flink, a downstream product's own tests) because the record names the client and workload, not a client kind.

### Clean Architecture

Conformance is a test and reporting concern: it consumes `ScenarioResult`, drives backends only through the application ports, and never imports a simulator. The record is a plain data model in the test module (`RunRecord`, the structured result `kestrel.conformance-result.v1`), not domain types.

## Alternatives considered

- **Compare event traces for equality.** Rejected: it fails on legitimate differences in ordering and timing and says nothing about client-visible correctness.
- **A conformance harness on the spike broker now.** Rejected: it would validate an experimental implementation and require throw-away orchestration and fault injection; the lost-acknowledgment case in particular needs deterministic interception that real Kafka under Docker does not provide.
- **A large initial matrix.** Rejected: untested cells read as support. Cells are added when they are run.

## Consequences

- #26 stays open: the baselines and two fault scenarios (`produce.lost-ack-retry` in `withhold-before-send`, `produce.before-apply-disconnect`) are compared; every other fault comparison is not. This ADR is the contract of all of them.
- A deviation is a first-class, visible artefact, which keeps the simulator's fidelity claims honest.

## Open questions

Tolerances are settled above (a property of the assertion that states them).

- Reproduction metadata beyond the record table (a scenario definition version or hash, workload identity, fault parameters, a run identifier and a reference/subject pairing identifier).
- How to induce and verify the fault families the interposer of ADR-0021 cannot reach (after apply, coordinator, Fetch and broker-level faults) on real Kafka, so that their comparisons can be conclusive (#26); Produce faults at the two interposer points are settled.
- A 4.x reference, a second client and consumer-group comparisons.

Resolved: the real-Kafka reference runs in a container (`RealKafkaFixture`, one pinned `apache/kafka` KRaft broker, Docker required) and its effective profile is read from the broker's own `ApiVersions` and finalized features.
