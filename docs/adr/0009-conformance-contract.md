# ADR-0009: Conformance matrix, comparison contract and result record

**Status:** Proposed. (ADR-0008, the consumer API and distribution strategy, is reserved by #30; this ADR takes the next number so neither renumbers.)

## Context

A simulator accepting an API version does not establish that its behavior matches real Kafka. Real Kafka is the reference for protocol-visible behavior (ADR-0002, `docs/ARCHITECTURE.md`), so KESTREL needs a repeatable way to check a simulator backend against representative real Kafka releases and client configurations (#26).

Executing that check needs a production backend, a control protocol and a scenario runner, none of which exist yet (#35, #36, #37, the vertical slice #38). A harness built around the experimental spike broker would test the wrong implementation and need disposable orchestration, so none is built here. What can be settled now, and what a later harness must implement, is **what conformance compares** and **what a conformance run records**. This ADR defines only that. It adds no code.

## Decision

### Conformance compares semantic outcomes, not traces

A conformance run executes one semantic scenario (one variant, ADR-0007) against a **reference** (real Kafka) and a **subject** (a simulator backend), on the same Kafka target and with the same client configuration, through the same scenario definition. Two runs are **equivalent** when, for every shared assertion of the scenario:

- the assertion's verdict is the same (both pass, or both fail the same assertion), and
- the externally observable client-visible result the scenario's contract names agrees (for example, the set of records durably acknowledged and then readable, or the number of retries the client was forced into, within the tolerance the scenario states).

Equivalence deliberately does **not** require identical request sequences, identical event traces, identical event counts, identical sequence numbers or identical timings. Two correct implementations may order independent requests differently, batch differently or take different time (ADR-0006: `sequence` is observation order only). A comparison that required it would make conformance fail on legitimate difference and pass only on accidental sameness.

Where the property is "an event happened" (a rule matched, a fault applied), conformance asks whether it is observable in both, not at which sequence number.

### Only comparable outcomes are compared

Conformance compares two `Passed`/`Failed` verdicts. Everything else is recorded and stays visible, and none of it is a pass:

| Subject or reference outcome | Recorded as |
| --- | --- |
| `Unsupported` on the subject | an unsupported combination (a simulator gap), not a deviation |
| `Inapplicable` | not comparable: the target cannot run the scenario |
| `Invalid` | a defect in the scenario or its workload, fixed before any comparison |
| `InfrastructureError` or an incomplete trace (ADR-0006) on either side | the run is void; neither a pass nor a deviation |

A reference run that does not pass voids the comparison: a scenario that real Kafka does not satisfy is not evidence about the simulator.

### Deviations are recorded, never hidden

A **deviation** is a comparable pair of runs that are not equivalent. Each is recorded with the scenario, variant, target and client, which assertion or observable differed, a classification (simulator defect, scenario assumption that real Kafka does not honor, or an accepted known difference) and a link to the tracking issue. A **known deviation** may be accepted and kept in the record, but it stays visible in every report and never turns a deviation into a match.

### The initial matrix is small, explicit and unverified until run

The matrix is a table of cells: Kafka target, client library, backend, scenario variant. **A cell is not supported until a run has verified it**, and every cell starts as `not run`. The initial scope, to be confirmed against what the production backend can present once it exists:

| Axis | Initial values |
| --- | --- |
| Kafka target | the 3.9 and 4.0 releases (the latter is where the KIP-848 consumer group protocol is enabled by default, ADR-0007) |
| Client library | the Java `kafka-clients` the repository builds against (3.9.x) and a 4.0.x client |
| Backend | the production kfake backend, and real Kafka as the reference |
| Scenario variant | one scenario with a classic and a KIP-848 variant, once the vertical slice (#38) provides a scenario |

Adding a release is one row: its release label, the effective profile it presents, and the cells it creates. No release database is hand-maintained beyond the cells that have been run.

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

### Real-Kafka runs are opt-in

Ordinary builds and PR CI never need a real Kafka. The lightweight checks (the matrix and the record format are well formed, a record round trips) can run in ordinary CI. Real-broker comparison runs are separate, explicitly requested, and report into the same record. The design accommodates later workloads (Kafka Streams, Flink, ORKA) because the record names the client and workload, not a client kind.

### Clean Architecture

Conformance is a test and reporting concern: it consumes `ScenarioResult`, drives backends only through the application ports, and never imports a simulator. The record is a plain data model; whether it lives as domain types or only as a report format is decided when the harness is built, so the model is not fixed before it has been exercised.

## Alternatives considered

- **Compare event traces for equality.** Rejected: it fails on legitimate differences in ordering and timing and says nothing about client-visible correctness.
- **A conformance harness on the spike broker now.** Rejected: it would validate an experimental implementation and require throw-away orchestration and fault injection; the lost-acknowledgment case in particular needs deterministic interception that real Kafka under Docker does not provide.
- **A large initial matrix.** Rejected: untested cells read as support. Cells are added when they are run.

## Consequences

- #26 stays open. Executable conformance becomes possible after #38, and this ADR is its contract.
- A deviation is a first-class, visible artefact, which keeps the simulator's fidelity claims honest.
- Whether the record is domain types is deliberately deferred.

## Open questions

- Which tolerance a scenario may state for client-visible counts (retries, duplicates), and where it is declared.
- How the reference run obtains an **effective** profile from a real broker (its `ApiVersions` and finalized features) for the record.
- Whether the real-Kafka reference runs under Docker or a downloaded distribution; this depends on #30 and on the CI available.
