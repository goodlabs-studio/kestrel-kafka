# KESTREL architecture

**Project:** [kestrel-kafka](../README.md)
**Status:** Experimental, pre-1.0. The Java core, the capability-gated scenario runner, the cluster handle, the JUnit 5 adapter, the production kfake backend and its control protocol, and the remote consumer API served by `kestrel-host` are implemented. Nothing is published; a consumer pins a checksummed archive. Each ADR has a decision status and, separately, an implementation status: the [ADR index](adr/README.md) is the one place that states them, and this overview does not repeat them.

The normative map of boundaries, dependency rules and invariants is [`policy/ARCHITECTURE.md`](policy/ARCHITECTURE.md); the other project policies are in [`policy/`](policy/) (principles, API design, development method).

The decisions are recorded as ADRs and are authoritative where this overview is shorter:

- [ADR-0001](adr/0001-clean-architecture-dependency-rule.md): Clean Architecture and the dependency rule
- [ADR-0002](adr/0002-java-core-go-sidecar.md): Java core, Go kfake sidecar
- [ADR-0003](adr/0003-backend-portability-contract.md): Backend portability contract (sessions, rules, event identity and ordering, transport)
- [ADR-0004](adr/0004-capability-negotiation-and-no-silent-pass.md): Capability negotiation and the outcome taxonomy
- [ADR-0005](adr/0005-request-identity-and-occurrence-counting.md): Request identity and occurrence counting
- [ADR-0006](adr/0006-observation-contract.md): Observation contract: events, recorder, replay and failure
- [ADR-0007](adr/0007-kafka-compatibility.md): Kafka release, protocol and feature compatibility
- [ADR-0008](adr/0008-consumer-api-distribution-release.md): Consumer API, distribution and release strategy
- [ADR-0009](adr/0009-conformance-contract.md): Conformance matrix, comparison contract and result record
- [ADR-0010](adr/0010-control-protocol.md): The control protocol and the gRPC adapter
- [ADR-0011](adr/0011-kfake-backend.md): The production kfake backend
- [ADR-0012](adr/0012-scenario-runner.md): The scenario runner
- [ADR-0013](adr/0013-kfake-transport-view.md): The transport view of the kfake backend
- [ADR-0014](adr/0014-cluster-handle.md): The cluster handle for tests that orchestrate their own system under test
- [ADR-0015](adr/0015-fault-model.md): The fault model: dimensions, phase guarantees, withholding, mechanism versus error origin, the evidence each record may prove
- [ADR-0016](adr/0016-resource-model.md): The resource model of the consumer API
- [ADR-0017](adr/0017-remote-control-api.md): The remote control API (`kestrel.remote.v1`, Experimental)
- [ADR-0018](adr/0018-kfake-extension-strategy.md): The kfake extension strategy and its individually authorised patches
- [ADR-0019](adr/0019-documentation-toolchain.md): The documentation toolchain
- [ADR-0020](adr/0020-source-license-headers.md): Source license headers

## Context

KESTREL tests Kafka clients, applications, Kafka Streams, Flink Kafka integrations and proxies under normal and pathological cluster behavior. Real-broker tests remain valuable but are expensive to start, resource-intensive and hard to make repeatable under precisely timed faults.

[kfake](https://github.com/twmb/franz-go/tree/master/pkg/kfake) is the initial simulator. It must **not** become a dependency of scenarios or orchestration. We may later use a Java-native simulator, a custom engine or a real Kafka cluster. Scenario semantics and execution are the stable product (the [shared catalogue](design/remote-catalogue.md) supplies reusable immutable scenario definitions and external workload contracts); simulators are replaceable infrastructure.

## Structure

The core is Java, organised as ports and adapters. Dependencies point inward.

```text
   Driving adapters       JUnit 5 | kestrel-host (remote API, gRPC) | CLI and scenario files (not built)
          |
          v
   +-----------------------------------------------------------+
   | kestrel-application   use cases + ports                   |
   |     port.in:  ExecuteScenario, OpenCluster                |
   |     port.out: ClusterBackend, ClusterSession and its      |
   |               ports, BackendProvider                      |
   +------------------------------+----------------------------+
                                  |
                                  v
   +-----------------------------------------------------------+
   | kestrel-domain   Scenario, FaultRule, events,             |
   |                  capabilities, outcomes   (JDK only)      |
   +-----------------------------------------------------------+
          ^
          |  implement port.out
   Driven adapters / backends
     inmemory-stub (test double)  |  grpc adapter -> Go kfake sidecar  |  real Kafka (interposer, ADR-0021)  |  future Java simulator

   kestrel-bootstrap: composition root; the only place implementations are discovered and wired.

   System under test ---- Kafka wire protocol (TCP) ----> simulated brokers   (never through the control plane)
```

`kestrel-host` ([ADR-0017](adr/0017-remote-control-api.md)) is a driving adapter beside JUnit. It serves the versioned consumer API `kestrel.remote.v1` over gRPC on loopback and maps each command onto the same `OpenCluster` and `ClusterHandle` the Java API uses, so Java owns the semantics and a Go test, or any language with gRPC, uses them through generated bindings. It is the second place permitted to use gRPC and protobuf (the first is the backend adapter). It is not a published artifact: it travels only in a pin, as a self-contained jar. Its services cover sessions, observation, state witnesses, faults and holds, and scenario runs; which parts are built or not built is stated by ADR-0017 and its "What is not built" section, and the API is Experimental. The shared consumer contract that keeps the Java and remote surfaces from diverging is `kestrel-tests/remote-go/contracts/contracts.tsv`, implemented by both suites.

The diagram shows module dependencies. Who drives the system under test, and which plane carries what, is in [Customer testing model](#customer-testing-model).

| Module | Owns | Does not own |
| --- | --- | --- |
| `kestrel-domain` | Scenario intent, rules, events, capabilities, outcomes | Anything outside the JDK |
| `kestrel-application` | Capability gate, session lifecycle, the ports, the step engine | gRPC, JUnit, simulators, backend discovery |
| `kestrel-adapters/*` | JUnit 5 and compatibility registry; the gRPC transport (driven) | Scenario logic |
| `kestrel-host` | The remote consumer API (driving, gRPC), unpublished | Scenario semantics |
| `kestrel-backends/*` | Executing rules and reporting state for one simulator | Scenario-specific logic |
| `kestrel-bootstrap` | Discovery and wiring | Business logic |
| `kestrel-protocol` | The control-plane schema (`.proto`, versions 1 and 2, additive), an infrastructure contract, compiled by `kestrel-adapters/grpc` | The domain model |
| `kestrel-dist/*` | The published artifacts (ADR-0008): `kestrel-core`, `kestrel-backend-kfake`, the platform sidecars, and the distribution checks and the release inputs check. Nothing is published; a consumer can pin a checksummed archive of the staged repository instead ([ADR-0008](adr/0008-consumer-api-distribution-release.md) F, [pinned consumption](development/pinned-consumption.md)) | Source code of its own |
| `kestrel-spikes/*` | Opt-in or standalone spikes (a Java client against kfake; the admission model); excluded from the default build | Anything the production modules depend on |
| `kestrel-tests/*` | Architecture rules, backend contract suite, kfake backend contracts, the Go remote consumer suite, simulator conformance, end-to-end | |

## Backend contract

A `ClusterBackend` is a stateless handle that reports capabilities, answers preflight, and starts sessions. A `ClusterSession` is one isolated cluster for one test and exposes `faults()`, `mutations()`, `observations()` and `state()`. Every operation is scoped to a session, so concurrent tests cannot interfere. Optional ports reject operations when their capability is not advertised.

The ports are deliberately small and grow from executable scenarios and contract tests, not ahead of them.

## Scenario semantics

A scenario defines the cluster it needs, the capabilities it requires, its steps (wait for a request occurrence, arm a rule, apply a mutation), its assertions, and a deadline. It names Kafka concepts, never `ControlKey`, `Fault`, `SleepControl` or other simulator controls. Assertions are of two kinds: protocol assertions decidable from the event trace, and application assertions that also need a workload adapter's observations (for example "no record committed twice" needs to know what the application attempted).

### Illustrative portable rule

A design sketch, not an implemented DSL (no scenario file format exists):

```yaml
scenario: produce-ack-loss
requires:
  - produce.after-apply-disconnect
match:
  api: Produce
  topic: output
  partition: 0
  occurrence: { nth: 3, scope: topic-partition }
action:
  phase: after-apply-before-response
  disconnect: connection
```

Not every backend can implement an arbitrary after-apply disconnect. A backend that cannot reports the scenario as unsupported.

## Determinism and synchronization

KESTREL targets two practical guarantees:

1. **Fault determinism:** given the same eligible request, a rule has the specified effect, atomically at its declared phase.
2. **Transition determinism:** the scenario can hold, release and order significant state transitions with explicit barriers (barriers are a later addition).

It does **not** guarantee the scheduling of unmodified application threads, operating-system networking, Kafka Streams tasks or Flink runtimes, and it does **not** promise a total order of independent concurrent events. Tests assert invariants, not one incidental trace ordering.

KESTREL's *own* tests are held to the same standard: they control time and asynchronous execution wherever feasible (an internal `TimeSource` owned by each execution owner, a test-only `ManualTimeSource`, Go `testing/synctest` over an in-memory network) and synchronize on explicit completion events. How, and what stays real, is in [test-determinism](development/test-determinism.md).

### Fault installation

```text
Scenario engine                  Backend                  Client
       | --- arm(rule) -----------> |                        |
       | <--- armed ack ----------- |                        |
       |                            | <--- Kafka request --- |
       |                            | match rule (locally)   |
       |                            | apply action atomically|
       | <--- events -------------- |                        |
       |                            | --- Kafka outcome ---> |
```

The backend must not notify the engine of a request and wait for a later command: the request could have completed in the meantime. Rules are installed ahead of time and executed locally.

### Events

Events have separate identities: `eventId` (the observation), `ruleId` (the installed rule, when relevant), `requestId` (one Kafka request, when relevant; absent for `RuleArmed`) and `causedBy`. The per-session `sequence` records observation order only, not processing order or causality. Guarantees are per-request order, causal order and deterministic rule execution. The stream supports replay from a sequence number with bounded retention and never silently drops assertion-critical events. Details in [ADR-0003](adr/0003-backend-portability-contract.md); [ADR-0006](adr/0006-observation-contract.md) refines the event vocabulary and specifies the recorder, replay and failure semantics.

## Customer testing model

KESTREL provides a controllable Kafka test environment. It provisions or attaches to a compatible backend, exposes Kafka-compatible bootstrap endpoints, injects supported faults and provides observations and evidence.

The customer's test harness configures and drives the System Under Test (SUT), supplies stimuli and owns application-specific expectations. The SUT communicates with the KESTREL-managed backend using the native Kafka protocol. It does not use KESTREL's control API. KESTREL does not require knowledge of the SUT's implementation, process lifecycle or business domain.

```text
   Customer test harness   (JUnit, pytest, any framework; owns the experiment and its verdict)
     |                                  |
     | starts, stops, configures,       | Java API, or remote gRPC (Experimental, ADR-0017):
     | drives the SUT and its           | open a cluster, arm faults, read observations
     | collaborators (mock provider)    v
     |                          KESTREL Java engine   (application core, ports, scenario runner)
     v                                  |
   System under test                    | backend SPI / internal wire (ADR-0010)
   (no KESTREL dependency)              v
     |                          KESTREL-managed Kafka backend   (kfake or real Kafka within advertised capabilities)
     |                                  ^
     +---- native Kafka protocol -------+   (data plane; the SUT never uses the control API)
```

Two planes never mix. The **control plane** runs from the customer harness through KESTREL's Java engine to the backend SPI and internal wire. The **data plane** connects the SUT directly to the KESTREL-managed backend using native Kafka. The SUT never participates in the KESTREL control plane. A host-to-client coordination signal, such as a remote workload-start signal, goes to the harness, which manages the SUT itself. KESTREL does not directly manage the SUT; in scenario-runner mode a caller-supplied `WorkloadDriver` may coordinate its lifecycle.

### Two orchestration models

Both are supported and neither replaces the other.

| | Externally orchestrated ([ADR-0014](adr/0014-cluster-handle.md)) | Scenario runner ([ADR-0008](adr/0008-consumer-api-distribution-release.md) A, [ADR-0012](adr/0012-scenario-runner.md)) |
| --- | --- | --- |
| Entry point | `OpenCluster` returning a `ClusterHandle` | `ExecuteScenario` over a `Scenario` |
| Owns the SUT's lifecycle and stimuli | The harness | The caller owns product lifecycle; the engine coordinates declared workload actions through a caller binding or supporting managed executor |
| Steps, assertions, outcome | None: the handle runs no steps and classifies no outcome | KESTREL runs the steps, evaluates the assertions on a completed trace and returns a `ScenarioResult` |
| Customer assertions | Ordinary test code over the handle's evidence and the harness's own observations | `ApplicationAssertion`s over the `WorkloadObservations` the driver returns |
| What the result means | KESTREL's evidence supports the larger test; the harness decides what passed | A KESTREL outcome proves only the assertions included in that execution |

A `WorkloadDriver` is an integration adapter. It may drive an in-process Kafka client or coordinate an external SUT on the caller's behalf; KESTREL implements no SUT-specific lifecycle or assertion. Under [ADR-0022](adr/0022-consumer-api-authoring.md), scenario execution supports native caller workloads, explicit external control through Java or gRPC, and managed Java actor execution through an executor. The engine owns portable action ordering, synchronization, receipt admission, independent witnesses and generic verdicts. Native I/O and application-specific interventions remain at their respective adapter and consumer boundaries. These are access modes of the same scenario engine, not additional orchestration models. Managed executor coverage is limited; structural admission alone is not execution support.

### Who owns which assertion

KESTREL distinguishes customer-supplied evidence from protocol observations and from authoritative backend-state witnesses, and does not infer one from another. A state witness is a record of its own (`StateSnapshot`), taken while a session is open and judged after the trace is complete; its frontier is optional and backend-supplied, its consistency guarantee is named and refusable, and unsupported, unavailable or absent evidence never becomes a pass (ADR-0006 section 7, ADR-0012).

| Assertion | Owner of its meaning | Evidence provider |
| --- | --- | --- |
| The specified Kafka fault occurred | KESTREL scenario contract | KESTREL observations |
| The consumer offset was not committed | KESTREL scenario contract | Backend witness, if the backend offers one; otherwise refused, never inferred |
| The payment was charged exactly once | Customer | The customer's mock payment provider |
| The SUT recovered and continued processing | Customer | SUT telemetry and harness observations |

The state-witness rules behind the second row are in [ADR-0006](adr/0006-observation-contract.md) section 7.

## Capabilities and outcomes

Backends declare fine-grained capabilities; scenarios declare requirements. Capabilities are checked at **preflight** (static capabilities plus requested configuration, before provisioning) and again at **runtime** (what the started session supports). A scenario ends as exactly one of `Passed`, `Failed`, `Unsupported`, `Inapplicable`, `Invalid`, `Cancelled` or `InfrastructureError`, and only `Passed` is a pass. A scenario's required capabilities are derived from its steps and assertions (qualified by phase, Kafka API, action and error, using numeric Kafka ids), not trusted from what its author declared. A missing capability is `Unsupported` only while it is negotiated; any `CapabilityMissing` raised after negotiation succeeded (a backend that broke its promise, or an operation the scenario did not require) ends as `InfrastructureError`, so a suite that skips unsupported scenarios cannot hide the defect. A suite policy decides whether `Unsupported` fails the build; it never changes the status. Details in [ADR-0004](adr/0004-capability-negotiation-and-no-silent-pass.md).

Kafka compatibility (ADR-0007) is a separate axis, settled first and entirely before provisioning. A scenario's compatibility requirements (a feature in a state, an API version range, a client protocol mode) are evaluated by a pure domain function against the *declared* profile from a small verified registry and the workload's declared client profile. A target that cannot meet them is `Inapplicable`; what the registry cannot settle is put to the backend, which promises a profile or answers `Unsupported`; whatever stays unresolved is `Unsupported`, since a cluster is never provisioned to find out. A scenario may have **variants**: the shared intent and assertions stay on the scenario, and each variant adds its applicability, its steps and its runtime premises. The gate selects exactly one before provisioning (ambiguity is `Invalid`, nothing applicable is `Inapplicable`, anything unresolved is `Unsupported`; never an order or a weaker fallback), and the scenario is handed on resolved to that variant, so capabilities are derived from, and negotiated for, only the steps that will run. After start the session's *effective* profile must match the promise, and a deviation is an `InfrastructureError`, never a skippable `Unsupported`. A runtime premise the observed trace contradicts turns a pass or failure into `Invalid`. `Inapplicable` and `Invalid` are never passes, and `Invalid` always fails the build. The result records the selected variant and the verdicts behind it.

## kfake integration strategy

The feasibility spike ([report](spikes/kfake-feasibility.md)) tested kfake's public API against KESTREL's contracts. In summary:

- **Supported through public API:** request matching and counting, before-apply faults, after-apply *errors* for a short allow-list of (API, error) pairs, leader changes (including atomically with a fault, and while a request is held), request holding, session isolation, and an unmodified Java client.
- **Workaround:** an after-apply *disconnect* or dropped response, which kfake's `Fault` and `ControlKey` cannot do, is achieved by wrapping the kfake listener (`ListenFn`), in production ([ADR-0013](adr/0013-kfake-transport-view.md)). It rests on undocumented behavior, so a documented upstream hook is the proper fix. The sidecar builds on a patched copy of kfake with individually authorised patches ([ADR-0018](adr/0018-kfake-extension-strategy.md), `kestrel-backends/kfake/third_party/kfake/PATCHES.md`); the general extension strategy there is Accepted (2026-11-27): the wrapper, the eight patches and the Unsupported boundaries are approved, while a further patch, an independent fork and another backend are not authorised.
- **Partial:** state inspection (no record contents: committed offsets and partition offsets are read as witnesses, the log is not, ADR-0006 section 7) and observation (no native event stream; events must be built from the transport layer).
- **Extended (C1, #56, [ADR-0011](adr/0011-kfake-backend.md)):** OffsetCommit has topic-partition and consumer-group extraction and typed before-apply errors (codes 12, 15, 16, 29, 30) behind `fault.before-apply.error.api-8.code-N` and `fault.match.api-8.group`, proven by the generic `OffsetCommitFaultContract` against the double, the hosted double and the real sidecar; overlapping rules are decided by the earliest armed, and an error fault on an `acks=0` Produce fails the run instead of being substituted by a disconnect (ADR-0015 section 8). An after-apply error answer and a partial failure need response patching and stay refused.
- **Resolved ([ADR-0005](adr/0005-request-identity-and-occurrence-counting.md)):** `Fault.When` is called once per entity, so occurrences are counted by a backend-local request engine instead (`adapter/requestmatch` in the kfake backend). An occurrence counts requests, never the entities inside them, and the same request identity is shared with the observation model, which records its events through a backend-local recorder (`adapter/recorder`, `adapter/observe`, [ADR-0006](adr/0006-observation-contract.md)).
- **Request identity on the transport:** the transport view attributes each frame to its request using kfake's own request identity (patch 3, `Cluster.CurrentRequest()`), so byte-identical requests on separate connections are attributed exactly and a frame that cannot be attributed fails closed ([ADR-0013](adr/0013-kfake-transport-view.md)).

The three request-lifecycle cases are not interchangeable and map to different mechanisms: answering **before** processing (`Fault`, `ControlKey`), changing state **then** altering the acknowledgment (`Fault` for allow-listed errors, the transport wrapper for disconnect and drop), and acting **after** a state transition. A scenario needing a stage the backend cannot honor is unsupported, and capabilities are qualified by phase, API and action so that nothing is overclaimed.

## Cross-backend conformance

Real Kafka remains the reference for protocol-visible behavior. For selected scenarios, run a controlled workload against real Kafka, run the same scenario against the simulator, and compare semantic invariants rather than broker-internal timing or an exact ordering of independent events. Document deviations and scope compatibility claims to the tested Kafka versions. Real-cluster tests are still needed for broker plugins, storage and replication behavior, true resource saturation and performance.

What conformance compares and records is defined in [ADR-0009](adr/0009-conformance-contract.md): semantic outcomes and correctness invariants, never identical traces or timings; real Kafka must pass first (a failing reference gives no verdict, and a subject failure against a passing reference is a deviation, never an equivalent failure); the intended fault must be shown to have occurred at the required stage on both sides, or the comparison is inconclusive; unsupported, inapplicable, invalid, cancelled and void runs stay visible; every run records the KESTREL, backend, Kafka (effective profile), client and variant it used. The harness lives in `kestrel-tests/simulator-conformance` with a real-Kafka reference fixture; selected fault-free baselines and two fault scenarios (`produce.lost-ack-retry` with `withhold-before-send`, and `produce.before-apply-disconnect`) are compared against Apache Kafka 3.9.0; the fault comparisons use the interposer of ADR-0021. The [fidelity catalogue](conformance/fidelity-catalogue.tsv) records each scenario's status.

## Remaining strategic work

Implementation tracking is in GitHub issues; the [roadmap](design/kestrel-roadmap.md) keeps only the strategic items. Under consideration, not accepted: **accelerated scenario execution** with minimal intrusion on the system under test ([#296](https://github.com/goodlabs-studio/kestrel-kafka/issues/296)): event-driven waiting, transparent backend-local acceleration, configuration-based guidance and, only if a feasibility study justifies it, cooperative virtual time. Black-box testing of unmodified systems through their Kafka protocol boundary stays a first-class objective and real-time execution a first-class mode; a decision not to build any of it is a valid outcome. It is a candidate, not a contract.

Not built: a declarative scenario file format and a CLI (future driving adapters over `ExecuteScenario`), a proof that scenarios in general run unchanged on every backend (the real Kafka backend of [ADR-0021](adr/0021-real-kafka-backend.md) is a second backend that processes Kafka requests, but advertises a small set; [ADR-0003](adr/0003-backend-portability-contract.md) stays partial), fault conformance against real Kafka beyond `produce.lost-ack-retry` in its variant `withhold-before-send` and `produce.before-apply-disconnect`. Native actor execution coverage, broader evidence parity and final adapter distribution remain incomplete (ADR-0022).

## Consumption and distribution

How a developer consumes KESTREL (JUnit 5, a programmatic API, and a CLI that is not built, as driving adapters over `ExecuteScenario`), which artifacts are public, how the Go sidecar is packaged and launched without a local Go or Docker, how the four versions (release, control protocol, Kafka compatibility, client library) stay distinct, and the release policy are decided in [ADR-0008](adr/0008-consumer-api-distribution-release.md) ([ADR index](adr/README.md) for status; [pinned consumption](development/pinned-consumption.md) and [RELEASING](RELEASING.md) for procedure). It changes no module, port or contract: it states what is published and how, and what a JUnit run does with each outcome (only `Passed` passes).

## Alternatives considered

| Alternative | Why not chosen |
| --- | --- |
| Scenarios call kfake directly | Cheapest at first, but locks scenarios to a Go implementation and its controls |
| Build a complete custom simulator immediately | Large maintenance burden before the scenario model is validated |
| Real Kafka only | Realistic, but does not address startup cost, resource use or tight fault synchronization |
| Limit every backend to the same minimal features | Easy portability at the price of the advanced scenarios that motivate the project |
| Core in Go with in-process kfake | Simpler runtime story, but weaker fit for JVM-based targets, JUnit and the scenario domain model (ADR-0002) |

## Open questions

- Which of the kfake patches should be proposed upstream, and when (each submission needs its own authorisation; none has been made, [ADR-0018](adr/0018-kfake-extension-strategy.md))?
- What is the minimum useful inspection API for groups, transactions, records and offsets?
- How should the runner represent acceptable concurrent outcomes and partial-order traces?
- What are the initial Kafka versions and client/runtime compatibility targets? [ADR-0007](adr/0007-kafka-compatibility.md) defines the compatibility model; the initial targets are chosen when the matrix is built (#26).
