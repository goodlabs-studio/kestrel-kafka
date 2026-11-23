# KESTREL architecture

**Project:** [kestrel-kafka](../README.md)
**Status:** Foundation in place (modules, contracts, architecture tests, in-memory stub), the control protocol (versions 1 and 2) with its Java gRPC adapter ([ADR-0010](adr/0010-control-protocol.md)), the production kfake backend ([ADR-0011](adr/0011-kfake-backend.md)), the scenario runner ([ADR-0012](adr/0012-scenario-runner.md)) and the transport view ([ADR-0013](adr/0013-kfake-transport-view.md)). The JUnit 5 adapter exists ([ADR-0008](adr/0008-consumer-api-distribution-release.md), #99) and is accepted from the staged artifacts; the Java host `kestrel-host` serves a first slice of the remote consumer API ([ADR-0017](adr/0017-remote-control-api.md); accepted on 2026-11-23 as an Experimental pre-1.0 API, not a stable release); there is no scenario catalog, scenario file format or CLI, and nothing is published. Each ADR has a decision status and an implementation status: see the [ADR index](adr/README.md).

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
- [ADR-0014](adr/0014-cluster-handle.md): The cluster handle for tests that orchestrate their own system under test (accepted; the shared gate, `OpenCluster` and `ClusterHandle` exist, the handle awaits by position and finishes a trace (B1 stage 1, #54), the registry owns and shuts down what it starts, and the kfake provider launches and stops the sidecar; accepted from the staged artifacts by a separate consumer project)
- [ADR-0015](adr/0015-fault-model.md): The fault model (accepted, partly implemented: the fault lifecycle of #68 and, on kfake, request and response holds (C2, #125) exist, the rest is planned; the four dimensions, phase guarantees, one withholding family, fault mechanism versus error origin, the evidence each record may prove; #119)
- [ADR-0016](adr/0016-resource-model.md): The resource model of the consumer API (accepted as the foundation at the G2 review of 2026-11-19, not implemented: resources, evidence, identity, lifetimes, retry-safety invariant; #54)
- [ADR-0017](adr/0017-remote-control-api.md): The remote control API (foundation accepted at the G2 review of 2026-11-19, not implemented: hosting, gRPC transport usable directly through generated bindings, attachment-based authorisation, idempotency-key retry safety, the tiered rule for unknown items; the whole remote surface accepted on 2026-11-23 as an Experimental pre-1.0 API; topology as a rule action, durable recovery, shared mode and TLS are not built; #130, #131)

## Context

KESTREL tests Kafka clients, applications, Kafka Streams, Flink Kafka integrations and proxies under normal and pathological cluster behavior. Real-broker tests remain valuable but are expensive to start, resource-intensive and hard to make repeatable under precisely timed faults.

[kfake](https://github.com/twmb/franz-go/tree/master/pkg/kfake) is the initial simulator. It must **not** become a dependency of scenarios or orchestration. We may later use a Java-native simulator, a custom engine or a real Kafka cluster. The scenario catalog and execution semantics are the stable product; simulators are replaceable infrastructure.

## Structure

The core is Java, organised as ports and adapters. Dependencies point inward.

```text
   Driving adapters       JUnit 5 | kestrel-host (remote API, gRPC) | CLI (later) | scenario files (later)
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
     inmemory-stub (test double)  |  grpc adapter -> Go kfake sidecar  |  future Java simulator  |  real Kafka

   kestrel-bootstrap: composition root; the only place implementations are discovered and wired.

   System under test ---- Kafka wire protocol (TCP) ----> simulated brokers   (never through the control plane)
```

`kestrel-host` (B1, #54, [ADR-0017](adr/0017-remote-control-api.md)) is a driving adapter beside JUnit: it serves the versioned consumer API `kestrel.remote.v1` over gRPC on loopback and maps each command onto the same `OpenCluster` and `ClusterHandle` the Java API uses (`events().await`, `finish()`), so Java owns the semantics and a Go test, or any language with gRPC, uses them through generated bindings. It is the second place permitted to use gRPC and protobuf (the first is the backend adapter), it is not a published artifact yet, and what exists is the walking skeleton and the accepted surfaces on top of it: sessions, the trace finisher, an observation stream, a bounded await, idempotency keys with `Operation.Get`, and, (B4b, #62) `State.ReadState`, a read of one state witness (a record of its own, never an observation event, with no key and no operation record; absent, unsupported and unavailable stay representable and nothing is defaulted to zero) behind the `witness.v1` feature, and (B5, #68, #143) the `Faults` service, the remote projection of the B3 fault lifecycle: arm, disarm and disarm-all are mutations (key, record, per-rule conflict boundary, an unknown effect is `UNRESOLVED` and holds that rule's boundary until the session ends), wait, state and list are reads (a wait replays from the arming cursor and says nothing about absence; only the complete trace of a finish shows a rule never matched), and what a session cannot honour is refused `unsupported` naming the missing capability ids, behind the `fault.v1` feature; the end to end path (arm, fire on an unmodified client's Produce, wait, read a partition offsets witness, finish) is verified against the real sidecar; and (C2b, #125, #58) the hold surface of the same service (the actions `HoldRequest` and `WithholdResponse`, `ReleaseHold` as a mutation, the `RESOLVED` wait and the three hold events, behind `fault.hold.v1`; a release resolves only the holds of the arming of the rule it goes through, ADR-0015 section 3a), verified end to end against the real sidecar with an unmodified Kafka client. And (D9, #144) a first cut of remote scenario runs: the `Scenarios` service validates a closed, versioned scenario definition (steps `WaitFor`, `Arm` and `ReleaseHold`; the two portable protocol assertions `FaultAppliedAssertion` and `RequestObservedAssertion`) and runs it through the same step engine as a run resource of the principal (`CREATED`, `RUNNING`, `TERMINAL` with an immutable outcome of the seven domain kinds, created idempotently by key and canonical definition, with an external workload that is signalled when its traffic is done, cancellation and caps), behind `scenario.v1`. Topology (and so a rule whose action is a cluster mutation), the rest of remote scenario execution (the run observation stream, durable recovery, parallel and conditional steps), remote oracles and the Python suite are not built remotely; the G4 automated integration gate over the surfaces above was accepted on 2026-11-20 and is a gate, not the decision; the surfaces are accepted by ADR-0017. The shared consumer contract that keeps the Java and remote surfaces from diverging is `kestrel-tests/remote-go/contracts/contracts.tsv`, implemented by both suites.

The diagram shows module dependencies. Who drives the system under test, and which plane carries what, is in [Customer testing model](#customer-testing-model).

| Module | Owns | Does not own |
| --- | --- | --- |
| `kestrel-domain` | Scenario intent, rules, events, capabilities, outcomes | Anything outside the JDK |
| `kestrel-application` | Capability gate, session lifecycle, the ports, the step engine | gRPC, JUnit, simulators, backend discovery |
| `kestrel-scenarios` | Reusable scenarios and their required capabilities | Backend calls or transport |
| `kestrel-adapters/*` | Entry points (driving) and transports (driven) | Scenario logic |
| `kestrel-backends/*` | Executing rules and reporting state for one simulator | Scenario-specific logic |
| `kestrel-bootstrap` | Discovery and wiring | Business logic |
| `kestrel-protocol` | The control-plane schema (`.proto`, versions 1 and 2, additive), an infrastructure contract, compiled by `kestrel-adapters/grpc` | The domain model |
| `kestrel-dist/*` | The published artifacts (ADR-0008): `kestrel-core`, `kestrel-backend-kfake`, the platform sidecars, and the distribution checks and release gates. Nothing is published yet; a consumer can pin a checksummed archive of the staged repository instead ([ADR-0008](adr/0008-consumer-api-distribution-release.md) F, [pinned consumption](development/pinned-consumption.md)) | Source code of its own |
| `kestrel-spikes/*` | Exploratory spikes, opt-in and excluded from the default build (a Java client against kfake) | Anything the production modules depend on |
| `kestrel-tests/*` | Architecture rules, backend contract suite, later conformance and end-to-end | |

## Backend contract

A `ClusterBackend` is a stateless handle that reports capabilities, answers preflight, and starts sessions. A `ClusterSession` is one isolated cluster for one test and exposes `faults()`, `mutations()`, `observations()` and `state()`. Every operation is scoped to a session, so concurrent tests cannot interfere. Optional ports reject operations when their capability is not advertised.

The ports are deliberately small and provisional. They grow from executable scenarios; the first vertical slice is expected to refine them.

## Scenario semantics

A scenario defines the cluster it needs, the capabilities it requires, its steps (wait for a request occurrence, arm a rule, apply a mutation), its assertions, and a deadline. It names Kafka concepts, never `ControlKey`, `Fault`, `SleepControl` or other simulator controls. Assertions are of two kinds: protocol assertions decidable from the event trace, and application assertions that also need a workload adapter's observations (for example "no record committed twice" needs to know what the application attempted).

### Illustrative portable rule

A design sketch, not an implemented DSL:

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
     | starts, stops, configures,       | Java API, or remote gRPC (first slice built, ADR-0017):
     | drives the SUT and its           | open a cluster, arm faults, read observations
     | collaborators (mock provider)    v
     |                          KESTREL Java engine   (application core, ports, scenario runner)
     v                                  |
   System under test                    | backend SPI / internal wire (ADR-0010)
   (no KESTREL dependency)              v
     |                          KESTREL-managed Kafka backend   (kfake first; other compatible backends later)
     |                                  ^
     +---- native Kafka protocol -------+   (data plane; the SUT never uses the control API)
```

Two planes never mix. The **control plane** runs from the customer harness through KESTREL's Java engine to the backend SPI and internal wire. The **data plane** connects the SUT directly to the KESTREL-managed backend using native Kafka. The SUT never participates in the KESTREL control plane. A host-to-client coordination signal, such as the proposed remote `workload.start` of Journey 3, goes to the harness, which manages the SUT itself. KESTREL does not directly manage the SUT; in scenario-runner mode a caller-supplied `WorkloadDriver` may coordinate its lifecycle.

### Two orchestration models

Both are supported and neither replaces the other.

| | Externally orchestrated ([ADR-0014](adr/0014-cluster-handle.md)) | Scenario runner ([ADR-0008](adr/0008-consumer-api-distribution-release.md) A, [ADR-0012](adr/0012-scenario-runner.md)) |
| --- | --- | --- |
| Entry point | `OpenCluster` returning a `ClusterHandle` | `ExecuteScenario` over a `Scenario` |
| Owns the SUT's lifecycle and stimuli | The harness | The caller, through a supplied `WorkloadDriver` that the engine starts once the first `WaitFor` is armed |
| Steps, assertions, outcome | None: the handle runs no steps and classifies no outcome | KESTREL runs the steps, evaluates the assertions on a completed trace and returns a `ScenarioResult` |
| Customer assertions | Ordinary test code over the handle's evidence and the harness's own observations | `ApplicationAssertion`s over the `WorkloadObservations` the driver returns |
| What the result means | KESTREL's evidence supports the larger test; the harness decides what passed | A KESTREL outcome proves only the assertions included in that execution |

A `WorkloadDriver` is a caller-supplied integration adapter. It may drive an in-process Kafka client, or coordinate an external SUT on the caller's behalf; KESTREL invokes it but implements no SUT-specific lifecycle or assertion. The remote surface (ADR-0017) offers the first model directly and the second only through declarative assertions over reported observations (`SignalWorkload.report`).

### Who owns which assertion

KESTREL distinguishes customer-supplied evidence from protocol observations and from authoritative backend-state witnesses, and does not infer one from another. A state witness is a record of its own (`StateSnapshot`), taken while a session is open and judged after the trace is complete; its frontier is optional and backend-supplied, its consistency guarantee is named and refusable, and unsupported, unavailable or absent evidence never becomes a pass (ADR-0006 section 7, ADR-0012).

| Assertion | Owner of its meaning | Evidence provider |
| --- | --- | --- |
| The specified Kafka fault occurred | KESTREL scenario contract | KESTREL observations |
| The consumer offset was not committed | KESTREL scenario contract | Backend witness, if the backend offers one; otherwise refused, never inferred |
| The payment was charged exactly once | Customer | The customer's mock payment provider |
| The SUT recovered and continued processing | Customer | SUT telemetry and harness observations |

The acceptance workflow that exercises all four rows is W20 in [api-workflows.md](design/api-workflows.md).

## Capabilities and outcomes

Backends declare fine-grained capabilities; scenarios declare requirements. Capabilities are checked at **preflight** (static capabilities plus requested configuration, before provisioning) and again at **runtime** (what the started session supports). A scenario ends as exactly one of `Passed`, `Failed`, `Unsupported`, `Inapplicable`, `Invalid`, `Cancelled` or `InfrastructureError`, and only `Passed` is a pass. A scenario's required capabilities are derived from its steps and assertions (qualified by phase, Kafka API, action and error, using numeric Kafka ids), not trusted from what its author declared. A missing capability is `Unsupported` only while it is negotiated; any `CapabilityMissing` raised after negotiation succeeded (a backend that broke its promise, or an operation the scenario did not require) ends as `InfrastructureError`, so a suite that skips unsupported scenarios cannot hide the defect. A suite policy decides whether `Unsupported` fails the build; it never changes the status. Details in [ADR-0004](adr/0004-capability-negotiation-and-no-silent-pass.md).

Kafka compatibility (ADR-0007) is a separate axis, settled first and entirely before provisioning. A scenario's compatibility requirements (a feature in a state, an API version range, a client protocol mode) are evaluated by a pure domain function against the *declared* profile from a small verified registry and the workload's declared client profile. A target that cannot meet them is `Inapplicable`; what the registry cannot settle is put to the backend, which promises a profile or answers `Unsupported`; whatever stays unresolved is `Unsupported`, since a cluster is never provisioned to find out. A scenario may have **variants**: the shared intent and assertions stay on the scenario, and each variant adds its applicability, its steps and its runtime premises. The gate selects exactly one before provisioning (ambiguity is `Invalid`, nothing applicable is `Inapplicable`, anything unresolved is `Unsupported`; never an order or a weaker fallback), and the scenario is handed on resolved to that variant, so capabilities are derived from, and negotiated for, only the steps that will run. After start the session's *effective* profile must match the promise, and a deviation is an `InfrastructureError`, never a skippable `Unsupported`. A runtime premise the observed trace contradicts turns a pass or failure into `Invalid`. `Inapplicable` and `Invalid` are never passes, and `Invalid` always fails the build. The result records the selected variant and the verdicts behind it.

## kfake integration strategy

The feasibility spike ([report](spikes/kfake-feasibility.md)) tested kfake's public API against KESTREL's contracts. In summary:

- **Supported through public API:** request matching and counting, before-apply faults, after-apply *errors* for a short allow-list of (API, error) pairs, leader changes (including atomically with a fault, and while a request is held), request holding, session isolation, and an unmodified Java client.
- **Workaround:** an after-apply *disconnect* or dropped response, which kfake's `Fault` and `ControlKey` cannot do, is achieved by wrapping the kfake listener (`ListenFn`), in production since #45 ([ADR-0013](adr/0013-kfake-transport-view.md)). It rests on undocumented behavior, so a documented upstream hook is the proper fix. Prefer narrowly scoped upstream contributions to an early fork.
- **Partial:** state inspection (no record contents: committed offsets and partition offsets are read as witnesses, the log is not, ADR-0006 section 7) and observation (no native event stream; events must be built from the transport layer).
- **Extended (C1, #56, [ADR-0011](adr/0011-kfake-backend.md)):** OffsetCommit has topic-partition and consumer-group extraction and typed before-apply errors (codes 12, 15, 16, 29, 30) behind `fault.before-apply.error.api-8.code-N` and `fault.match.api-8.group`, proven by the generic `OffsetCommitFaultContract` against the double, the hosted double and the real sidecar; overlapping rules are decided by the earliest armed, and an error fault on an `acks=0` Produce fails the run instead of being substituted by a disconnect (ADR-0015 section 8). An after-apply error answer and a partial failure need response patching and stay refused.
- **Resolved (#5, [ADR-0005](adr/0005-request-identity-and-occurrence-counting.md)):** `Fault.When` is called once per entity, so occurrences are counted by a backend-local request engine instead (`adapter/requestmatch` in the kfake backend). An occurrence counts requests, never the entities inside them, and the same request identity is shared with the observation model, which records `RequestObserved`, `RuleArmed` and `RuleMatched` through a backend-local recorder (`adapter/recorder`, `adapter/observe`, [ADR-0006](adr/0006-observation-contract.md)).

The three request-lifecycle cases are not interchangeable and map to different mechanisms: answering **before** processing (`Fault`, `ControlKey`), changing state **then** altering the acknowledgment (`Fault` for allow-listed errors, the transport wrapper for disconnect and drop), and acting **after** a state transition. A scenario needing a stage the backend cannot honor is unsupported, and capabilities are qualified by phase, API and action so that nothing is overclaimed.

## Cross-backend conformance

Real Kafka remains the reference for protocol-visible behavior. For selected scenarios, run a controlled workload against real Kafka, run the same scenario against the simulator, and compare semantic invariants rather than broker-internal timing or an exact ordering of independent events. Document deviations and scope compatibility claims to the tested Kafka versions. Real-cluster tests are still needed for broker plugins, storage and replication behavior, true resource saturation and performance.

What conformance compares and records is defined in [ADR-0009](adr/0009-conformance-contract.md) (accepted; the harness is not built): semantic outcomes and correctness invariants, never identical traces or timings; real Kafka must pass first (a failing reference gives no verdict, and a subject failure against a passing reference is a deviation, never an equivalent failure); the intended fault must be shown to have occurred at the required stage on both sides, or the comparison is inconclusive; unsupported, inapplicable, invalid, cancelled and void runs stay visible; every run records the KESTREL, backend, Kafka (effective profile), client and variant it used. Executable conformance waits for the production backend, control protocol and scenario runner (#35, #36, #37, #38); no harness is built around the spike broker.

## What exists, and what is next

**Exists:** the Gradle multi-module build with a committed wrapper and CI; the minimal domain model; the session-scoped ports and the capability-gated `ScenarioExecutionService`; the composition root with `ServiceLoader` discovery; the in-memory stub; the layered backend contract suite with its honesty check; ArchUnit rules that fail the build; and the kfake feasibility spike (Go tests, a transport-level fault wrapper, and an opt-in Java client test).  The kfake backend is built (ADR-0011) and, with the scenario runner, the cluster handle and the JUnit 5 adapter, is described below.

Kafka compatibility profiles and their evaluation exist in the core with a first registry adapter (`kestrel-adapters/compatibility-registry`, #24); scenario variants with exact three-valued selection, runtime premises and a recorded selection exist too (#25); the conformance matrix is #26.

**First vertical slice (next):**

1. ~~Build the observation model on the request identity from ADR-0005 (#6).~~ Done: the contract is [ADR-0006](adr/0006-observation-contract.md); the Java types and ports are in place and the kfake adapter has the recorder (`adapter/recorder`) and an observer over the request engine (`adapter/observe`). `FaultApplied` is recorded by the fault layer of the kfake backend (#36); `ResponseWritten` and `ConnectionClosed` by its transport view (#45, [ADR-0013](adr/0013-kfake-transport-view.md)). Typed, capability-gated fields on events start with the producer identity of a request (#61, [ADR-0006](adr/0006-observation-contract.md) "Typed fields").
2. ~~Author the control protocol and the gRPC adapter from the spike's findings.~~ Done (#35): [ADR-0010](adr/0010-control-protocol.md). The adapter passes the backend contract suite against a Java host of the protocol and against the Go sidecar.
3. ~~Implement the kfake backend (sidecar hosting one cluster per session) and run a real, unmodified Kafka producer through it.~~ Done (#36): [ADR-0011](adr/0011-kfake-backend.md). The backend contract suite passes against the real sidecar through the adapter, with an unmodified Kafka client making the traffic; it advertises only what a contract proves. The transport layer followed (#45, [ADR-0013](adr/0013-kfake-transport-view.md)): response and connection events and the loss of the acknowledgment of an applied Produce, with a contract that reads the log; before-send faults and after-apply error answers are still refused. Independent bind and advertised broker endpoints with pinned ports followed (#83, part of #55; topic administration followed in #84, and broker add and remove in #85; partition expansion and the lifecycle kfake cannot model are #90 and #91).
   The scenario runner is done too (#37): [ADR-0012](adr/0012-scenario-runner.md). `StepScenarioRunner` runs a fault, an observation wait and assertions end to end on the in-memory double and the production sidecar; assertions are decided only on a trace the backend has completed, and every other way a run can end is its own outcome. The scenario run as a vertical slice is done (#38): `FirstVerticalSliceTest` runs one scenario (an error on the first Produce, a retrying unmodified client, and the recovery invariant) through `ScenarioExecutionService` on the sidecar and gets `Passed` from a trace the backend completed; the same `Scenario` on the in-memory double is `Unsupported(PREFLIGHT)`, and with a client that does not retry the invariant fails. It adds no contract or port. The fault lifecycle follows (#68): the runner judges the faults a scenario arms on the complete trace (a fault that never matched is `Invalid`, one that matched without executing is an `InfrastructureError`), disarms what it armed however the run ends, and `ClusterHandle.faultLifecycle()` gives a typed fault handle with hit counts and a bounded, race-safe wait ([ADR-0004](adr/0004-capability-negotiation-and-no-silent-pass.md), [ADR-0012](adr/0012-scenario-runner.md), [ADR-0015](adr/0015-fault-model.md)).
4. Write the capability contract tests (fault arming that proves the rule was active before traffic, the right occurrence matched, and the fault executed; observation replay and loss; network reachability and isolation) before the backend advertises anything.
5. Add a second backend that processes requests, to prove portability for real.

## Consumption and distribution

How a developer consumes KESTREL (JUnit 5, a programmatic API and a future CLI as driving adapters over `ExecuteScenario`), which artifacts are public, how the Go sidecar is packaged and launched without a local Go or Docker, how the four versions (release, control protocol, Kafka compatibility, client library) stay distinct, and the release policy are decided in [ADR-0008](adr/0008-consumer-api-distribution-release.md) (accepted, partially implemented). It changes no module, port or contract: it states what is published and how, and what a JUnit run does with each outcome (only `Passed` passes).

## Alternatives considered

| Alternative | Why not chosen |
| --- | --- |
| Scenarios call kfake directly | Cheapest at first, but locks scenarios to a Go implementation and its controls |
| Build a complete custom simulator immediately | Large maintenance burden before the scenario model is validated |
| Real Kafka only | Realistic, but does not address startup cost, resource use or tight fault synchronization |
| Limit every backend to the same minimal features | Easy portability at the price of the advanced scenarios that motivate the project |
| Core in Go with in-process kfake | Simpler runtime story, but weaker fit for JVM-based targets, JUnit and the scenario domain model (ADR-0002) |

## Open questions

- Which upstream kfake changes (a documented after-apply disconnect action, connection identity, a request-lifecycle callback) should we propose, and when?
- What is the minimum useful inspection API for groups, transactions, records and offsets?
- How should the runner represent acceptable concurrent outcomes and partial-order traces?
- What are the initial Kafka versions and client/runtime compatibility targets? [ADR-0007](adr/0007-kafka-compatibility.md) defines the compatibility model; the model is implemented (#24) with one verified fact, and the initial targets are chosen when the matrix is built (#26).
