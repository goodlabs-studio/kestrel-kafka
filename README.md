# KESTREL

**Kafka Edge-case Simulation, Testing & Resilience Evaluation Lab**

KESTREL is an experimental framework for testing how Kafka clients and applications behave when the cluster does not. It aims to run **repeatable Kafka protocol and failure-recovery scenarios** against lightweight, programmable cluster backends—without starting a full Kafka deployment for every test.

The project lives at **`kestrel-kafka`**.

> **Status: foundation, a kfake feasibility spike, and the observation model.** The Java module structure, domain contracts, capability model, architecture tests and an in-memory test double are in place, and a spike has shown what kfake can and cannot do through its public API (see the [feasibility report](docs/spikes/kfake-feasibility.md)). The request-matching engine and the observation recorder (events, strict replay, bounded retention) exist inside the kfake adapter, the Java core evaluates Kafka release, API-version and feature compatibility apart from backend capabilities (ADR-0007), the control protocol (version 1), the Java gRPC adapter, the scenario runner (ADR-0012) and the production kfake backend (a Go sidecar, with a transport view that records responses and connections and can lose the acknowledgment of an applied Produce, ADR-0013) exist and pass the backend contract suite end to end (ADR-0010 and ADR-0011). An unmodified retrying Kafka producer already passes a scenario through the engine against the sidecar (#38). There is still no scenario catalog, YAML, CLI, JUnit adapter or published artifact (ADR-0008 proposes them), and the backend advertises only what it can prove (before-apply and after-apply-disconnect faults on Produce, a leader move, and six event types). The architecture below describes the intended direction, not completed functionality or compatibility guarantees.

## Why KESTREL?

Real Kafka clusters remain essential for integration, compatibility, and performance testing. However, relying on them for every resilience scenario introduces substantial startup cost, resource usage, and timing-dependent behavior.

KESTREL targets the space between mocked application unit tests and full-cluster integration tests:

- **Deterministic fault injection:** Trigger a specific failure on a particular request or Kafka state transition, rather than waiting for a wall-clock timer.
- **Reusable scenario catalog:** Share happy-path, failure, and recovery scenarios across projects.
- **Real Kafka protocol:** Run unmodified clients and applications against simulated broker endpoints wherever supported.
- **Fast, lightweight execution:** Avoid real broker infrastructure for tests that only require protocol-observable behavior.
- **Backend independence:** Start with [kfake](https://github.com/twmb/franz-go/tree/master/pkg/kfake) as a Go sidecar, without coupling scenarios to it or preventing a future Java-native or custom backend.
- **Observable recovery:** Assert progress, correctness, and bounded failure behavior—not merely that an error was injected.

## Intended use cases

KESTREL is designed for testing Kafka client libraries, Kafka proxies, consumer/producer applications, Kafka Streams, and Flink Kafka integrations. Support for each runtime and protocol feature must be demonstrated with compatibility tests; it is not assumed.

Examples of target scenarios:

- A Produce request is applied, but its acknowledgment is lost.
- A partition leader or group coordinator changes mid-operation.
- A consumer encounters a rebalance or stale metadata.
- A transactional producer sees a recoverable or terminal error.
- One broker becomes slow while others remain responsive.
- A client receives quota-related throttling and later recovers.
- Multiple faults occur in a precisely controlled order.

## Architecture at a glance

The core is a Java library organised as ports and adapters (Clean Architecture): dependencies point inward, and simulators are replaceable adapters.

```text
  Driving adapters:  JUnit 5 | CLI | scenario files          (later)
                              |
                              v
        Application   ExecuteScenario, capability gate, session lifecycle
                              |   defines the ports
                              v
        Domain        Scenario, FaultRule, events, capabilities, outcomes
                              ^
                              |   implement the ports
  Backends:  in-memory stub | gRPC adapter -> Go kfake sidecar | Java simulator | real Kafka
                                   (initial)                       (potential)      (potential)

  System under test --- Kafka wire protocol (TCP) ---> simulated brokers
```

The **scenario engine describes and orchestrates behavior**. Each **backend executes fault rules locally**, atomically, at a declared point in the request lifecycle: rules are installed and acknowledged before traffic arrives, so the engine is never in the request path. Kafka traffic flows directly between the system under test and the backend, not through the control plane.

Every operation belongs to an isolated **cluster session**, so concurrent tests cannot interfere. Backends report **capabilities**; a scenario that requires an unsupported capability ends as `Unsupported`, never as `Passed`. A scenario's requirements are derived from its steps and assertions, so they cannot be under-declared, and a capability rejected *after* negotiation succeeded is an infrastructure error, not an unsupported scenario.

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) and the [ADRs](docs/adr/) for the boundaries, determinism model and trade-offs.

## Example scenario (proposed syntax)

This illustrates the intended expression of a test. Scenarios are modelled in Java first; no YAML loader or step runner exists yet, and a declarative format will follow proven semantics.

```yaml
name: producer-ack-lost-after-append
requires:
  - produce.after-apply-disconnect
  - producer-state-inspection

cluster:
  brokers: 3
  topics:
    - name: orders
      partitions: 1

fault:
  match:
    api: Produce
    topic: orders
    partition: 0
    occurrence: 3
  action:
    disconnect: true
    stage: after_apply

assertions:
  - fault_was_applied
  - application_made_progress
  - no_duplicate_committed_records
```

In a real test, application-level correctness assertions require a workload driver and observable output. Backend support for an `after_apply` disconnect must be verified—not assumed for kfake.

## Scope and non-goals

**In scope:** Kafka protocol-visible state, controlled faults, scenario sequencing, event traces, capability negotiation, and recovery assertions.

**Not initially in scope:** Reimplementing Kafka's controller/storage/replication internals, accurately modeling real CPU/network/disk contention, replacing real-broker tests, or guaranteeing deterministic thread scheduling in arbitrary client runtimes.

The goal is deterministic **fault and state-transition behavior**, not a claim that an unmodified distributed application will execute identically on every run.

## Milestones

1. **Foundation (done):** Gradle multi-module build and wrapper, minimal domain model, session-scoped ports, capability-gated execution service, composition root, in-memory stub, layered backend contract suite, ArchUnit rules, CI, and ADRs.
2. **kfake feasibility spike (done):** Verdicts and a recommendation for each deterministic fault-execution need, with executable evidence against franz-go and the Java client. Headline: everything is achievable through public API except an after-apply disconnect, which works through a workaround and should become an upstream kfake extension. See [docs/spikes/kfake-feasibility.md](docs/spikes/kfake-feasibility.md).
3. **Observation model (done, #6, #21):** The ADR-0006 contract is implemented: the event vocabulary and ports in the Java core, a backend-local recorder with strict replay in the kfake adapter, and the Java observation capability contract in the backend contract suite (proven against a test double and, since #36 and #45, against the real sidecar through the adapter, which advertises all six event types).
4. **Kafka compatibility profiles and scenario variants (done, #24 and #25):** A Kafka target replaces the protocol version, a profile states what a cluster presents, and requirements are evaluated apart from capabilities: inapplicable targets, unresolved compatibility and a session that deviates from its backend's promise each end differently ([ADR-0007](docs/adr/0007-kafka-compatibility.md)). A semantic scenario can have variants (for example classic and KIP-848 consumer groups): one is selected exactly and before provisioning (ambiguity is `Invalid`, no applicable variant is `Inapplicable`, an unresolved one is `Unsupported`, never a weaker fallback), capabilities are derived from the selected variant only, and the result records which variant ran and why. The conformance matrix (#26) follows.
5. **First vertical slice:** The control protocol and the Java gRPC adapter are done (#35, [ADR-0010](docs/adr/0010-control-protocol.md)): version negotiation, typed failures, session ownership by client-chosen ids, and an observation stream with strict replay, gap detection and credit-based flow control. The production kfake backend is done (#36, [ADR-0011](docs/adr/0011-kfake-backend.md)): the backend contract suite passes against the real sidecar through the adapter, and an unmodified Kafka producer is faulted deterministically with the events observed. The scenario runner is done (#37, [ADR-0012](docs/adr/0012-scenario-runner.md)). The first vertical slice is done (#38): an unmodified, retrying Kafka producer, an error injected on its first Produce, and a recovery invariant, run through `ScenarioExecutionService` against the sidecar and reported as `Passed`; the same scenario on the in-memory double is `Unsupported(PREFLIGHT)`, and a client that does not retry fails the invariant (`kestrel-tests/kfake-backend`, `FirstVerticalSliceTest`). The transport layer is done for the central case (#45, [ADR-0013](docs/adr/0013-kfake-transport-view.md)): the sidecar records `ResponseWritten` and `ConnectionClosed` and can apply a Produce and lose its acknowledgment, proven by a contract that reads the log and by an idempotent retrying producer that recovers (`LostAcknowledgmentRecoveryTest`). Typed observations are done (#61, ADR-0006): `RequestObserved` carries the producer id, epoch, transactional id and every batch's base sequence, the fetch session, the group identity (classic generation or KIP-848 member epoch) and the frame size, and `ResponseWritten` the per-partition errors of the response and its size, each read from the wire for the request version that carries it, each behind its own capability and contract, and `EventTrace` answers questions over an intact trace with three-valued filters, and says whether the stream had ended. The lost-acknowledgment test now shows from the trace that the retry was the same batch. Still to do: before-send faults, after-apply error answers, a second Kafka client for the wrapper and the upstream kfake extension (#7).
6. **Three contract scenarios:** An error on the Nth Produce, a leader change during traffic, and a post-append acknowledgment loss (unsupported where the backend cannot do it).
7. **Scenario runner (done, #37):** `StepScenarioRunner` executes `Inject`, `WaitFor` and `Mutate` in order against a session, with a deadline and cancellation, and evaluates protocol and application assertions on a trace the backend has said is complete; the application under test is a caller-supplied `WorkloadDriver`. Every way a run ends is a distinct outcome and only a verdict on a complete trace passes ([ADR-0012](docs/adr/0012-scenario-runner.md)). Runtime premises are checked by the runner on that same complete trace, before any assertion (#34; a premise on a lost, gapped or incomplete trace is an `InfrastructureError`, never `Invalid`).
8. **Second request-processing backend:** Prove portability by running the same scenario unchanged against two backends.
9. **Conformance:** Compare selected outcomes against real Kafka and document deviations. The comparison contract, result record and initial (unrun) matrix are defined in [ADR-0009](docs/adr/0009-conformance-contract.md); execution waits for the vertical slice (#38) and is tracked by #26.

## Design principles

- **Scenarios must not import or reference kfake internals.**
- **Dependencies point inward, and the rule is enforced** by Gradle module boundaries and ArchUnit tests that fail the build.
- **Control-plane portability matters; Kafka traffic stays on the Kafka wire.**
- **No unverified simulation guarantees.** State and protocol fidelity are tested against real Kafka.
- **Fail loudly on missing capabilities.** Unsupported is not success, and a backend cannot advertise a capability without passing its contract.
- **Favor a small stable contract over a broad hypothetical abstraction.**

## Repository layout

```text
kestrel-domain/        domain model (JDK only)
kestrel-application/   use cases and ports
kestrel-bootstrap/     composition root; backend discovery and wiring
kestrel-scenarios/     scenario catalog (empty so far)
kestrel-adapters/      compatibility-registry (the first verified Kafka facts); grpc (the control-protocol client); junit5, cli, scenario-yaml (placeholders)
kestrel-backends/      inmemory-stub (Java test double), kfake (the Go sidecar backend, plus the spike)
kestrel-dist/          the published artifacts (ADR-0008): kestrel-core, kestrel-backend-kfake, the platform sidecars; the distribution checks and release gates. Nothing is published yet
kestrel-protocol/      control-plane schema (.proto, version 1); compiled by kestrel-adapters/grpc
kestrel-spikes/        exploratory spikes, opt-in (Java client against kfake)
kestrel-tests/         architecture rules, backend contract suite, kfake-backend (the contract suite against the real sidecar), conformance and e2e placeholders
docs/                  architecture overview and ADRs
```

## Building

Requires a JDK (the build uses a Java 17 toolchain; change `kestrel.javaRelease` in `gradle.properties`) and Go 1.26 or newer, which the build needs: it generates the Go bindings of the control protocol, builds the kfake sidecar and runs the backend contract suite against it (kfake sets that minimum).

```text
./gradlew build                      # compile with -Werror, unit tests, contract suite (also against the real sidecar), architecture rules, go vet and go test -race
./gradlew :kestrel-backends:kfake:generateGoWire   # the generated Go bindings, needed before plain go commands
cd kestrel-backends/kfake && go build ./... && go vet ./... && go test -race ./...
./gradlew -Pkestrel.spikes :kestrel-spikes:kfake-java-client:test   # opt-in spike; needs Go on the PATH
```

The Java package root and Gradle group are `studio.goodlabs.kafka.kestrel`; the Go module path is `github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake`.

## Documentation

- [Architecture overview](docs/ARCHITECTURE.md)
- [Releasing](docs/RELEASING.md): the release procedure, gates and recovery (no release has been made)
- [kfake feasibility spike](docs/spikes/kfake-feasibility.md)
- [ADR index](docs/adr/README.md): decision and implementation status of every ADR
- [ADR-0001: Clean Architecture and the dependency rule](docs/adr/0001-clean-architecture-dependency-rule.md)
- [ADR-0002: Java core, Go kfake sidecar](docs/adr/0002-java-core-go-sidecar.md)
- [ADR-0003: Backend portability contract](docs/adr/0003-backend-portability-contract.md)
- [ADR-0004: Capability negotiation and the outcome taxonomy](docs/adr/0004-capability-negotiation-and-no-silent-pass.md)
- [ADR-0005: Request identity and occurrence counting](docs/adr/0005-request-identity-and-occurrence-counting.md)
- [ADR-0006: Observation contract](docs/adr/0006-observation-contract.md)
- [ADR-0007: Kafka release, protocol and feature compatibility](docs/adr/0007-kafka-compatibility.md) (accepted, implemented)
- [ADR-0008: Consumer API, distribution and release strategy](docs/adr/0008-consumer-api-distribution-release.md) (accepted, partially implemented; nothing is published yet)
- [ADR-0009: Conformance matrix, comparison contract and result record](docs/adr/0009-conformance-contract.md) (accepted; the harness is not built)
- [ADR-0010: The control protocol and the gRPC adapter](docs/adr/0010-control-protocol.md) (accepted, verified)
- [ADR-0011: The kfake backend](docs/adr/0011-kfake-backend.md) (accepted, verified)
- [ADR-0012: The scenario runner](docs/adr/0012-scenario-runner.md) (accepted, verified)
- [ADR-0013: The transport view of the kfake backend](docs/adr/0013-kfake-transport-view.md) (accepted, implemented, experimental)

## Contributing

KESTREL is at the architecture-validation stage. The most useful early contributions are reproducible Kafka failure cases, recovery invariants, compatibility tests, and feedback on the backend contract. Implementation and contribution conventions will be added as the prototype takes shape.

## License

Copyright 2026 GoodLabs Studio.

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE) for the full text. Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an "AS IS" BASIS, without warranties or conditions of any kind.
