<p align="center">
  <img
    src="docs/assets/kestrel-logo.svg"
    alt="KESTREL logo"
    width="180"
  />
</p>

# KESTREL

**Kafka Edge-case Simulation, Testing & Resilience Evaluation Lab**

KESTREL is an experimental framework for testing how Kafka clients and applications behave when the cluster does not.

KESTREL provides a controllable Kafka test environment and a scenario engine for orchestrating failures, collecting evidence, and verifying recovery behavior. Customers run their own systems under test against KESTREL-managed Kafka endpoints, while their test harnesses retain control of application lifecycle and business-specific assertions.

It aims to make **Kafka failure-recovery testing precise, repeatable, and verifiable** by defining scenarios that exercise unmodified clients over the Kafka wire protocol. Scenarios are independent of the underlying backend, allowing lightweight broker simulators today and potentially real Kafka clusters in the future.

The goal is not simply to make Kafka tests faster. It is to make complex failure scenarios easier to reproduce, recovery behavior easier to verify, and resilience testing a routine part of development.

> **Project status: experimental.** The core scenario orchestration, capability negotiation, observation model and the first backend (kfake) are implemented and tested. A programmatic API and a JUnit 5 adapter for running a scenario or opening a cluster exist and are checked from the packaged artifacts. A reusable scenario catalog, scenario files, a CLI and real-Kafka conformance testing are still in development, and nothing has been released or published. See the [ADR index](docs/adr/README.md) for what is decided and how completely it is implemented, and the GitHub issues for planned work.

## Why KESTREL?

**Kafka clients are designed to recover from failures. Proving that they recover correctly is much harder.**

Consider a producer whose write succeeds but whose acknowledgment disappears. A consumer whose coordinator changes mid-operation. A partition leader that becomes unavailable just as a client retries. Or a sequence of failures that exposes a recovery bug that rarely occurs in production.

These are exactly the conditions under which correctness matters most. Yet they are among the hardest to reproduce and verify reliably.

Traditional approaches have significant limitations:

- **Real Kafka integration tests** provide authentic broker behavior, but precisely triggering protocol-level failures can be difficult. Killing a broker or disconnecting a socket does not guarantee which requests were processed, what state was committed, or which responses reached the client. Tests also incur infrastructure setup, execution and cleanup costs.
- **Timing-based fault injection** introduces uncertainty. A test that depends on a failure occurring at just the right moment can be flaky, difficult to debug, and sensitive to environmental conditions.
- **API-level mocks** are fast and controllable, but bypass the Kafka wire protocol. They cannot establish how an unmodified client actually handles broker responses, connection failures, metadata changes or retries.
- **Ad hoc failure tests** are difficult to maintain and reuse. Fault orchestration, application-specific assertions and diagnostic tooling often become tightly coupled, making systematic coverage of failure scenarios impractical.

KESTREL aims to address these problems through a common framework for expressing, executing and verifying resilience scenarios.

### What KESTREL provides

- **Precise fault injection:** Target particular protocol requests and state transitions rather than relying on wall-clock timing or chance.
- **Real client behavior:** Exercise unmodified Kafka clients and applications over actual Kafka protocol connections, without replacing their networking or recovery logic with mocks.
- **Observable recovery:** Capture protocol-level events and assert what happened after a fault—not merely that the fault was injected. Verify progress, correctness and expected recovery behavior.
- **Reusable scenarios:** Define failure sequences and recovery expectations independently of individual applications and backend implementations, building toward a shared catalog of resilience tests.
- **Explicit capabilities:** Every backend declares which behaviors it supports. A scenario requiring an unavailable capability produces `Unsupported`, never a misleading `Passed`.
- **Replaceable backends:** Separate scenario orchestration from fault execution. Lightweight simulation enables fast, controlled tests, while the architecture leaves room for other simulators and potentially real Kafka clusters.

### How KESTREL differs from broker simulators and fault proxies

Tools such as [franz-go kfake](https://github.com/twmb/franz-go/tree/master/pkg/kfake), [krafka FakeBroker](https://docs.rs/krafka/latest/krafka/testing/struct.FakeBroker.html) and [Apache Kafka's protocol fault-injection proxy](https://issues.apache.org/jira/browse/KAFKA-21074) provide mechanisms for simulating Kafka behavior or injecting faults. They can be used directly to build resilience tests, including tests of unmodified Kafka clients.

**KESTREL operates one layer above these mechanisms.** Its purpose is to provide a reusable framework for defining, coordinating and verifying Kafka failure-recovery scenarios against real applications and clients.

The distinction is in how a test is constructed:

- **The customer's test harness** controls the system under test (SUT), provides test stimuli, and owns application-specific expectations and assertions.
- **KESTREL** provisions or attaches to a compatible Kafka backend, coordinates supported faults, captures evidence, and evaluates the assertions included in its scenario execution.
- **The backend** provides Kafka-compatible endpoints and implements the requested behavior within its advertised capabilities.
- **The SUT** communicates directly with those endpoints using the native Kafka protocol. It has no dependency on KESTREL.

The customer's test harness can manage its SUT independently while using KESTREL's Java API to control the Kafka test environment. Alternatively, KESTREL's scenario runner can invoke a caller-supplied workload adapter to coordinate the test. A versioned remote control API has its first slice (a Java host serving a gRPC contract that a Go test uses through generated bindings: sessions, an observation stream, a bounded await and idempotent commands; not yet published, with, as Proposed surfaces, witnesses, faults and holds; remote scenario execution, topology and a Python suite are still to come). See the [customer testing model](docs/ARCHITECTURE.md#customer-testing-model).

KESTREL currently uses kfake as its first backend. Other simulators and real Kafka clusters are potential future backends, subject to capability support and conformance testing.

The goal is not to replace Kafka simulators or fault-injection tools, but to make the resilience tests built around them easier to express, repeat and verify.

### Beyond simulation

KESTREL's first backend uses [kfake](https://github.com/twmb/franz-go/tree/master/pkg/kfake), a programmable Kafka broker simulator, to execute controlled failures with relatively little startup time or resource overhead.

But **KESTREL is not intended to be limited to simulated brokers**.

A future real-Kafka backend could execute compatible scenarios against actual brokers, using cluster management and protocol-aware fault injection where necessary. Such a backend would not necessarily support every fault available in a simulator, and some scenarios would have different execution constraints.

Explicit capability negotiation makes those differences visible rather than hiding them.

The long-term opportunity is to define a resilience scenario once, execute it against appropriate backends, and compare the resulting behavior. Simulated backends could provide fast feedback during development, while real-Kafka execution could validate compatibility, uncover simulator discrepancies and exercise genuine distributed-system behavior.

Real Kafka remains essential. KESTREL aims to make both simulated and real-broker resilience testing more systematic—not to replace one with the other.

## Use cases

KESTREL is aimed at Kafka client libraries, Kafka proxies, producer and consumer applications, Kafka Streams and Flink Kafka integrations. Support for each runtime and protocol feature has to be demonstrated, not assumed.

**Demonstrated today**, with an unmodified Apache Kafka client against the kfake backend:

- An error on the first Produce request, which a retrying producer recovers from.
- A Produce that is applied but whose acknowledgment is lost, from which an idempotent producer recovers without duplicating the record.

**Target scenarios** include:

- Partition leader changes, broker unavailability and stale metadata.
- Group coordinator changes, consumer rebalances and recovery.
- Transactional errors, fencing and ambiguous outcomes.
- Slow brokers, delayed responses and quota throttling.
- Connection failures at specific points in protocol exchanges.
- Multiple faults applied in a controlled sequence, with assertions on recovery and data correctness.

These are development targets, not claims of current backend coverage. Each scenario requires explicit backend capabilities and corresponding tests.

## Architecture

KESTREL uses a Java core organised as ports and adapters (Clean Architecture): dependencies point inward, and simulators are replaceable adapters.

The scenario engine coordinates scenario execution, backend lifecycle, capabilities, observations and assertions. In the current kfake backend, fault rules are evaluated locally and atomically, so the engine is never in the request path.

The harness owns the system under test; KESTREL owns scenario control and evidence; the system under test only sees Kafka.

```text
                    Customer test harness
                    /                   \
           Control API                SUT lifecycle,
          Java / gRPC*              stimuli, assertions
              |                           |
              v                           v
+-----------------------------+     +------------------+
|           KESTREL           |     |   Customer SUT   |
|                             |     |                  |
|  Java scenario engine       |     |  Kafka producer  |
|  Faults, evidence, outcomes |     |  and/or consumer |
|             |               |     +------------------+
|             v               |               |
|  Backend SPI / internal RPC |               |
|             |               |               |
|             v               |               |
|  +-----------------------+  |               |
|  | Kafka backend         |<-----------------+
|  | kfake first           |  |   native Kafka
|  | Broker endpoints      |  |   wire protocol
|  +-----------------------+  |
+-----------------------------+

* A versioned external gRPC API (`kestrel.remote.v1`, ADR-0017) is accepted as an Experimental, pre-1.0 API and implemented by `kestrel-host`, which is not published.
```

The module dependency diagram is in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

The separation between scenario definitions and backend execution is deliberate:

- **The scenario specifies** the conditions to create, the faults to apply and the outcomes to verify.
- **The backend determines** how to produce those conditions, subject to its declared capabilities.
- **The observation model records** the available evidence for assertions and diagnostics.
- **The scenario result reflects** whether the requirements were supported and the expected outcomes were observed.

Backends are not assumed to be behaviorally equivalent. A simulated leader error is not necessarily equivalent to a real Kafka leader election, and a response dropped after a simulated write is not automatically equivalent to a write committed by a real broker.

Such distinctions must be represented by scenario requirements and backend capabilities rather than silently approximated.

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the modules, determinism model and trade-offs, and [docs/adr/](docs/adr/README.md) for the decisions.

## Scope

**In scope:**

- Kafka protocol-visible state and client interactions.
- Controlled fault injection and scenario sequencing.
- Event traces, observations and recovery assertions.
- Backend capability negotiation and explicit unsupported outcomes.
- Reusable scenario definitions independent of a specific backend.
- Validation of supported behavior against real Kafka as the project develops.

**Not in scope:**

- Reimplementing Kafka's controller, storage or replication internals.
- Simulating real CPU, network or disk contention with production fidelity.
- Replacing real-broker integration, compatibility or performance testing.
- Guaranteeing deterministic thread scheduling in arbitrary client runtimes.
- Assuming that simulated and real Kafka backends can reproduce every failure with identical semantics.

**Determinism has a specific meaning in KESTREL.** The objective is to control when and how faults are applied relative to observable protocol events and backend state transitions. It is not to guarantee that every execution of a distributed client application follows an identical schedule.

Recovery assertions should verify meaningful behavioral outcomes rather than depend on incidental timing or event ordering.

## Getting started

There is no public quickstart yet: the consumer API is not published.

What you can do today is build the project and run its tests, which exercise the scenario runner against the real kfake sidecar with an unmodified Kafka client.

Requires a JDK (the build uses a Java 17 toolchain) and **Go 1.26 or newer**, because the build generates the Go bindings of the control protocol, builds the sidecar and runs the backend contract suite against it.

```bash
./gradlew build
```

This compiles the project and runs unit tests, the backend contract suite (including tests against the real sidecar), architecture rules, `go vet` and `go test -race`.

Development conventions, other commands and module rules are in [AGENTS.md](AGENTS.md).

## Documentation

- [Architecture overview](docs/ARCHITECTURE.md)
- [ADR index](docs/adr/README.md): decisions, with decision and implementation status
- [Releasing](docs/RELEASING.md) and the [changelog](CHANGELOG.md)
- [kfake feasibility report](docs/spikes/kfake-feasibility.md)

### Building the documentation site

The Java API reference (Javadoc) and the protobuf reference are generated from source, never written by hand, and combined with the Markdown in `docs/` into one static site. Nothing generated is committed and nothing is hosted.

```bash
./gradlew docs          # builds the site into kestrel-docs/build/docs/site (open site/index.html)
./gradlew docsPreview   # serves it on http://127.0.0.1:8000
```

Needs a JDK, Go and Python 3.9 or later; MkDocs and the protobuf tools are installed under `kestrel-docs/build`, not globally. Details, checks and output layout: [kestrel-docs/README.md](kestrel-docs/README.md).

## Contributing

KESTREL is at the architecture-validation stage.

The most useful early contributions are reproducible Kafka failure cases, recovery invariants, compatibility tests, and feedback on the backend contract.

In particular, scenarios that expose differences between expected and actual client recovery behavior are valuable, whether they originate from application development, Kafka client libraries, proxies, stream processing or production incidents.

Conventions for contributors and coding agents are in [AGENTS.md](AGENTS.md).

## License

Copyright 2026 GoodLabs Studio.

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE) for the full text. Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an "AS IS" BASIS, without warranties or conditions of any kind.
