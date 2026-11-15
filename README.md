# KESTREL

**Kafka Edge-case Simulation, Testing & Resilience Evaluation Lab**

KESTREL is an experimental framework for testing how Kafka clients and applications behave when the cluster does not. It aims to run **repeatable Kafka protocol and failure-recovery scenarios** against lightweight, programmable cluster backends—without starting a full Kafka deployment for every test.

> **Project status: experimental.** The core scenario orchestration, capability negotiation, observation model and the first backend (kfake) are implemented and tested. The public consumer API, a reusable scenario catalog and real-Kafka conformance testing are still in development, and nothing has been released or published. See the [ADR index](docs/adr/README.md) for what is decided and how completely it is implemented, and the GitHub issues for planned work.

## Why KESTREL?

Real Kafka clusters remain essential for integration, compatibility and performance testing. Relying on them for every resilience scenario costs startup time and resources, and makes failures depend on timing. Mocks, at the other end, do not speak the Kafka protocol, so they cannot show how an unmodified client really recovers.

KESTREL targets the space between them:

- **Deterministic fault injection:** trigger a specific failure on a particular request, rather than waiting for a wall-clock timer.
- **Real Kafka protocol:** run unmodified clients and applications against simulated broker endpoints.
- **Observable recovery:** assert progress and correctness from a trace the backend has completed, not merely that an error was injected.
- **Honest capabilities:** a backend states what it can do, and a scenario that needs more ends as `Unsupported`, never as `Passed`.
- **Replaceable backends:** scenarios do not depend on the simulator. [kfake](https://github.com/twmb/franz-go/tree/master/pkg/kfake), run as a Go sidecar, is the first backend.

## Use cases

KESTREL is aimed at Kafka client libraries, Kafka proxies, producer and consumer applications, Kafka Streams and Flink Kafka integrations. Support for each runtime and protocol feature has to be demonstrated, not assumed.

**Demonstrated today**, with an unmodified Apache Kafka client against the kfake backend:

- An error on the first Produce request, which a retrying producer recovers from.
- A Produce that is applied but whose acknowledgment is lost, which an idempotent producer retries exactly once.

**Targets:** a partition leader or group coordinator that changes mid-operation, rebalances and stale metadata, transactional errors, a slow broker, quota throttling, and several faults in a controlled order.

## Architecture

A Java core organised as ports and adapters (Clean Architecture): dependencies point inward, and simulators are replaceable adapters. The scenario engine orchestrates; each backend executes fault rules locally and atomically, so the engine is never in the request path. The system under test talks to the simulated brokers directly over the Kafka wire protocol, never through KESTREL's control plane.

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
  Backends:  in-memory stub | gRPC adapter -> Go kfake sidecar | other simulators or real Kafka (potential)

  System under test --- Kafka wire protocol (TCP) ---> simulated brokers
```

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the modules, determinism model and trade-offs, and [docs/adr/](docs/adr/README.md) for the decisions.

## Scope

**In scope:** Kafka protocol-visible state, controlled faults, scenario sequencing, event traces, capability negotiation and recovery assertions.

**Not in scope:** reimplementing Kafka's controller, storage or replication internals, modelling real CPU, network or disk contention, replacing real-broker tests, or guaranteeing deterministic thread scheduling in arbitrary client runtimes. The goal is deterministic fault and state-transition behavior, not identical execution of a distributed application on every run.

## Getting started

There is no public quickstart yet: the consumer API is not published. What you can do today is build the project and run its tests, which exercise the scenario runner against the real kfake sidecar with an unmodified Kafka client.

Requires a JDK (the build uses a Java 17 toolchain) and **Go 1.26 or newer**, because the build generates the Go bindings of the control protocol, builds the sidecar and runs the backend contract suite against it.

```text
./gradlew build    # compile, unit tests, contract suite (also against the real sidecar), architecture rules, go vet and go test -race
```

Development conventions, the other commands and the module rules are in [AGENTS.md](AGENTS.md).

## Documentation

- [Architecture overview](docs/ARCHITECTURE.md)
- [ADR index](docs/adr/README.md): decisions, with decision and implementation status
- [Releasing](docs/RELEASING.md) and the [changelog](CHANGELOG.md)
- [kfake feasibility report](docs/spikes/kfake-feasibility.md)

## Contributing

KESTREL is at the architecture-validation stage. The most useful early contributions are reproducible Kafka failure cases, recovery invariants, compatibility tests, and feedback on the backend contract. Conventions for contributors and coding agents are in [AGENTS.md](AGENTS.md).

## License

Copyright 2026 GoodLabs Studio.

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE) for the full text. Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an "AS IS" BASIS, without warranties or conditions of any kind.
