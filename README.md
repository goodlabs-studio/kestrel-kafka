<p align="center">
  <img src="docs/assets/kestrel-logo.svg" alt="KESTREL logo" width="180" />
</p>

# KESTREL

**Kafka Edge-case Simulation, Testing & Resilience Evaluation Lab**

KESTREL is a framework for repeatable, evidence-based Kafka protocol and resilience testing.

It provides a controllable Kafka test environment and a scenario engine for orchestrating failures, collecting evidence and verifying recovery. Rather than relying on uncontrolled failure timing or API-level mocks, KESTREL lets tests target specific Kafka protocol interactions and verify their consequences.

The system under test runs unmodified against Kafka-compatible endpoints. Your test harness retains control of its lifecycle, workloads and application-specific assertions, while KESTREL manages the test cluster, faults and protocol-level evidence.

> **Project status: Experimental (pre-1.0).** KESTREL is available to developers through checksummed, pinned distributions. The public Java API, JUnit 5 integration and versioned gRPC control API are available within the documented capability and lifecycle boundaries. Published alpha distributions are experimental; this development branch may contain APIs not present in a released pin. Match the documentation and generated bindings to the distribution you consume. See [What can I test?](docs/guide/what-can-i-test.md) for supported behavior and limitations, and the [ADR index](docs/adr/README.md) for contract and implementation status.

KESTREL controls the ordering of its own scenario operations and supported protocol faults; real Kafka clients, operating-system scheduling and network delivery are not virtualized. The [system verification guide](docs/development/system-verification.md) describes the guarantees, limits and verification procedures. An explicit workload start, completion and cooperative checkpoints establish traffic boundaries; an external harness must establish its own quiescence.

## Why KESTREL?

Kafka systems must tolerate failures. Proving that they recover correctly is much harder.

Consider an idempotent producer whose write succeeds but whose acknowledgment is lost. The producer must retry without duplicating the record. Reproducing this reliably requires controlling precisely where the failure occurs and establishing what actually happened on both sides of the connection.

KESTREL makes these tests easier to express, reproduce and verify:

- **Precise fault injection:** Match protocol requests and apply supported faults at defined execution phases, rather than relying on wall-clock timing.
- **Native Kafka protocol behavior:** Exercise unmodified Kafka clients and other systems over the native Kafka protocol, including their networking, retries and recovery logic.
- **Evidence-based verification:** Assert that faults were applied, that expected protocol interactions occurred and that recovery preserved the required invariants.
- **Extensible scenario library:** Discover and configure built-in scenarios, or compose and share your own portable definitions from workloads, faults, cluster changes, witnesses and assertions.
- **Flexible API:** Choose a declarative scenario, an imperative session or a scenario with external workload and application-specific checks. Use Java/JUnit or generated gRPC bindings.
- **Explicit capabilities:** Backends declare supported behavior. Unsupported scenarios never silently pass. Only `Passed` is success.
- **Replaceable backends:** Separate scenario semantics from backend-specific fault execution.

KESTREL operates one layer above broker simulators and fault-injection tools. Its first backend uses [franz-go kfake](https://github.com/twmb/franz-go/tree/master/pkg/kfake), a programmable Kafka broker simulator that avoids the need to start a full Kafka deployment for each test. A second backend runs real Apache Kafka behind a protocol-aware interposer (see [Running against real Apache Kafka](docs/guide/real-kafka-backend.md)).

## What can I test?

KESTREL is intended for developers of Kafka clients, proxies, producer and consumer applications, and stream-processing integrations.

Examples of supported behaviors with the kfake backend include:

| Area | Example test |
| --- | --- |
| Producer recovery | Return a retriable Produce error and verify that the producer retries successfully. |
| Idempotence | Lose a Produce acknowledgment after the write is applied and verify recovery without duplicate records. |
| Connection failures | Refuse, reset or stall a connection under controlled conditions. |
| Request and response control | Hold a supported request or response until a release condition is met. |
| Cluster changes | Change partition leadership, move a coordinator or change broker availability. |
| Consumer offsets | Inject an OffsetCommit error and inspect committed offsets. |
| Transactions | Lose the response to an applied EndTxn and exercise recovery from an ambiguous outcome. |
| Recovery evidence | Verify fault application, subsequent requests and observed cluster state. |

These are representative examples, not a claim that every Kafka API, client or failure mode is supported. Consult [What can I test?](docs/guide/what-can-i-test.md) for the verified coverage, runnable examples and capability limitations.

### Relationship to real Kafka

KESTREL complements real-Kafka integration, compatibility and performance testing; it does not replace them. A simulated failure does not, by itself, establish that a real broker behaves identically.

KESTREL has a real-Kafka backend: a Java interposer in front of a real broker, with a managed (Docker) or external cluster. Each backend must advertise and verify its own capabilities, and the real-Kafka backend advertises only what its contracts verify. Comparisons against Apache Kafka cover selected fault-free baselines and two fault scenarios, `produce.lost-ack-retry` and `produce.before-apply-disconnect`, verified only for Apache Kafka 3.9.0 with kafka-clients 3.9.0 and the recorded configuration; other fault behaviour is unverified and no other release is claimed. See the [conformance catalogue](docs/conformance/fidelity-catalogue.tsv).

## Getting started

Choose how your test harness controls KESTREL:

| Interface | Description |
| --- | --- |
| [Java and JUnit 5](docs/guide/getting-started/java.md) | Run scenarios or control a test cluster directly from a JVM test harness. |
| [Remote control](docs/guide/getting-started/remote.md) | Launch a KESTREL host and control it through the versioned `kestrel.remote.v1` gRPC API. The worked example uses Go and franz-go. |

Both interfaces use the same Java-owned execution semantics. The system under test communicates with the backend directly using Kafka, not gRPC.

Until KESTREL is published, developers obtain its artifacts through a [pinned distribution](docs/development/pinned-consumption.md). A packaged kfake executable is included, so a separate Kafka installation or Docker is not required for these quickstarts. The real-Kafka backend needs an existing Kafka cluster, or Docker for its optional managed provisioner. See the quickstarts for platform and runtime requirements.

The quickstarts and recipes contain examples extracted from tests compiled and executed by CI. Build the documentation site locally to view them in full.

### Scenario library and extension

Choose the level of control your test needs:

- **Use the catalogue:** discover and instantiate versioned built-in definitions through Java or gRPC. The library includes producer response loss, final transaction visibility, ambiguous OffsetCommit recovery and quiescent leader/coordinator movement. Each recipe declares its required workload operations and exact readback expectations where applicable.
- **Compose your own scenario:** build a definition through the Java API or author a portable protobuf definition in your own repository. Typed parameters and reusable step fragments are expanded and validated before execution. No engine rebuild or catalogue registration is required. See [authoring portable scenarios](docs/guide/recipes/portable-scenarios.md).
- **Control a session:** use the imperative APIs when you need custom fault timing, state inspection or product-specific orchestration. Keep application-specific assertions in your test harness.

The engine owns fault ordering, capability checks and generic verdicts. A completed run can retain bounded, typed evidence for inspection over gRPC. The caller owns its workload and must meet its declared synchronization contract; only a passing engine verdict **and** successful caller obligations establish the complete test. Scenario portability is conditional on the execution target advertising the required capabilities, not automatic substitution of a weaker fault. See [remote catalogue](docs/design/remote-catalogue.md).

## Architecture

```mermaid
flowchart TD
    Harness["Test harness"] -->|Java API or gRPC| Core["KESTREL Java scenario engine"]
    Harness -->|Lifecycle and workload| SUT["System under test"]
    Core -->|Backend SPI| Adapter["Backend adapter"]
    Adapter -->|Internal backend control| Backend["Kafka backend: kfake or real Apache Kafka"]
    SUT -->|Native Kafka protocol| Backend
```

The Java core owns scenario execution, capability negotiation, semantic contracts, evidence and outcomes. Backend adapters implement the requested behavior within their advertised capabilities. Fault execution stays local to the backend where required for atomicity; the Java engine is not in the Kafka request path.

The public Java API and the remote control API are distinct from the internal backend control protocol. See the [architecture overview](docs/ARCHITECTURE.md) and [architecture decision records](docs/adr/README.md).

## Documentation

- [Developer guide](docs/index.md)
- [What can I test?](docs/guide/what-can-i-test.md)
- [Core concepts](docs/guide/concepts/index.md)
- [Testing recipes](docs/guide/recipes/index.md)
- [API reference](docs/reference/index.md)
- [Architecture decisions](docs/adr/README.md)

The documentation site includes Java and protobuf references generated from source, alongside the guides and executable examples.

```bash
./gradlew docs          # Build the site into kestrel-docs/build/docs/site
./gradlew docsPreview   # Preview at http://127.0.0.1:8000
```

Building the documentation requires a JDK, Go and Python 3.9 or later. See [documentation build instructions](kestrel-docs/README.md).

## Development and contributing

KESTREL uses Java 17, the Gradle wrapper and Go (see the version in [go.mod](kestrel-backends/kfake/go.mod)).

```bash
./gradlew build
./gradlew :kestrel-dist:verifyDistribution
```

Contributions of reproducible Kafka failure cases, recovery invariants, client compatibility tests and backend conformance tests are especially valuable. KESTREL follows behavior-driven development: define observable behavior and acceptance criteria before implementation.

See the [system verification procedure](docs/development/system-verification.md) for the consolidated verification campaign. See [AGENTS.md](AGENTS.md) for development conventions and architectural constraints, the [release process](docs/RELEASING.md) for distribution and publishing, and the [changelog](CHANGELOG.md) for release history.

## License

Copyright 2026 GoodLabs Studio.

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE).
