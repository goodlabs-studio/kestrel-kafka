<p align="center">
  <img src="docs/assets/kestrel-logo.svg" alt="KESTREL logo" width="180" />
</p>

<p align="center">
  A project by <a href="https://www.goodlabs.studio/"><img src="docs/assets/goodlabs-logo-black.png" alt="GoodLabs Studio" height="48" align="middle" /></a>
</p>

# KESTREL

**Kafka Edge-case Simulation, Testing & Resilience Evaluation Lab**

KESTREL is a general-purpose framework and reusable scenario library for repeatable, evidence-based testing of Kafka clients, proxies and applications.

It provides programmable Kafka test environments, controlled protocol faults, workload coordination and independent verification of Kafka behavior. Developers can reuse existing behavioral experiments, compose them with application-specific checks or author their own scenarios.

Rather than relying on uncontrolled failure timing or API-level mocks, KESTREL exercises native Kafka protocol interactions and verifies their consequences using recorded protocol evidence, client observations and independent cluster-state witnesses.

KESTREL complements conventional integration, compatibility and performance testing.

> **Project status: Experimental (pre-1.0).** KESTREL is available to developers through checksummed, pinned distributions. The public Java API, JUnit 5 integration and versioned gRPC control API are available within the documented capability and lifecycle boundaries. Alpha distributions are experimental; the current source tree may contain APIs not present in a released pin. Managed actor execution and reusable native adapters are still developing, and the managed actor adapter currently executes only a limited set of operations. Match the documentation and generated bindings to the distribution you consume. See [What can I test?](docs/guide/what-can-i-test.md) for verified behavioral coverage and limitations, and the [ADR index](docs/adr/README.md) for contract and implementation status.

KESTREL controls the ordering of its own scenario operations and supported protocol faults; real Kafka clients, operating-system scheduling and network delivery are not virtualized. Explicit workload boundaries and synchronization points establish traffic boundaries, and an external harness must establish its own quiescence. See [synchronization and deterministic execution](docs/guide/concepts/synchronization.md) and the [system verification guide](docs/development/system-verification.md) for the guarantees and limits.

## Why KESTREL?

Kafka systems must tolerate failures. Proving that they recover correctly is much harder.

Consider an idempotent producer whose write succeeds but whose acknowledgment is lost. The producer must retry without duplicating the record. Reproducing this reliably requires controlling precisely where the failure occurs and establishing what actually happened on both sides of the connection.

KESTREL makes these tests easier to express, reproduce and verify:

- **Reusable behavioral experiments:** Discover, bind and run versioned catalogue scenarios instead of rebuilding standard experiments, or compose and share your own portable definitions from workloads, faults, cluster changes, witnesses and assertions.
- **Evidence-based verification:** Assert that expected protocol interactions occurred, that faults were applied where a scenario injects them, and that the required invariants held, judged from recorded evidence and independent witnesses.
- **Precise, controlled faults:** Match protocol requests and apply supported faults at defined execution phases, rather than relying on wall-clock timing.
- **Native Kafka protocol behavior:** Exercise unmodified Kafka clients and other systems over the native Kafka protocol, including their networking, retries and recovery logic.
- **Flexible API:** Choose a declarative scenario, an imperative session or a scenario with external workload and application-specific checks. Use Java/JUnit or generated gRPC bindings.
- **Explicit capabilities:** Backends and workload executors declare supported behavior. Unsupported scenarios never silently pass. Only `Passed` is success.
- **Replaceable backends:** Separate scenario semantics from backend-specific fault execution.

KESTREL operates one layer above broker simulators and fault-injection tools. Its packaged backend uses [franz-go kfake](https://github.com/twmb/franz-go/tree/master/pkg/kfake), a programmable Kafka broker simulator that avoids the need to start a full Kafka deployment for each test. A second backend runs real Apache Kafka behind a protocol-aware interposer (see [Backends and real-Kafka fidelity](#backends-and-real-kafka-fidelity)).

## What can I test?

KESTREL is intended for developers of Kafka clients, proxies, producer and consumer applications, and stream-processing integrations. The catalogue and the documented execution facilities cover normal behavior as well as failures:

| Area | Examples |
| --- | --- |
| Producer behavior, idempotence and recovery | Return a retriable Produce error and verify that the producer retries; lose an applied Produce acknowledgment and verify recovery without duplicate records. |
| Consumer behavior, offsets and group coordination | Inject an OffsetCommit error or an after-apply timeout and inspect committed offsets; observe group membership and rebalance behavior. |
| Transactions, recovery and visibility | Verify committed and aborted record visibility to a `read_committed` consumer; lose the response to an applied EndTxn and exercise recovery. |
| Metadata and coordinator discovery | Verify produce and fetch round trips over metadata, and the discovery of a group coordinator. |
| Fetch behavior and continuity | Verify that records are fetched in order and without gaps across a disruption. |
| Broker availability and topology changes | Change partition leadership, move a coordinator or change broker availability, then verify subsequent traffic. |
| Topic lifecycle and administration | Exercise topic creation and deletion and the metadata a client sees for a late-created topic. |
| Protocol errors and identity | Return supported protocol errors and verify producer identity and request evidence. |
| Connection and request control | Refuse, reset or stall a connection, or hold a request or response until a release condition is met. |
| Normal behavioral baselines | Verify fault-free behavior, such as acknowledged durability, as the reference for the failure scenarios. |

These are areas **represented by the scenario catalogue or supported by the documented execution facilities**. They are not a claim that every Kafka API, client or failure mode is supported, or that every catalogue definition in an area has completed behavioral qualification. A catalogue listing establishes availability only: backend eligibility, workload executor support, behavioral qualification and real-Kafka conformance are separate properties.

- [What can I test?](docs/guide/what-can-i-test.md) states the verified behavior, the runnable examples and the limitations.
- The generated scenario catalogue lists every available definition with its parameters and requirements. Build it with `./gradlew docs` (see [Documentation and development](#documentation-and-development)); in the built site it is `generated/inventory/catalogue.html`.

## Getting started

Consumers obtain a **versioned, pinned distribution** from the project's [GitHub Releases](https://github.com/goodlabs-studio/kestrel-kafka/releases), record its version and SHA-256 (each release provides `SHA256SUMS`) and let the pin script verify the archive before anything is used. Building a distribution from source is a separate maintainer and development workflow; [pinned consumption](docs/development/pinned-consumption.md) describes both. Choose how your test harness controls KESTREL:

| Interface | Description |
| --- | --- |
| [Java and JUnit 5](docs/guide/getting-started/java.md) | Run scenarios or control a test cluster directly from a JVM test harness. |
| [Remote control](docs/guide/getting-started/remote.md) | Launch a KESTREL host and control it through the versioned `kestrel.remote.v1` gRPC API. The worked example uses Go and franz-go. |

Both interfaces use the same Java-owned execution semantics. The system under test communicates with the Kafka backend directly using Kafka, not gRPC.

- The quickstarts use the packaged kfake backend. They need neither Docker nor a separate Kafka deployment.
- The optional managed real-Kafka provisioner requires Docker; the external real-Kafka mode needs an existing cluster.
- **Match the documentation and the generated bindings to the version you consume.** The current source tree may be ahead of the release you pinned.
- A distribution packages a sidecar for several platforms. A packaged platform is not necessarily a verified platform: only `linux-amd64` is exercised by CI. See the [release process](docs/RELEASING.md).

The quickstarts and recipes contain examples extracted from tests compiled and executed by CI. Build the documentation site locally to view them in full.

## Scenario library and extension

The scenario library is a product capability in its own right, not only a set of examples. It supports five workflows:

1. **Discover and execute an existing versioned catalogue scenario.** List the revisions through Java (`kestrel.catalogue().listDescriptors()`) or gRPC and choose an exact revision.
2. **Bind scenario parameters and select an execution target.** Bind arguments by instantiation, then choose a backend that advertises the required capabilities.
3. **Execute declared workloads** through a supported managed adapter or a consumer-provided binding. The optional Kafka Java actor adapter has limited operation coverage and is a source module, not a published artifact, so not every catalogue definition is runnable through it.
4. **Compose generic Kafka experiments with application-specific interventions and assertions.** Generic Kafka correctness stays in KESTREL; application-specific verdicts stay in your harness.
5. **Author and share new portable definitions** in your own repository, without modifying or rebuilding the engine.

When a test needs custom fault timing, state inspection or product-specific orchestration, use [imperative cluster control](docs/guide/using/imperative.md) as the alternative.

| Guide | Use it to |
| --- | --- |
| [Use the scenario catalogue](docs/guide/using/catalogue.md) | Discover, bind and run versioned definitions. |
| [Execute managed Java actors](docs/guide/using/managed-actors.md) | Execute declared workloads with a supporting executor. |
| [Integrate an external harness](docs/guide/using/external-harness.md) | Supply your own workload binding and checks, from any language. |
| [Author and share a portable scenario](docs/guide/recipes/portable-scenarios.md) | Write and share a definition with no engine rebuild. |

The engine owns fault ordering, capability checks and generic verdicts. Workload reports are client claims, not independent backend state; the executor or caller must satisfy the declared action and synchronization contracts. Structural admission does not establish native execution support; only a passing engine verdict **and** successful caller obligations establish the complete test. Scenario portability depends on the execution target advertising the required capabilities; KESTREL never substitutes a weaker fault.

## Backends and real-Kafka fidelity

KESTREL separates scenario semantics from the backend that executes them, and each backend advertises and verifies only its own capabilities.

- **kfake (packaged):** a programmable Kafka protocol simulator. It shows how a client reacts to the responses a cluster could give, not whether a real broker would give them.
- **Real Apache Kafka:** a **single-broker** backend that places a protocol-aware interposer in front of a real broker, with managed (Docker) or external provisioning and a restricted capability set. Multi-broker execution through this backend is not implemented. See [Running against real Apache Kafka](docs/guide/real-kafka-backend.md).

A simulated failure does not, by itself, establish that a real broker behaves identically. Comparisons against Apache Kafka currently cover two fault-free baselines (`produce.acked-durable` and `txn.commit-abort-visibility`) and two fault comparisons:

- `produce.lost-ack-retry`, specifically the `withhold-before-send` variant, in which the interposer withholds the genuine response before it is written;
- `produce.before-apply-disconnect`.

These are verified only for Apache Kafka 3.9.0 with kafka-clients 3.9.0 and the recorded configurations. The lost-acknowledgment result does not extend to the kfake `disconnect-after-apply` variant, which is unverified against real Kafka, and other fault behavior is unverified. The [fidelity catalogue](docs/conformance/fidelity-catalogue.tsv) is the authoritative record.

## Architecture

```mermaid
flowchart LR
    Harness["Test harness"] -->|"Java API or gRPC"| Kestrel["KESTREL"]
    Harness -->|"Runs and exercises"| SUT["System under test"]
    Kestrel -->|"Controls"| Env["Kafka test environment"]
    SUT <-->|"Native Kafka protocol"| Env
    Kestrel -->|"Generic Kafka verdicts"| Harness
```

The test harness controls KESTREL and exercises the system under test. KESTREL controls the Kafka test environment, records evidence and produces generic Kafka verdicts; application-specific assertions remain the harness's responsibility. The system under test talks to the environment through native Kafka only: Kafka traffic never passes through the Java or gRPC consumer API.

The detailed component structure, ownership and dependency rules are in the [architecture overview](docs/ARCHITECTURE.md). Contracts are recorded in the [architecture decision records](docs/adr/README.md), including [ADR-0022](docs/adr/0022-consumer-api-authoring.md) for the canonical definition, execution and evidence contracts.

## Documentation and development

- [Developer guide](docs/index.md)
- [What can I test?](docs/guide/what-can-i-test.md)
- [Use the scenario catalogue](docs/guide/using/catalogue.md)
- [Core concepts](docs/guide/concepts/index.md)
- [Testing recipes](docs/guide/recipes/index.md)
- [API reference](docs/reference/index.md)
- [Architecture decisions](docs/adr/README.md)

The documentation site includes Java and protobuf references generated from source, and the scenario catalogue inventory generated from the runtime catalogue, alongside the guides and executable examples.

```bash
./gradlew docs          # Build the site into kestrel-docs/build/docs/site
./gradlew docsPreview   # Preview at http://127.0.0.1:8000
```

Building the documentation requires a JDK, Go and Python 3.9 or later. See [documentation build instructions](kestrel-docs/README.md).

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
