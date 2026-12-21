<p align="center">
  <img src="docs/assets/kestrel-logo.svg" alt="KESTREL logo" width="180" />
</p>

<p align="center">
  A project by <a href="https://www.goodlabs.studio/"><img src="docs/assets/goodlabs-logo-black.png" alt="GoodLabs Studio" height="48" align="middle" /></a>
</p>

# KESTREL

**Kafka Edge-case Simulation, Testing & Resilience Evaluation Lab**

KESTREL runs repeatable Kafka failure-and-recovery experiments against your own Kafka client, proxy or application, and judges the result from recorded evidence rather than from what the client says about itself. Its goal is to make extensive Kafka behavioral testing practical in routine CI, rather than forcing teams to select a handful of scenarios because real-cluster integration tests take too long.

Mocks replace the Kafka protocol, while conventional integration tests against a real cluster rarely provide deterministic control over the exact protocol phase of a failure. KESTREL sits between them: your unmodified client talks native Kafka to a programmable test cluster, KESTREL injects a precise protocol fault at a defined phase, and independent witnesses establish what actually happened.

KESTREL owns simulator conformance against real Kafka; you own your system under test and its product-specific assertions. Fidelity is qualified for specific configurations, not implied by simulation support. The lightweight backend avoids a full broker deployment; [run many scenarios efficiently](docs/guide/using/efficient-hosts.md) describes measured costs, current limits and guidance. Further timing acceleration, including virtual time, is a [product objective](docs/policy/PROJECT_VISION.md), not an available virtual-time consumer API.

> **Experimental (pre-1.0).** This README describes the source revision. Obtain a checksummed released distribution or a development pin, and match the documentation to that exact version. A development pin is not a release. The [documentation](https://goodlabs-studio.github.io/kestrel-kafka/) states what each guide verifies and where the limits are.

## An experiment

Suppose your application publishes orders to Kafka using an idempotent producer. A write is applied, but its response is lost. Can the application still report success without publishing the order twice? KESTREL lets you exercise the application’s normal `publish` method against a controlled cluster and verify what actually happened.

<p align="center">
  <img src="docs/assets/lost-acknowledgement-experiment.svg" alt="An order-publishing application sends a record, KESTREL injects a lost Produce response, the producer retries, and KESTREL judges recovery from recorded events and an independent read of the log." width="900" />
</p>

```java
var entry = kestrel.catalogue().instantiate(LOST_ACKNOWLEDGEMENT, Arguments.of("topic", "orders", "prefix", "example-"));
var result = kestrel.scenarios().run(ExecutionRequest.of(entry).on(target(cache)).operations(new OrderPublisherBinding(true)), BOUND);
Kestrel.assertPassed(result.scenario());
```

This is the executable consumer-bound workflow in [`BindOwnImplementationWorkflowTest.java`](kestrel-consumer-acceptance/src/test/java/example/consumer/workflows/BindOwnImplementationWorkflowTest.java) (the test defines `LOST_ACKNOWLEDGEMENT` as catalogue revision `produce.after-apply-response-loss-retry@11`, supplies the kfake target, and owns the `Kestrel` environment). The [`OrderPublisher`](kestrel-consumer-acceptance/src/test/java/example/consumer/workflows/OrderPublisher.java) is ordinary application code; [`OrderPublisherBinding`](kestrel-consumer-acceptance/src/test/java/example/consumer/workflows/OrderPublisherBinding.java) implements the operations KESTREL asks it to perform and reports actual observations. It holds no recipe-specific sequence or expectations.

KESTREL coordinates the workload and fault, judges retry identity, checks required client readback and independent cluster state, and returns the canonical verdict. Only `Passed` establishes the generic Kafka obligations. The same test exercises a defective publisher that does not retry and verifies that KESTREL reports `Failed`. See [bind your own implementation](docs/guide/using/consumer-workflows.md#test-your-own-implementation) for the complete binding and setup, or the [native lost-acknowledgement recipe](docs/guide/recipes/lost-acknowledgement.md) for a Java-authored workload.

## What KESTREL gives you

- **Reusable experiments:** discover exact catalogue revisions, bind their parameters and run them with a managed executor or your own implementation, subject to preflight admission.
- **Efficient CI:** share infrastructure across independent experiments, avoid unnecessary elapsed-time waits and retain explicit causal evidence.
- **Composition and authoring:** extend experiments at declared insertion slots, derive new definitions when the execution contract changes, or author portable operations, expectations, faults and independent witnesses.
- **Evidence-based verdicts:** protocol events, typed client observations and independent cluster-state witnesses remain distinct. Required readback is judged by KESTREL; missing or inadmissible evidence cannot pass, and honest observations that contradict declared expectations fail.
- **Precise faults:** match protocol requests and act at defined phases, instead of relying on wall-clock timing.
- **Honest outcomes:** a backend or executor that cannot honour a scenario says so. Only `Passed` is success; unsupported never passes.
- **Replaceable backends:** the packaged backend is [franz-go kfake](https://github.com/twmb/franz-go/tree/master/pkg/kfake), a Kafka protocol simulator that needs no Docker or broker. A real Apache Kafka backend is available for narrower, separately recorded comparisons. KESTREL complements real-Kafka integration, compatibility and performance testing.

## Choose a workflow

| Goal | Workflow |
| --- | --- |
| Run a standard experiment without workload code | [Managed catalogue execution](docs/guide/using/managed-actors.md) with the optional `kestrel-kafka-actors` executor |
| Exercise your own client, proxy or application | [Consumer-bound execution](docs/guide/using/consumer-workflows.md#test-your-own-implementation), driven by KESTREL on Java or remotely |
| Adapt a standard experiment | [Compose or derive](docs/guide/using/consumer-workflows.md#compose-with-your-own-checks-and-change-an-experiment-deliberately) with explicit extension contracts |
| Create a reusable experiment | [Author a portable definition](docs/guide/using/consumer-workflows.md#author-a-new-experiment) |
| Own workload sequencing or the entire cluster lifecycle | Advanced [external workloads](docs/guide/using/external-harness.md), [native Java workloads](docs/guide/using/scenarios.md) and [imperative control](docs/guide/using/imperative.md) |

The Java facade and versioned remote API use the same Java-owned engine. Your application always speaks native Kafka; the control interface never carries its Kafka traffic. You retain product-specific assertions.

## Get started

Follow [installation](docs/guide/getting-started/install.md) to verify a **pinned distribution** from [GitHub Releases](https://github.com/goodlabs-studio/kestrel-kafka/releases) or a maintainer-built development pin. Use matching artifacts; features described here may not be available in older releases. Then choose how your tests control KESTREL:

| Interface | Use it to |
| --- | --- |
| [Java and JUnit 5](docs/guide/getting-started/java.md) | Run scenarios or control a cluster from a JVM test. |
| [Remote control](docs/guide/getting-started/remote.md) | Control a KESTREL host over the versioned `kestrel.remote.v1` gRPC API. The worked examples use Go and franz-go; the matching development pin includes generated Go bindings, reusable binding-session support and a runnable host archive. |

Distributions package a sidecar for several platforms; only `linux-amd64` is exercised by CI (see [installation](docs/development/pinned-consumption.md)). The system under test always talks to the cluster over native Kafka; only the test harness uses Java or gRPC. See [what you can test](docs/guide/what-can-i-test.md), the [scenario catalogue](docs/guide/using/catalogue.md), the [recipes](docs/guide/recipes/index.md) and the [architecture](docs/ARCHITECTURE.md).

## Documentation and contributing

Read the [documentation site](https://goodlabs-studio.github.io/kestrel-kafka/), or build it with `./gradlew docs` (see [documentation build instructions](kestrel-docs/README.md)). It includes Java and Protobuf references generated from source and a scenario catalogue generated from the runtime catalogue.

KESTREL uses Java 17, the Gradle wrapper and Go (version in [go.mod](kestrel-backends/kfake/go.mod)):

```bash
./gradlew build
./gradlew :kestrel-dist:verifyDistribution
```

Contributions of reproducible Kafka failure cases, recovery invariants, client compatibility tests and backend conformance tests are especially welcome. KESTREL follows behavior-driven development: define observable behavior and acceptance criteria before implementation. See [CONTRIBUTING.md](CONTRIBUTING.md) and [AGENTS.md](AGENTS.md) for conventions, the [architecture decisions](docs/adr/README.md), the [release process](docs/RELEASING.md) and the [changelog](CHANGELOG.md).

## License

Copyright 2026 GoodLabs Studio.

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE).
