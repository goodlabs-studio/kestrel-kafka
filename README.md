<p align="center">
  <img src="docs/assets/kestrel-logo.svg" alt="KESTREL logo" width="180" />
</p>

<p align="center">
  A project by <a href="https://www.goodlabs.studio/"><img src="docs/assets/goodlabs-logo-black.png" alt="GoodLabs Studio" height="48" align="middle" /></a>
</p>

# KESTREL

**Kafka Edge-case Simulation, Testing & Resilience Evaluation Lab**

KESTREL runs repeatable Kafka failure-and-recovery experiments against your own Kafka client, proxy or application, and judges the result from recorded evidence rather than from what the client says about itself.

Mocks replace the Kafka protocol, and integration tests against a real cluster cannot choose *when* a failure happens. KESTREL sits between them: your unmodified client talks native Kafka to a programmable test cluster, KESTREL injects a precise protocol fault at a defined phase, and independent witnesses establish what actually happened.

> **Experimental (pre-1.0).** KESTREL is distributed as checksummed, pinned releases; match the documentation to the version you pin. The [documentation](https://goodlabs-studio.github.io/kestrel-kafka/) states what each guide verifies and where the limits are.

## An experiment

Suppose your application publishes orders to Kafka using an idempotent producer. A write is applied, but its response is lost. Can the application still report success without publishing the order twice? KESTREL lets you exercise the application’s normal `publish` method against a controlled cluster and verify what actually happened.

<p align="center">
  <img src="docs/assets/lost-acknowledgement-experiment.svg" alt="An order-publishing application sends a record, KESTREL injects a lost Produce response, the producer retries, and KESTREL judges recovery from recorded events and an independent read of the log." width="900" />
</p>

```java
@Test
void orderPublisherRecoversFromALostAcknowledgementWithoutDuplicatingTheOrder(Scenarios scenarios) {
    Workload<Outcome> theOrderPublisher = context -> {
        try (var publisher = new OrderPublisher(context.endpoints().asBootstrapServers(), TOPIC)) {
            return new Outcome(Optional.of(publisher.publish(VALUE)), Optional.empty());
        } catch (ExecutionException e) {
            return new Outcome(Optional.empty(), Optional.of(e.getCause().getClass().getSimpleName()));
        } catch (TimeoutException e) {
            return new Outcome(Optional.empty(), Optional.of(e.getClass().getSimpleName()));
        }
    };

    scenarios.run(ExecutionRequest.of(lostAcknowledgement()).on(scenarios.target()).workload(theOrderPublisher));
}
```

[`OrderPublisher`](kestrel-consumer-acceptance/src/main/java/example/consumer/OrderPublisher.java) is the example system under test: ordinary application code that accepts Kafka bootstrap servers and exposes a `publish` method. It has no KESTREL dependency. The test supplies the cluster address and reports the application's actual outcome; `lostAcknowledgement()` defines the behavioral contract: the fault must occur, the producer must retry the original batch successfully, the log must contain exactly the expected order at offset zero, and the application must report success with that offset. `Scenarios.run(request)` enforces these obligations automatically (only a run that `Passed` returns); the test does not need to inspect or count assertion results.

The [complete executable test](kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedLostAcknowledgementTest.java) consumes only published KESTREL artifacts. It also shows a defective application that resends from a new producer and reports success despite storing the order twice; KESTREL fails it. See the [recipe](docs/guide/recipes/lost-acknowledgement.md) for the scenario and its evidence, or the [catalogue guide](docs/guide/using/catalogue.md) to reuse predefined experiments with your own workload.

## What KESTREL gives you

- **Reusable experiments:** discover versioned catalogue scenarios and run them (with the published artifacts, through a workload you drive), or write and share your own from workloads, faults, cluster changes, witnesses and assertions.
- **Evidence-based verdicts:** protocol events, workload reports and independent cluster-state witnesses are kept apart, so a client cannot vouch for itself. The lost-acknowledgement experiment above demonstrates this. It is not yet enforced for every catalogue definition: a definition's required record readback is currently the harness's duty ([#455](https://github.com/goodlabs-studio/kestrel-kafka/issues/455)).
- **Precise faults:** match protocol requests and act at defined phases, instead of relying on wall-clock timing.
- **Honest outcomes:** a backend or executor that cannot honour a scenario says so. Only `Passed` is success; unsupported never passes.
- **Replaceable backends:** the packaged backend is [franz-go kfake](https://github.com/twmb/franz-go/tree/master/pkg/kfake), a Kafka protocol simulator that needs no Docker or broker. A real Apache Kafka backend is available for narrower, separately recorded comparisons. A simulator shows how a client reacts to responses a cluster could give, not that a real broker would give them, and KESTREL does not replace real-Kafka integration, compatibility or performance testing.

## Get started

Obtain a **pinned distribution** from [GitHub Releases](https://github.com/goodlabs-studio/kestrel-kafka/releases), verify its checksum, then choose how your tests control KESTREL:

| Interface | Use it to |
| --- | --- |
| [Java and JUnit 5](docs/guide/getting-started/java.md) | Run scenarios or control a cluster from a JVM test. |
| [Remote control](docs/guide/getting-started/remote.md) | Control a KESTREL host over the versioned `kestrel.remote.v1` gRPC API. The worked example uses Go and franz-go. |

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
