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

An idempotent producer's write is applied, but the response is lost. The producer must retry without storing the record twice. Reproducing this reliably means controlling exactly where the failure occurs and checking both sides of the connection.

<p align="center">
  <img src="docs/assets/lost-acknowledgement-experiment.svg" alt="An idempotent producer sends a record, KESTREL applies the Produce and loses the response, the producer retries, and KESTREL judges recovery from recorded events and an independent read of the log." width="900" />
</p>

```java
@Test
void anIdempotentProducerRecoversFromALostAcknowledgementWithoutDuplicatingTheRecord(Scenarios scenarios) {
    ScenarioResult result = scenarios.run(lostAcknowledgement(), idempotentProducer());

    assertThat(result.outcome()).isInstanceOfSatisfying(ScenarioOutcome.Passed.class, passed ->
            assertThat(passed.assertions()).hasSize(5).allMatch(AssertionResult::passed));
}
```

`idempotentProducer()` is an ordinary `KafkaProducer`. `lostAcknowledgement()` is the fault and the evidence to require: that the fault was applied, that the producer retried the same batch identity, and that the partition log holds the record exactly once. The same test file also runs a defective application that resends from a new producer, and shows KESTREL failing it. The complete source, which consumes only published artifacts, is [`PackagedLostAcknowledgementTest.java`](kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedLostAcknowledgementTest.java); the [recipe](docs/guide/recipes/lost-acknowledgement.md) explains it.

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
