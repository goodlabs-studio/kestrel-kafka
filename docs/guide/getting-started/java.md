---
description: Run a catalogue resilience scenario from Java, then bind your own Kafka client to it, using an isolated KESTREL cluster and judged evidence.
---

# Quickstart: test Kafka resilience from Java and JUnit

Run a reusable resilience scenario against an isolated test cluster, then run the same scenario against your own Kafka client. The examples come from KESTREL's [consumer acceptance tests](#how-these-examples-are-kept-true).

## Which path?

Take them in this order. Each later path asks you to write more.

| You want to... | Use | Section |
|---|---|---|
| Run a standard experiment and read its verdict, writing no client code | **Managed catalogue execution**: KESTREL's optional Kafka client adapter performs the experiment's operations | [3](#3-run-a-catalogue-scenario) |
| Test **your own** client or application against that experiment | **Bind your implementation**: you declare the operations your code performs; KESTREL sequences the experiment, injects the fault and judges | [4](#4-test-your-own-client) |
| Define a new experiment no catalogue revision states | **Author operations**: `PlanBuilder.operation(...).expecting(...)`, run with the managed executor or your binding | [5](#5-author-your-own-experiment) |
| Open an isolated cluster and drive it from your test | **Imperative control** | [6](#6-open-a-cluster-yourself-imperative-control) |
| Define an experiment whose workload is Java code you write (advanced) | A **native scenario** with a `Workload` | [7](#7-advanced-a-native-scenario-with-a-java-workload) |
| Own the sequence yourself, step by step (advanced) | **External control**, see [external integration](../using/external-harness.md) | |

[Consumer workflows](../using/consumer-workflows.md) covers these and the rest (product interventions, composing and deriving experiments).

KESTREL is experimental and pre-1.0. It is **not published to Maven Central**; you obtain it as a verified pinned
distribution (see [Install KESTREL](install.md)). Match this page to the version you consume: the source tree may
be ahead of the release you pinned.

## What you will build

With a single-broker cluster and a topic `orders`:

1. a catalogue scenario (a lost Produce response, retried) run with the managed executor, with no workload code of yours;
2. the same scenario run against your own producer, bound as an `OperationBinding`, and judged on the evidence KESTREL
   records from the cluster as well as on what your code reports;
3. an experiment of your own, authored as operations with `expecting` statements, which injects a retriable
   `NOT_LEADER_OR_FOLLOWER` error and passes only if the send was acknowledged and the recorded evidence agrees;
4. optionally, the imperative first test (open an isolated cluster and send a record) and, as the advanced alternative, a
   scenario with a native `Workload`.

## Prerequisites

| Need | Why |
|---|---|
| Java 17 or later (`JAVA_HOME` set) | the KESTREL artifacts target Java 17 |
| Gradle 8.x (or the Gradle wrapper of your project) | the build below is a Gradle build |
| `bash`, `tar` and `sha256sum` or `shasum` | the pin script uses them (on Windows, Git Bash) |
| A KESTREL archive, its version and its SHA-256 | obtain the release asset or a development pin |

You do **not** need Go, Docker or a Kafka installation: the test backend (a Kafka protocol simulator, `kfake`) ships
inside the pin as a per-platform executable that KESTREL extracts, verifies and starts for you, and stops when the
test run ends.

The quickstart uses the packaged kfake backend. Packaged platforms are not necessarily verified platforms: only
`linux-amd64` is exercised by KESTREL's CI.

## Obtain and verify KESTREL

Follow [Install KESTREL](install.md): pin a release, verify the archive with the pin script, and keep the docs and artifacts on one version. The rest of this page assumes the verified repository is in `build/kestrel/repo`.

## 2. The build

A consumer project is an ordinary Gradle project. This is the one KESTREL's packaged-consumer acceptance test uses.

```kotlin title="settings.gradle.kts (complete file)"
--8<-- "kestrel-consumer-acceptance/settings.gradle.kts"
```

```kotlin title="build.gradle.kts (excerpt of the acceptance project's build)"
--8<-- "kestrel-consumer-acceptance/build.gradle.kts:consumer-build"
```

```kotlin title="build.gradle.kts (excerpt: compiler and test task settings)"
--8<-- "kestrel-consumer-acceptance/build.gradle.kts:consumer-tasks"
```

The two excerpts belong in the same `build.gradle.kts`, in this order. The KESTREL dependencies are `kestrel-core`,
`kestrel-junit5` (the JUnit adapter), `kestrel-backend-kfake`, the platform's sidecar artifact and, for the managed
catalogue execution of section 3, the optional `kestrel-kafka-actors` executor (it declares the Kafka client and does not
bundle it). Your system under test is the ordinary `kafka-clients` dependency.

The complete file the acceptance project uses also sets up its isolation checks, which you do not need:

??? example "The acceptance project's complete build.gradle.kts"

    ```kotlin title="build.gradle.kts (complete file)"
    --8<-- "kestrel-consumer-acceptance/build.gradle.kts"
    ```

!!! note "One facade, and a JUnit layer over it"
    `studio.goodlabs.kafka.kestrel.api.Kestrel` is the environment you create in code (the facade). The JUnit annotation is `@KestrelTest(backend = "kfake")`: it builds one facade for each test, with that backend as its default target, and injects it (and `Scenarios`, the outcome policy over it) as test parameters. The imperative example of section 6 creates the facade itself; the native scenario example of section 7 receives it from the extension.

## 3. Run a catalogue scenario

The catalogue holds reusable, versioned experiments. You select an exact revision, bind its parameters, name the target and the
executor, preflight the complete plan and run it. The provider of the managed executor is registered explicitly with
`Kestrel.builder().actorExecutor(...)`; nothing is discovered. You write no workload, no checkpoint protocol and no assertion:
KESTREL injects the fault, witnesses the evidence itself and judges it.

```java title="PackagedManagedCatalogueTest.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedManagedCatalogueTest.java:managed-catalogue-run"
```

```sh
gradle test --tests example.consumer.PackagedManagedCatalogueTest -Pkestrel.staging=build/kestrel/repo -Pkestrel.version=<version>
```

Preflight refuses, before anything is provisioned, a plan the executor cannot perform; that is `Unsupported`, never a pass. The
executor supports a subset of native producer and direct-consumer operations: see [managed actors](../using/managed-actors.md).
To choose a revision, see [the catalogue](../using/catalogue.md).

## 4. Test your own client

The experiment is the same; the operations are now performed by **your** code. You write one thing, an `OperationBinding`, which
declares the operations (and any product interventions) your implementation performs, performs each one when KESTREL invokes it and
reports what it actually observed. It is the contract the managed executor implements; the only difference is who wrote it.
KESTREL decides the order, the pauses and the fault, takes its own witnesses and judges the Kafka obligations, so your binding holds
no catalogue identity, pause name, record value or readback position. The publisher under test and its binding are described in
[consumer workflows](../using/consumer-workflows.md#test-your-own-implementation); the binding is:

```java title="OrderPublisherBinding.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/workflows/OrderPublisherBinding.java:product-binding"
```

Running an experiment with it is one request. The same binding runs every experiment whose operations it declares:

```java title="BindOwnImplementationWorkflowTest.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/workflows/BindOwnImplementationWorkflowTest.java:bind-implementation"
```

```sh
gradle test --tests example.consumer.workflows.BindOwnImplementationWorkflowTest -Pkestrel.staging=build/kestrel/repo -Pkestrel.version=<version>
```

What your binding reports is a claim: it is admitted against the plan and never replaces the evidence KESTREL records from the
cluster, so a defective publisher is judged `Failed` even if the binding reports everything it did. An operation the binding does
not declare is `Unsupported` at preflight. [Consumer workflows](../using/consumer-workflows.md#test-your-own-implementation) lists what each
failure of a binding becomes. A client that cannot be driven operation by operation owns the control lane instead, which is the
advanced mode: [external integration](../using/external-harness.md).

## 5. Author your own experiment

When no catalogue revision states what you want to check, write a new experiment. You still write no workload code: you author a typed plan
of **operations** with `PlanBuilder.operation(...)`, state what each must show beside it with `Operation.expecting(...)`, arm the fault, and
run the definition with the managed executor (or [bind your implementation](#4-test-your-own-client) to it). An operation is a request;
what it did is a receipt the engine judges against the statement you wrote beside it, together with the evidence KESTREL witnesses on the
cluster. `plan.assertions(...)` compiles the statements into the definition's assertions, and an operation that must be judged but states nothing is
refused when you ask for them (say `observedOnly()` to observe without judging).

```java title="AuthoredExperimentWorkflowTest.java (excerpt)"
--8<-- "kestrel-tests/kfake-backend/src/test/java/studio/goodlabs/kafka/kestrel/tests/kfake/AuthoredExperimentWorkflowTest.java:author-experiment"
```

The first Produce to `orders` partition 0 is answered with `NOT_LEADER_OR_FOLLOWER` before the broker applies it, so the managed producer
must retry; the experiment passes only if the send was acknowledged, the fault was applied exactly once and the record is in the log
KESTREL read back. Running it is the request of section 3 with this definition in place of a catalogue entry: `ExecutionRequest.of(definition)`, the target,
and `.managed(KafkaActorExecutorProvider.REFERENCE)` (or your binding). The test file preflights it and requires `Passed`.

For actions that must keep their identity when the plan is edited, and for reusable plans with parameters, see
[authoring with stable action ids](../using/consumer-workflows.md#author-an-experiment-with-stable-action-ids).

## 6. Open a cluster yourself (imperative control)

Not every test needs an experiment. To start from an ordinary producer and an isolated cluster (and as a smoke test of your setup), create a `Kestrel` environment, open a cluster and use its bootstrap servers. The complete file also contains a second test that injects a fault.

```java title="Open a cluster and send a record"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/FirstClusterTest.java:first-cluster"
```

??? example "Complete FirstClusterTest.java (save to src/test/java/example/consumer/)"

    ```java title="FirstClusterTest.java"
    --8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/FirstClusterTest.java"
    ```

```sh
gradle test --tests example.consumer.FirstClusterTest.sendsToAnIsolatedCluster -Pkestrel.staging=build/kestrel/repo -Pkestrel.version=<version>
```

You have now used KESTREL's imperative model: `Kestrel` owns the environment, `clusters().open(...)` gives you a handle, and your test connects and judges the result. No fault or scenario has run. See [imperative control](../using/imperative.md) for the next steps in this mode.

## 7. Advanced: a native scenario with a Java workload

This path supplies the workload of a new experiment as a Java `Workload` and builds the scenario by hand (steps, assertions and the
observations of your own client), rather than authoring operations as in [section 5](#5-author-your-own-experiment). It is the longest path
and the one that needs the most code from you; reach for it only when the client under test cannot be expressed as operations and cannot
be bound to one. Save the following as `src/test/java/example/consumer/PackagedScenarioTest.java`. It is a **complete file**: it
compiles against the dependencies above with no other class.

??? example "Complete test file (about 270 lines): the four tests and their helpers"

    ```java title="PackagedScenarioTest.java (complete file)"
    --8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java"
    ```

The rest of this page walks through its parts as excerpts. They are lines of that file, not separate code.

### The application under test

An ordinary Kafka producer that retries, wrapped as a *workload* that records how each record ended:

```java title="PackagedScenarioTest.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:workload"
```

The `Workload` receives a context whose `endpoints()` are the bootstrap servers of the KESTREL cluster. Point your own client at
them the way you would at any Kafka cluster.

### The fault and the scenario

```java title="PackagedScenarioTest.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:scenario-recovers"
```

`ScenarioBuilder` combines the cluster, steps, assertions and deadline. The rule matches the **first** Produce request for `orders` partition 0 and answers it with
`NOT_LEADER_OR_FOLLOWER` *before the broker applies it*, so no record is written by that attempt. A separate observation is prepared before workload activation and awaited afterwards. The observation matches a subsequent Produce, not a proof of identical retry identity.

### What to assert

A fault alone proves nothing. Two assertions judge the run, one on the recorded protocol evidence and one on what
the application saw:

```java title="PackagedScenarioTest.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:assertion-protocol"
```

```java title="PackagedScenarioTest.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:assertion-application"
```

### The test itself

```java title="PackagedScenarioTest.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:test-passes"
```

`@KestrelTest(backend = "kfake")` on the class makes the JUnit extension own the backend registry, and `Scenarios` (and the `Kestrel`
facade, when the test declares it) is injected into the test method. `ExecutionRequest.of(definition).on(scenarios.target()).workload(client)`
names the experiment, where it runs and the client under test; `scenarios.run(request)` starts it on the facade, awaits it and returns
only if the run passed. The extension starts the sidecar the first time it is needed, closes the test's facade (which cancels a run still
going and closes every cluster still open) when the test ends, and stops the sidecar when the test run ends. You do not start or stop
anything yourself.

## 8. Run the native scenario tests

```sh
gradle test --tests example.consumer.PackagedScenarioTest -Pkestrel.staging=build/kestrel/repo -Pkestrel.version=<version>
```

(Use `./gradlew` if your project has the wrapper.) The test report is under `build/reports/tests/test/index.html`.
A passing run ends with `BUILD SUCCESSFUL` and the four tests of the file passed.

## What a result means

Only **`Passed`** is success, on every path above. The JUnit adapter maps every other outcome to a test that does not pass, and says why:

| Outcome | What the adapter does | Meaning |
|---|---|---|
| `Passed` | the test passes | the scenario ran and **every** assertion held |
| `Failed` | throws `ScenarioFailedError` | the scenario ran and an assertion did not hold |
| `Unsupported` | throws `ScenarioNotVerifiedError` | the backend cannot honour something the scenario needs; nothing was proven |
| `Inapplicable` | fails (or aborts, if you choose; failing is the default, as in every other consumer API) | the scenario does not apply to the Kafka version you target |
| `Invalid` | fails | the scenario is mis-defined; never skippable |
| infrastructure error | fails | the backend could not start (for example, no sidecar) |

The next two tests of the same file show the first two failure paths.

A producer that does **not** retry receives a failure on the first send, so the application assertion fails and the test reports the unsuccessful send. This test does not independently inspect the durable log:

```java title="PackagedScenarioTest.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:test-fails"
```

A scenario that needs a fault the backend does not provide is **not** a pass, and the message names what is missing:

```java title="PackagedScenarioTest.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:test-unsupported"
```

If your suite must run on backends with different capabilities, you may choose to turn an unsupported scenario into
an explicit JUnit *abort*, which is reported as skipped and is never a pass:

```java title="PackagedScenarioTest.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:test-skip"
```

## Common problems

See [Troubleshooting and reading results](../troubleshooting.md) for resolution and startup failures, unsupported scenarios and how to read a failing result.

## How these examples are kept true

The code above is not written in this page. Each block is extracted verbatim from
[`AuthoredExperimentWorkflowTest.java`](../../../kestrel-tests/kfake-backend/src/test/java/studio/goodlabs/kafka/kestrel/tests/kfake/AuthoredExperimentWorkflowTest.java),
[`FirstClusterTest.java`](../../../kestrel-consumer-acceptance/src/test/java/example/consumer/FirstClusterTest.java),
[`PackagedManagedCatalogueTest.java`](../../../kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedManagedCatalogueTest.java),
[`BindOwnImplementationWorkflowTest.java`](../../../kestrel-consumer-acceptance/src/test/java/example/consumer/workflows/BindOwnImplementationWorkflowTest.java),
[`OrderPublisherBinding.java`](../../../kestrel-consumer-acceptance/src/test/java/example/consumer/workflows/OrderPublisherBinding.java),
[`PackagedScenarioTest.java`](../../../kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java)
and [`build.gradle.kts`](../../../kestrel-consumer-acceptance/build.gradle.kts), which KESTREL's CI compiles and runs
against the packaged artifacts (`./gradlew :kestrel-dist:acceptConsumer`). If the public API changes incompatibly, the
file stops compiling and CI fails; the page cannot drift from it.

## Next

* [Consumer workflows](../using/consumer-workflows.md): bind your implementation, product interventions, compose and derive experiments.
* [Managed actor execution](../using/managed-actors.md): execute declared workloads with a supporting Java executor.
* [Recipes](../recipes/index.md): experiments for different kinds of failure.
* [Write and execute scenarios](../using/scenarios.md): compose your own test.
* [Core concepts](../concepts/index.md): scenarios, faults, evidence, outcomes.
* [Java consumer API reference](../../reference/java-api.md).
