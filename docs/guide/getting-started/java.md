---
description: Run a Kafka producer resilience test in Java and JUnit using an isolated KESTREL cluster, a retriable error and protocol assertions.
---

# Quickstart: test a Kafka producer's resilience from Java and JUnit

Run an ordinary Apache Kafka producer against an isolated test cluster, inject a retriable error and verify recovery in JUnit. The examples come from KESTREL's [consumer acceptance tests](#how-these-examples-are-kept-true).

KESTREL is experimental and pre-1.0. It is **not published to Maven Central**; you obtain it as a verified pinned
distribution (see [Install KESTREL](install.md)). Match this page to the version you consume: the source tree may
be ahead of the release you pinned.

## What you will build

A test that, with a single-broker cluster and a topic `orders`:

1. injects a retriable `NOT_LEADER_OR_FOLLOWER` error on the first Produce request;
2. runs your producer, which retries as an application normally does;
3. checks the evidence recorded by the cluster (the fault was applied once, and the client sent the Produce again)
   and the application's own view (every record was acknowledged);
4. passes only if both hold.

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
`kestrel-junit5` (the JUnit adapter), `kestrel-backend-kfake` and the platform's sidecar artifact. Your system under
test is the ordinary `kafka-clients` dependency.

The complete file the acceptance project uses also sets up its isolation checks, which you do not need:

??? example "The acceptance project's complete build.gradle.kts"

    ```kotlin title="build.gradle.kts (complete file)"
    --8<-- "kestrel-consumer-acceptance/build.gradle.kts"
    ```

!!! note "One facade, and a JUnit layer over it"
    `studio.goodlabs.kafka.kestrel.api.Kestrel` is the environment you create in code (the facade). The JUnit annotation is `@KestrelTest(backend = "kfake")`: it builds one facade for each test, with that backend as its default target, and injects it (and `Scenarios`, the outcome policy over it) as test parameters. The imperative example below creates the facade itself; the scenario example after it receives it from the extension.

## 3. First, send a record to an isolated cluster

Start with an ordinary producer and an isolated cluster. Create a `Kestrel` environment, open a cluster and use its bootstrap servers. The complete file also contains a second test that injects a fault.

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

## 4. Now run a resilience scenario

Save the following as `src/test/java/example/consumer/PackagedScenarioTest.java`. It is a **complete file**: it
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

## 5. Run the scenario tests

```sh
gradle test --tests example.consumer.PackagedScenarioTest -Pkestrel.staging=build/kestrel/repo -Pkestrel.version=<version>
```

(Use `./gradlew` if your project has the wrapper.) The test report is under `build/reports/tests/test/index.html`.
A passing run ends with `BUILD SUCCESSFUL` and the four tests of the file passed.

## What a result means

Only **`Passed`** is success. The JUnit adapter maps every other outcome to a test that does not pass, and says why:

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
[`FirstClusterTest.java`](../../../kestrel-consumer-acceptance/src/test/java/example/consumer/FirstClusterTest.java),
[`PackagedScenarioTest.java`](../../../kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java)
and [`build.gradle.kts`](../../../kestrel-consumer-acceptance/build.gradle.kts), which KESTREL's CI compiles and runs
against the packaged artifacts (`./gradlew :kestrel-dist:acceptConsumer`). If the public API changes incompatibly, the
file stops compiling and CI fails; the page cannot drift from it.

## Next

* [Managed actor execution](../using/managed-actors.md): execute declared workloads with a supporting Java executor.
* [Recipes](../recipes/index.md): experiments for different kinds of failure.
* [Write and execute scenarios](../using/scenarios.md): compose your own test.
* [Core concepts](../concepts/index.md): scenarios, faults, evidence, outcomes.
* [Java consumer API reference](../../reference/java-api.md).
