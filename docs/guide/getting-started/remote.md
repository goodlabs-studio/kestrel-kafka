---
description: Run Kafka resilience scenarios from Go or another language using KESTREL’s versioned gRPC control API and native Kafka clients.
---

# Quickstart: remote control from any language

Run a KESTREL scenario from a test that is not written in Java. Your test talks gRPC to a KESTREL host process, uses its
own Kafka client against the cluster the host opens, and reads the outcome of the scenario from the host. The worked
example here is written in Go with [franz-go](https://github.com/twmb/franz-go); the Java quickstart is
[Quickstart: Java and JUnit](java.md).

!!! warning "Status: experimental, accepted contract"
    The remote consumer API `kestrel.remote.v1` is **Accepted as an experimental, pre-1.0 API** in
    [ADR-0017](../../adr/0017-remote-control-api.md): the contract is accepted, but the wire may still change by a
    reviewed, owner-approved change, and it is not a stable release. The **implementation is complete only for the accepted surface**: the
    [ADR index](../../adr/README.md) and ADR-0017 describe the accepted and proposed boundaries, including run expiry, shared hosting,
    host-listener TLS, durable recovery and attachments. **The host is included in the verified release archive or development pin**, see
    [pinned consumption](../../development/pinned-consumption.md) and [release distribution](../../RELEASING.md).
    It is not published separately to Maven Central.

## How the remote model works

```text
 your test (any language)                          KESTREL host (Java, child process)          kfake sidecar (Go)
 ------------------------                          ----------------------------------          ------------------
 gRPC client, generated bindings  --- loopback --> kestrel.remote.v1 services  -----------------> Kafka cluster
 your Kafka client (franz-go, ...) -------------- Kafka protocol ---------------------------------> (bootstrap servers
                                                                                                     the host reports)
```

- Your test **launches the host** as a child process and owns its lifetime.
- Your test **dials the host** with plain generated gRPC bindings for `kestrel.remote.v1`. There is no KESTREL client
  library to install in your language.
- For a scenario run (`Scenarios.CreateRun`), the host opens a Kafka cluster, applies the faults the scenario declares,
  and waits for **your own, unmodified Kafka client** to do its work against the bootstrap servers it publishes
  (an *external workload*). You tell the host when the workload is done (`SignalWorkload`).
- The host judges the scenario's assertions on what it recorded, and the run ends with an immutable outcome. **Only
  `PASSED` is a pass.**

This quickstart uses an external workload: the host orchestrates and judges; your test drives the client and reads the verdict. For reusable plans, discover exact revisions via `Catalogue.ListScenarioDescriptors`, bind with `InstantiateScenario`, and create a run. For supported host-side managed workloads, use `Scenarios.ListManagedExecutors`, `ValidateManagedRun` and `CreateManagedRun`. See [catalogue usage](../using/catalogue.md) and the [service map](../../reference/remote-api.md).

## Prerequisites

| You need | Why | Notes |
| --- | --- | --- |
| Java 17 or newer | runs the host | `KESTREL_JAVA` points at the launcher |
| A KESTREL pinned distribution | supplies the host jar, the core, the kfake backend and the packaged sidecar | a released archive or a development pin; see [Obtain KESTREL](#obtain-kestrel). Needs `bash`, `tar`, `sha256sum` or `shasum` |
| Go (the version in [`go.mod`](../../../kestrel-tests/remote-go/go.mod)) | this example's test language | only for the Go example |
| A C compiler (for example gcc) | the repository's Go suite runs `go test -race`, which needs cgo | not needed if you run your own tests without `-race` |

You do not need Docker, a real Kafka cluster, or the KESTREL source tree, if you consume a pinned distribution. The
quickstart uses the packaged kfake backend. KESTREL artifacts resolve from the extracted local Maven repository of the
pin, while third-party dependencies still resolve from their normal repositories. Packaged platforms are not
necessarily verified platforms: only `linux-amd64` is exercised by KESTREL's CI.

## Obtain KESTREL

Before running anything, decide where KESTREL comes from. These are three different situations:

| Situation | What you do |
| --- | --- |
| **A released pinned distribution** (what a consumer uses) | Download `kestrel-pinned-<version>.tar.gz` and `SHA256SUMS` from the [GitHub Releases](https://github.com/goodlabs-studio/kestrel-kafka/releases) page, record the version and the archive's SHA-256, and verify the archive with the pin script. See [obtaining a released distribution](../../development/pinned-consumption.md#obtaining-a-released-distribution). |
| **A locally produced development pin** | A maintainer builds it from a commit (see [producing a development pin](../../development/pinned-consumption.md#producing-a-development-pin)); you consume it exactly as a released archive, by its version and SHA-256. It is not a release. |
| **Running the repository's examples from a source checkout** | The `./gradlew` commands under [Run it](#run-it) build the host and the sidecar from this repository. They are not an independently runnable released-distribution example; the stranger-to-the-repository run and the `go test` run from a pin are. |

Match this page and the generated bindings to the version you consume: the source tree may be ahead of the release you
pinned. Use `<version>` below for the version you selected; do not copy a version from an example.

## Start and stop the host

The host is a child process with a small, fixed protocol. The test owns it:

1. **Start**: `java -cp <host jar and its modules> studio.goodlabs.kafka.kestrel.host.HostMain`. From a pin the classpath
   is the self-contained `kestrel-host-<v>-all.jar` plus the core, the kfake backend and the sidecar jar of your
   platform (the exact command is in [pinned consumption](../../development/pinned-consumption.md#starting-the-remote-host)).
2. **Credential**: write one line, `sha-256:<hex of sha-256 of a secret you generate>`, to the host's standard input.
   The host never sees the secret itself; you present it on each call as gRPC metadata `authorization: Bearer <secret>`.
3. **Ready**: read the host's standard output until the line
   `kestrel-host-ready address=<host:port> instance=<id> protocol=kestrel.remote.v1`. Dial that loopback address.
4. **Stop**: close the host's standard input. The host releases every cluster it still owns, closes its backend
   registry (which stops the sidecar) and **exits with status 0**. A test should require that clean exit.

A host that is killed hard cannot clean up, and a run that was in flight never becomes a pass (the conformance suite
proves this). A JVM that hangs but stays alive does not close the pipe: that is a stated limit of this model.

The Go implementation of this lifecycle is the first excerpt of the quickstart test below.

## Generated gRPC bindings

The schema is one file,
[`remote.proto`](../../../kestrel-protocol/src/main/proto/kestrel/remote/v1/remote.proto) (package
`kestrel.remote.v1`; reference: [remote consumer API schema](../../generated/proto/remote-v1/remote-v1.md)). It defines
the services `Host`, `Operations`, `Sessions`, `Events`, `State`, `Faults`, `Cluster`, `Catalogue` and `Scenarios`. See the [service map](../../reference/remote-api.md).

**In this repository** the Go stubs are committed in
[`kestrel-tests/remote-go/remotev1`](../../../kestrel-tests/remote-go/remotev1), so a Go consumer builds with `go build`
and no code generation. After a schema change, regenerate them and commit the result:

```sh
./gradlew :kestrel-tests:remote-go:generateRemoteBindings
```

`./gradlew :kestrel-tests:remote-go:checkRemoteBindings` fails the build if the committed stubs differ from what the
schema generates (it is part of `check`).

**In another language**, generate bindings from the same `remote.proto` with that language's protobuf and gRPC
plugins. The schema is also served beside the reference in the built site (`generated/proto/remote-v1/remote.proto`).
The Go consumer contracts and Java gRPC clients are exercised by this repository; other language bindings are not individually qualified.

## Run the complete scenario

The scenario is a single **definition** that is data, not code. It arms one fault (the first Produce to topic `t`
partition 0 is answered with `NOT_LEADER_OR_FOLLOWER`, a retriable error) and states three assertions about what the
host must have recorded:

```textproto title="cross-client.textproto: the scenario definition (excerpt: the whole definition)"
--8<-- "kestrel-tests/remote-go/contracts/cross-client.textproto:remote-scenario-definition"
```

The test is **one complete file**,
[`quickstart_test.go`](../../../kestrel-tests/remote-go/quickstart/quickstart_test.go). It uses only the generated
`kestrel.remote.v1` bindings, gRPC and franz-go, no fixture of the conformance suite, so you can copy it into a Go
module of your own (import the bindings you generated from `remote.proto` instead of `remotev1`, and keep the
definition file where the test reads it). It starts the host, creates the run, runs an ordinary franz-go producer
against the bootstrap servers the run publishes, signals the workload and judges the verdict.

??? example "Complete file: quickstart_test.go"

    ```go title="quickstart_test.go (complete file)"
    --8<-- "kestrel-tests/remote-go/quickstart/quickstart_test.go"
    ```

The parts of it, as excerpts:

```go title="quickstart_test.go (excerpt): start the host, hand it the credential verifier, wait for ready, stop it"
--8<-- "kestrel-tests/remote-go/quickstart/quickstart_test.go:quickstart-start-host"
```

```go title="quickstart_test.go (excerpt): the application under test, an unmodified franz-go producer"
--8<-- "kestrel-tests/remote-go/quickstart/quickstart_test.go:quickstart-workload"
```

```go title="quickstart_test.go (excerpt): create the run, produce, signal the workload, wait for the outcome"
--8<-- "kestrel-tests/remote-go/quickstart/quickstart_test.go:quickstart-run"
```

```go title="quickstart_test.go (excerpt): the verdict"
--8<-- "kestrel-tests/remote-go/quickstart/quickstart_test.go:quickstart-verdict"
```

The same definition is run by an unmodified Apache Kafka producer in the Java suite
([`CrossClientScenarioTest`](../../../kestrel-tests/kfake-backend/src/test/java/studio/goodlabs/kafka/kestrel/tests/kfake/CrossClientScenarioTest.java))
and by the conformance suite
([`crossclient_test.go`](../../../kestrel-tests/remote-go/conformance/crossclient_test.go)).

### Run it

**From a source checkout of this repository** (Go on the `PATH`, Java 17, a C compiler for `-race`). Gradle builds the sidecar, resolves the
host classpath and sets `KESTREL_JAVA`, `KESTREL_HOST_CLASSPATH` and `KESTREL_SIDECAR_EXECUTABLE` for the test:

```sh
./gradlew :kestrel-tests:remote-go:goTest -Pkestrel.goRun='TestQuickstart'
```

`-Pkestrel.goRun` is a regular expression passed to `go test -run`; without it the whole suite runs, including this
test. On Windows, a `-Pkestrel.pin.bash=C:/Progra~1/Git/usr/bin/bash.exe` may be needed for pin-related tasks.

Against the **pinned artifacts**, from a source checkout that verifies its own freshly built pin (the host, the core, the backend and the sidecar come only from a verified pin, with
`go` removed from the host's `PATH` so the packaged sidecar is the only possible one):

```sh
./gradlew :kestrel-dist:acceptPinnedRemote
```

As a **stranger to this repository** would run it, from a Go module of its own outside the KESTREL module:

```sh
./gradlew :kestrel-dist:acceptPinnedRemoteConsumer
```

This task (part of `verifyDistribution` and run in CI) builds the module `example.com/remoteconsumer` in
`build/remote-consumer/module`: a copy of the committed bindings under the module's own path, the scenario definition
and `quickstart_test.go` as they are (the one edit is the import path of the bindings, the same edit you make when you
import your own), a `go.mod` and `go.sum`, and the host from the pin. It then runs `go test -run TestQuickstart` there,
so nothing resolves through the KESTREL Go module, and it fails unless the sidecar was extracted from the pinned artifact.

From a pin, without Gradle, set the two variables the test reads and run it with `go test`:

```sh
export KESTREL_JAVA=/path/to/java
export KESTREL_HOST_CLASSPATH=/path/to/kestrel-host-<version>-all.jar:/path/to/kestrel-core-<version>.jar:/path/to/kestrel-backend-kfake-<version>.jar:/path/to/kestrel-backend-kfake-sidecar-<version>-<platform>.jar
go test -count=1 -run TestQuickstart ./quickstart/
```

(`KESTREL_SIDECAR_EXECUTABLE` is optional: without it the host extracts the packaged sidecar. Use `;` instead of `:`
in the classpath on Windows. A missing `KESTREL_JAVA` or `KESTREL_HOST_CLASSPATH` makes the test fail, never skip. The
exact jar names are in your pin's `repo/` directory; see
[pinned consumption](../../development/pinned-consumption.md#starting-the-remote-host).)

### What you should see

```text
ok  	github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/quickstart	...s
```

The test passes only if the run is **terminal**, its outcome kind is `PASSED`, and the verdict holds **exactly** the
three assertions the definition states, each once and each passed: a Produce was observed at least twice
(`request-observed:api-0>=2`), the fault was applied exactly once (`fault-applied:r1=1`), and the client recovered, a
clean response after the fault, within 30 seconds. A pass with fewer, more or other assertions fails the test, because it
would not be the evidence the scenario asked for.

## What to assert

Injecting a fault is not a test. A remote test checks the verdict the host recorded **and** the application's own result:

- The run's `outcome.kind` is `RUN_OUTCOME_KIND_PASSED`, `outcome.assertions` holds exactly the assertions your
  definition states, and every one has `passed` true. A pass with a missing, repeated or unexpected assertion is not
  the pass you asked for.
- Your Kafka client's own result: here, `ProduceSync` returned no error after retrying.

## When it does not pass

Only `PASSED` is success. Any other outcome is not a pass, and none of them is equivalent to one:

| `outcome.kind` | Meaning | Where to look |
| --- | --- | --- |
| `FAILED` | The scenario ran to a conclusion and an assertion did not hold (for example, the client never recovered). | `outcome.assertions[]` with `passed = false` and its `detail` |
| `UNSUPPORTED` | The backend lacks a capability the definition needs. Nothing was weakened or substituted. | `outcome.missing_capability_ids` |
| `INAPPLICABLE` | A fact about the Kafka target means the scenario does not apply. | `outcome.detail` |
| `INVALID` | The definition or the traffic did not satisfy the scenario's own preconditions. | `outcome.detail` |
| `CANCELLED` | The run was cancelled (`CancelRun`) or stopped. | `outcome.diagnostic_assertions` is never a verdict |
| `INFRASTRUCTURE_ERROR` | The host or backend failed, not your application. | `outcome.detail` |

A definition that is malformed is refused `INVALID_ARGUMENT` by `ValidateScenario` or `CreateRun`, and an unknown
`schema_version` is refused `UNSUPPORTED`, in both cases before any run exists. An unset or unrecognised outcome kind
is read as a non-pass. See the [recipe](../recipes/remote-scenario.md) for how to read each.

## Implementation status versus contract acceptance

| Question | Answer |
| --- | --- |
| Is the contract accepted? | Yes, as an **experimental** pre-1.0 API ([ADR-0017](../../adr/0017-remote-control-api.md)). The wire may still change by a reviewed change. |
| Is it fully implemented? | **Partial.** See the [ADR index](../../adr/README.md) for the built and not-built lists. |
| What verifies the implementation? | The Go `conformance` suite and `HostContractTest` over the shared catalogue [`contracts.tsv`](../../../kestrel-tests/remote-go/contracts/contracts.tsv), `RemoteErrorsTest`, and `:kestrel-dist:acceptPinnedRemote` against the pinned artifacts. |
| Is the host available to install? | Yes, as part of the verified release archive or development pin; not separately through Maven Central. |
| Which languages are verified? | Go (this suite). Others are not. |

## Next

- [Recipe: a complete remote-control scenario](../recipes/remote-scenario.md)
- [Remote consumer API reference](../../reference/remote-api.md) and the
  [generated schema reference](../../generated/proto/remote-v1/remote-v1.md)
- [Design: external harness integration](../../design/external-harness-integration.md), which maps a harness's needs
  onto this surface

For caller-owned orchestration see [external harness integration](../using/external-harness.md). For a reusable definition see [catalogue consumption](../using/catalogue.md).
