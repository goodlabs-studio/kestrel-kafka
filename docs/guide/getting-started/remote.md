# Quickstart: remote control from any language

Run a KESTREL scenario from a test that is not written in Java. Your test talks gRPC to a KESTREL host process, uses its
own Kafka client against the cluster the host opens, and reads the outcome of the scenario from the host. The worked
example here is written in Go with [franz-go](https://github.com/twmb/franz-go); the Java quickstart is
[Quickstart: Java and JUnit](java.md).

!!! warning "Status: experimental, accepted contract, partial implementation, not published"
    The remote consumer API `kestrel.remote.v1` is **Accepted as an experimental, pre-1.0 API** in
    [ADR-0017](../../adr/0017-remote-control-api.md): the contract is accepted, but the wire may still change by a
    reviewed, owner-approved change, and it is not a stable release. The **implementation is Partial**: the
    [ADR index](../../adr/README.md) lists what is built and verified, and what is not (run expiry, shared hosting,
    host-listener TLS, durable recovery, topology rule actions, the run observation stream, attachments, a Python suite,
    real-Kafka conformance and publication of the host). **The host is not a published artifact**: it travels only in a
    pin, see [pinned consumption](../../development/pinned-consumption.md). Nothing on this page is available from
    Maven Central.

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

The host does the orchestration and the judging. Your test does what the application under test does, and reads the
verdict.

## Prerequisites

| You need | Why | Notes |
| --- | --- | --- |
| Java 17 or newer | runs the host | `KESTREL_JAVA` points at the launcher |
| A KESTREL pin | supplies the host jar, the core, the kfake backend and the packaged sidecar | [pinned consumption](../../development/pinned-consumption.md): needs `bash`, `tar`, `sha256sum` or `shasum` |
| Go (the version in [`go.mod`](../../../kestrel-tests/remote-go/go.mod), currently 1.26.0) | this example's test language | only for the Go example |
| A C compiler (for example gcc) | the repository's Go suite runs `go test -race`, which needs cgo | not needed if you run your own tests without `-race` |

You do not need Docker, a real Kafka cluster, or the KESTREL source tree, if you consume a pin. If you work in this
repository, Gradle builds the host and the sidecar for you (below).

## Start and stop the host

The host is a child process with a small, fixed protocol. The test owns it:

1. **Start**: `java -cp <host jar and its modules> studio.goodlabs.kafka.kestrel.host.HostMain`. From a pin the classpath
   is the self-contained `kestrel-host-<v>-all.jar` plus the core, the kfake backend and the sidecar jar of your
   platform (the exact command is in [pinned consumption](../../development/pinned-consumption.md#the-remote-host-in-a-pin-b1-54)).
2. **Credential**: write one line, `sha-256:<hex of sha-256 of a secret you generate>`, to the host's standard input.
   The host never sees the secret itself; you present it on each call as gRPC metadata `authorization: Bearer <secret>`.
3. **Ready**: read the host's standard output until the line
   `kestrel-host-ready address=<host:port> instance=<id> protocol=kestrel.remote.v1`. Dial that loopback address.
4. **Stop**: close the host's standard input. The host releases every cluster it still owns, closes its backend
   registry (which stops the sidecar) and **exits with status 0**. A test should require that clean exit.

A host that is killed hard cannot clean up, and a run that was in flight never becomes a pass (the conformance suite
proves this). A JVM that hangs but stays alive does not close the pipe: that is a stated limit of this model.

The complete implementation of this lifecycle in Go is the excerpt below. It is an **excerpt** of
[`harness_test.go`](../../../kestrel-tests/remote-go/conformance/harness_test.go), the harness that every test of the
suite uses.

```go title="harness_test.go (excerpt): start the host, hand it the credential verifier, wait for ready, stop it"
--8<-- "kestrel-tests/remote-go/conformance/harness_test.go:remote-host-lifecycle"
```

## Generated gRPC bindings

The schema is one file,
[`remote.proto`](../../../kestrel-protocol/src/main/proto/kestrel/remote/v1/remote.proto) (package
`kestrel.remote.v1`; reference: [remote consumer API schema](../../generated/proto/remote-v1/remote-v1.md)). It defines
the services `Host`, `Operations`, `Sessions`, `Events`, `State`, `Faults` and `Scenarios`.

- **In this repository** the Go stubs are committed in
  [`kestrel-tests/remote-go/remotev1`](../../../kestrel-tests/remote-go/remotev1), so a Go consumer builds with `go build` and no
  code generation. After a schema change, regenerate them and commit the result:

  ```sh
  ./gradlew :kestrel-tests:remote-go:generateRemoteBindings
  ```

  `./gradlew :kestrel-tests:remote-go:checkRemoteBindings` fails the build if the committed stubs differ from what the
  schema generates (it is part of `check`).
- **In another language**, generate bindings from the same `remote.proto` with that language's protobuf and gRPC
  plugins. The schema is also served beside the reference in the built site (`generated/proto/remote-v1/remote.proto`).
  This repository verifies the Go bindings only; other languages are not covered by a conformance suite.

## Run the complete scenario

The scenario is a single **definition** that is data, not code. It arms one fault (the first Produce to topic `t`
partition 0 is answered with `NOT_LEADER_OR_FOLLOWER`, a retriable error) and states three assertions about what the
host must have recorded:

```textproto title="cross-client.textproto: the scenario definition (complete)"
--8<-- "kestrel-tests/remote-go/contracts/cross-client.textproto:remote-scenario-definition"
```

The test then creates a run, produces with an ordinary franz-go client, signals the workload and reads the outcome.
The first excerpt is the Kafka client (the application under test, unmodified, with retries enabled); the second is
the test; the third is the four calls it makes to the host.

```go title="group_tx_test.go (excerpt): the application under test, an unmodified franz-go producer"
--8<-- "kestrel-tests/remote-go/conformance/group_tx_test.go:remote-franz-go-workload"
```

```go title="crossclient_test.go (excerpt): the test"
--8<-- "kestrel-tests/remote-go/conformance/crossclient_test.go:remote-run-test"
```

```go title="scenario_test.go (excerpt): create the run, wait for bootstrap servers, signal the workload, wait for the outcome"
--8<-- "kestrel-tests/remote-go/conformance/scenario_test.go:remote-run-helpers"
```

These are **excerpts of a test the build runs**, not a program you can paste into an empty directory: they use the
fixture of the conformance package (`newFixture`, which starts the host as above). The complete runnable test is
[`crossclient_test.go`](../../../kestrel-tests/remote-go/conformance/crossclient_test.go) with the helpers it names; it
is executed in CI, so these excerpts cannot drift from working code. The same definition is run by an unmodified Apache
Kafka producer in the Java suite
([`CrossClientScenarioTest`](../../../kestrel-tests/kfake-backend/src/test/java/studio/goodlabs/kafka/kestrel/tests/kfake/CrossClientScenarioTest.java)).

### Run it

From this repository (Go on the `PATH`, Java 17, a C compiler for `-race`). Gradle builds the sidecar, resolves the
host classpath and sets `KESTREL_JAVA`, `KESTREL_HOST_CLASSPATH` and `KESTREL_SIDECAR_EXECUTABLE` for the test:

```sh
./gradlew :kestrel-tests:remote-go:goTest -Pkestrel.goRun='TestCrossClient'
```

`-Pkestrel.goRun` is a regular expression passed to `go test -run`; without it the whole suite runs. On Windows, a
`-Pkestrel.pin.bash=C:/Progra~1/Git/usr/bin/bash.exe` may be needed for pin-related tasks.

Against the **pinned artifacts** (the host, the core, the backend and the sidecar come only from a verified pin, with
`go` removed from the host's `PATH` so the packaged sidecar is the only possible one):

```sh
./gradlew :kestrel-dist:acceptPinnedRemote
```

Without Gradle, set the variables the harness documents and run the test from `kestrel-tests/remote-go`:

```sh
export KESTREL_JAVA=/path/to/java
export KESTREL_HOST_CLASSPATH=/path/to/kestrel-host-all.jar:/path/to/kestrel-core.jar:/path/to/kestrel-backend-kfake.jar:/path/to/sidecar-jar-for-your-platform.jar
cd kestrel-tests/remote-go
go test -count=1 -run 'TestCrossClient' ./conformance/
```

(`KESTREL_SIDECAR_EXECUTABLE` is optional: without it the host extracts the packaged sidecar. Use `;` instead of `:`
in the classpath on Windows. A missing `KESTREL_JAVA` or `KESTREL_HOST_CLASSPATH` makes the suite fail, never skip.)

### What you should see

```text
ok  	github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/conformance	...s
BUILD SUCCESSFUL
```

The test passes only if the run is **terminal**, its outcome kind is `PASSED`, it carries at least one assertion, and
**every** assertion passed. Here that is three assertions: a Produce was observed at least twice, the fault was applied
exactly once, and the client recovered (a clean response after the fault) within 30 seconds.

## What to assert

Injecting a fault is not a test. A remote test checks the verdict the host recorded **and** the application's own result:

- The run's `outcome.kind` is `RUN_OUTCOME_KIND_PASSED` and every `outcome.assertions[].passed` is true. A pass with no
  assertions is not a pass.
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
| Is the host available to install? | No. It is **not a published artifact**; it travels only in a pin. |
| Which languages are verified? | Go (this suite). Others are not. |

## Next

- [Recipe: a complete remote-control scenario](../recipes/remote-scenario.md)
- [Remote consumer API reference](../../reference/remote-api.md) and the
  [generated schema reference](../../generated/proto/remote-v1/remote-v1.md)
- [Design: external harness integration](../../design/external-harness-integration.md), which maps a harness's needs
  onto this surface
