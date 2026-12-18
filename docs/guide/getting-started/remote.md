---
description: Run Kafka resilience scenarios from Go or another language using KESTREL’s versioned gRPC control API, then bind your own Kafka client to them.
---

# Quickstart: remote control from any language

Run a KESTREL scenario from a test that is not written in Java. Your test talks gRPC to a KESTREL host process and reads the
outcome of the scenario from the host. You can run a catalogue scenario with the host's managed executor, bind your own
implementation so that the host drives it operation by operation, or, as the advanced mode, drive your own Kafka client against the
cluster the host opens and tell the host when it is done. The worked examples are written in Go with
[franz-go](https://github.com/twmb/franz-go); the Java quickstart is [Quickstart: Java and JUnit](java.md).

!!! warning "Status: experimental, accepted contract"
    The remote consumer API `kestrel.remote.v1` is **Accepted as an experimental, pre-1.0 API** in
    [ADR-0017](../../adr/0017-remote-control-api.md): the contract is accepted, but the wire may still change by a
    reviewed, owner-approved change, and it is not a stable release. The **implementation is complete only for the accepted surface**: the
    [ADR index](../../adr/README.md) and ADR-0017 describe the accepted and proposed boundaries, including run expiry, shared hosting,
    host-listener TLS, durable recovery and attachments. **The host is included in the verified release archive or development pin**, see
    [pinned consumption](../../development/pinned-consumption.md) and [release distribution](../../RELEASING.md).
    It is not published separately to Maven Central.

## Which remote workflow?

Take the first row that fits.

| You want to... | Use | Start here |
|---|---|---|
| Run a standard experiment and read its verdict, with no client code of yours | **Managed catalogue execution**: `Catalogue`, then `Scenarios.PreflightRun` and `CreateManagedRun`, with the host's managed executor installed | [Run a catalogue scenario](#run-a-catalogue-scenario-with-the-managed-executor), [catalogue](../using/catalogue.md) and [managed actors](../using/managed-actors.md) |
| Test **your own** client or application against a standard experiment | **Bind your implementation** (feature `scenario.binding-session.v1`): register the operations you perform, `CreateBoundRun`, serve `OpenBindingSession`; the host sequences, injects and judges | [Bind your own implementation](#bind-your-own-implementation) below |
| Own the sequence of a scenario yourself (advanced) | A **scenario run** with an *external workload*: `CreateRun`, drive your client, `SignalRun` | [the external workload quickstart](#advanced-run-a-scenario-with-an-external-workload) below |
| Control a cluster step by step from your own harness | An **imperative session**: `Sessions`, `Faults`, `State`, `Events` | [external harness](../using/external-harness.md) |

## How the remote model works

```text
 your test (any language)                          KESTREL host (Java, child process)          kfake sidecar (Go)
 ------------------------                          ----------------------------------          ------------------
 gRPC client, generated bindings  --- loopback --> kestrel.remote.v1 services  -----------------> Kafka cluster
 your Kafka client (franz-go, ...) -------------- Kafka protocol ---------------------------------> (bootstrap servers
                                                                                                     the host reports)
```

- Your test **launches the host** as a child process and owns its lifetime.
- Your test **dials the host** with plain generated gRPC bindings for `kestrel.remote.v1`. No comprehensive KESTREL client SDK is required. Go consumers can use the version-aligned generated bindings and reusable `bindingsession` module in the pin.
- For every scenario run the host opens a Kafka cluster, applies the faults the scenario declares, witnesses what happens on
  the wire and judges the scenario's assertions on what it recorded. The run ends with an immutable outcome. **Only
  `PASSED` is a pass.**
- What differs is who performs the client's operations. With a **managed run** (`Scenarios.CreateManagedRun`) the host's
  executor does. With a **bound run** (`Scenarios.CreateBoundRun`) your implementation does, one operation at a time as the host
  invokes it. With an **external workload** (`Scenarios.CreateRun`, the advanced mode) your own, unmodified Kafka client does its work
  against the bootstrap servers the host publishes, and you tell the host when it is done (`SignalRun`, with a `bare_completion`: a
  signal is exactly one typed variant, and none is never read as "done").

For reusable plans, discover exact revisions via `Catalogue.ListScenarioDescriptors` and bind with `InstantiateScenario`. For
host-side managed workloads, use `Scenarios.ListManagedExecutors`, `PreflightRun` (which asks the host, part by part, before
anything is created) and `CreateManagedRun`. See [catalogue usage](../using/catalogue.md) and the
[service map](../../reference/remote-api.md).

## Prerequisites

| You need | Why | Notes |
| --- | --- | --- |
| Java 17 or newer | runs the host | `KESTREL_JAVA` points at the launcher |
| A KESTREL pinned distribution | supplies the host jar, the core, the kfake backend and the packaged sidecar | a released archive or a development pin; see [Install KESTREL](install.md). Needs `bash`, `tar`, `sha256sum` or `shasum` |
| Go 1.26 or later | this example's test language | only for the Go example. The repository's own module declares `go 1.26.0` and builds with franz-go 1.22, gRPC 1.68 and protobuf 1.36; later releases of those libraries also worked in an independent run |
| A C compiler (for example gcc) | only if you run `go test -race`, which needs cgo | not needed otherwise; the quickstart below runs without `-race` |

You do not need Docker, a real Kafka cluster, or the KESTREL source tree, if you consume a pinned distribution. The
quickstart uses the packaged kfake backend. KESTREL artifacts resolve from the extracted local Maven repository of the
pin, while third-party dependencies still resolve from their normal repositories. Packaged platforms are not
necessarily verified platforms: only `linux-amd64` is exercised by KESTREL's CI.

## Obtain KESTREL

Follow [Install KESTREL](install.md) to pin and verify a distribution. Match this page and the generated bindings to the version you consume: the source tree may be ahead of the release you pinned. Use `<version>` below for the version you selected.

## Start and stop the host

The host is a child process with a small, fixed protocol. The test owns it:

1. **Start**: `bin/kestrel-host` from the `kestrel-host-<v>.zip` of your pin (see [the host distribution](../../development/pinned-consumption.md#the-host-distribution-and-its-launcher); set `KESTREL_JAVA`), or `java -cp <host jar and its modules> studio.goodlabs.kafka.kestrel.host.HostMain`. From a pin the classpath
   is the self-contained `kestrel-host-<v>-all.jar` plus the core, the kfake backend and the sidecar jar of your
   platform (the exact command is in [pinned consumption](../../development/pinned-consumption.md#starting-the-remote-host)). On Windows, `java` is a native program: give it Windows-form paths (`D:/...`, or `cygpath -m` from Git Bash) separated by `;`. Git Bash paths such as `/d/...` fail with `Could not find or load main class`.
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

**As a consumer of a pinned distribution**, take the Go module from the pin: it is the generated stubs of your release, at `repo/studio/goodlabs/kafka/kestrel/kestrel-remote-go-bindings/<version>/remotev1` (a `replace` to that directory resolves it; the remote consumer acceptance does exactly this). For another language, or to generate them yourself, use the schema of **your** release. The schema is served beside the reference in the built site (`generated/proto/remote-v1/remote.proto`), and the host jar carries the same file as `kestrel/remote/v1/remote.proto`. Its `go_package` option names the maintainers' module, so override it with your own. For Go with [buf](https://buf.build):

```text
# buf.yaml
version: v2
modules:
  - path: proto            # holds proto/kestrel/remote/v1/remote.proto

# buf.gen.yaml
version: v2
managed:
  enabled: true
  override:
    - file_option: go_package
      path: kestrel/remote/v1/remote.proto
      value: example.com/remoteconsumer/remotev1;remotev1
plugins:
  - local: protoc-gen-go
    out: .
    opt: module=example.com/remoteconsumer
  - local: protoc-gen-go-grpc
    out: .
    opt: module=example.com/remoteconsumer
```

```sh
go install github.com/bufbuild/buf/cmd/buf@latest
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
buf generate
```

In another language, generate bindings from the same `remote.proto` with that language's protobuf and gRPC plugins. The Go consumer contracts and Java gRPC clients are exercised by this repository; other language bindings are not individually qualified.

## Run a catalogue scenario with the managed executor

Select an exact revision with `Catalogue.ListScenarioDescriptors` and `InstantiateScenario`, ask the host whether it can execute
the complete plan with `Scenarios.PreflightRun`, and run it with `CreateManagedRun`. You write no client code: the host's executor
performs the operations. A plan the executor cannot perform is `UNSUPPORTED` at preflight, before anything is provisioned. The
executor is optional and is installed on the host, not discovered: put `kestrel-kafka-actors` and the Kafka client with its
dependencies on `KESTREL_HOST_CLASSPATH` of the pin's `bin/kestrel-host` launcher and start it with `--managed-executor
studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutorProvider` (see
[managed actors](../using/managed-actors.md#the-optional-kafka-java-client-adapter) and
[the host launcher](../../development/pinned-consumption.md#the-host-distribution-and-its-launcher)). The calls and the discovery
step are in [the catalogue guide](../using/catalogue.md).

The whole workflow is one preflight, one creation and one wait on the run's events (`s.instantiate`, `s.features`, `s.scenarios`, `s.finish` and `target`
are the test's own helpers over the RPCs of that name; the experiment is selected by id and revision and the consumer holds no knowledge of its steps):

```go title="workflow_managed_test.go (excerpt)"
--8<-- "kestrel-tests/remote-go/workflows/workflow_managed_test.go:managed-remote"
```

This is the first thing to run: it needs no client code of yours and shows the verdict, the evidence and the provenance of a real experiment.
To run the same definition against your own implementation, [bind it](#bind-your-own-implementation) when the binding supports its operations: only who performs them changes. This managed excerpt uses repository test helpers, not a standalone consumer SDK. For an independent module and installation paths see [pinned consumption](../../development/pinned-consumption.md).
The test is opt-in (it needs the executor on the host's classpath): `./gradlew :kestrel-tests:remote-go:goTestManaged`, and against the pin
`:kestrel-dist:acceptPinnedRemoteManaged`.

## Bind your own implementation

To test your own client or application, register the operations it performs and let the host run the experiment. You create the run
with `CreateBoundRun` and serve one bidirectional stream, `OpenBindingSession`. The host owns the sequence, the pauses, the faults,
the witnesses and the verdict; it invokes you one operation at a time with that operation's inputs only (never what the experiment
expects, never the recipe) and you answer with what you actually observed, as a typed receipt. You send no completion signal and write
no assertion about Kafka: the verdict is `Run.outcome`. This needs the host feature `scenario.binding-session.v1`; negotiate it before creating the run.

The registration is the part that is yours. Here it is for a small order publisher on an unmodified Kafka client (it names the
operations it can perform and the product actions it can take at a pause, and nothing about any experiment):

```go title="orderpublisher.go (excerpt)"
--8<-- "kestrel-tests/remote-go/reference-binding/orderpublisher.go:binding-registration"
```

Running an experiment the host selects is a declaration, a preflight, a creation and serving the session. The same registration runs
every experiment whose operations it declares (`s.instantiate`, `s.preflightBound`, `s.createBound`, `s.serve` and `s.finish` are the
test's own helpers over the RPCs of that name):

```go title="workflow_bind_test.go (excerpt)"
--8<-- "kestrel-tests/remote-go/workflows/workflow_bind_test.go:bind-remote"
```

An operation you did not register is `UNSUPPORTED` at `PreflightRun`, naming the actions, and a definition with no typed actor plan
(an untyped external workload) has no remote binding at all: run that one on the external lane below. The session machinery you do
not want to write (the stream, the journal, reconnecting at a higher epoch, cancellation and cleanup) is the Go module
`bindingsession`, carried by the pin beside the generated bindings (`repo/studio/goodlabs/kafka/kestrel/kestrel-remote-go-binding-session/<version>/bindingsession`).
It is unpublished, version-aligned with the host, and not a Go SDK: resolve it with a `replace`, as you do the bindings
([pinned consumption](../../development/pinned-consumption.md)). The session semantics, what each failure of a binding becomes and
what an effect of unknown outcome means are in [consumer workflows](../using/consumer-workflows.md#test-your-own-implementation-from-another-language).

## Advanced: run a scenario with an external workload

Use this when your code must own the sequence: your own, unmodified Kafka client does its work against the bootstrap servers the
host publishes, you tell the host when it is done and you read the verdict. The host still applies the faults and judges the
recorded evidence, but you write the orchestration, the completion signal and the check of the verdict yourself. To have the host
drive your implementation instead, [bind it](#bind-your-own-implementation).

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

```go title="quickstart_test.go (excerpt): create the run, wait for its endpoints event, produce, signal the workload, read the terminal event"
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

This task (part of `verifyDistribution` and run in CI) builds an independent consumer module using copies of the generated bindings and reusable session module from the verified pin, with rewritten module paths and matching `replace` directives. It exercises the external, portable and bound quickstarts against the host and sidecar from the pin. The product implementation is copied from the reference consumer; its session machinery comes only from the pin. See [pinned consumption](../../development/pinned-consumption.md) for the acceptance boundaries.

From a pin, without Gradle, lay out your module like this (the test reads the definition from `../contracts/`), with the bindings you generated above in `remotev1/` and the import path of the bindings changed to yours:

```text
remoteconsumer/
  go.mod                      # module example.com/remoteconsumer
  remotev1/                   # generated bindings
  contracts/cross-client.textproto
  quickstart/quickstart_test.go
```

Then set the two variables the test reads and run it with `go test`:

```sh
export KESTREL_JAVA=/path/to/java
export KESTREL_HOST_CLASSPATH=/path/to/kestrel-host-<version>-all.jar:/path/to/kestrel-core-<version>.jar:/path/to/kestrel-backend-kfake-<version>.jar:/path/to/kestrel-backend-kfake-sidecar-<version>-<platform>.jar
go test -count=1 -run TestQuickstart ./quickstart/
```

(`KESTREL_SIDECAR_EXECUTABLE` is optional: without it the host extracts the packaged sidecar, into a cache that outlives the run; see [where KESTREL keeps files](install.md#where-kestrel-keeps-files). Use `;` instead of `:`
in the classpath on Windows, with Windows-form paths. A missing `KESTREL_JAVA` or `KESTREL_HOST_CLASSPATH` makes the test fail, never skip. The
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

## What to assert (external workload)

Injecting a fault is not a test. A remote test of an external workload checks the verdict the host recorded **and** the application's own result:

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

To see `FAILED` from the quickstart, make the client give up (for example `RecordRetries(0)`) and **still signal the workload as done**. The quickstart test stops with a Go error when the producer fails, before it signals, so the run would never end; a test of a failing client must record the client's error, signal the workload, wait for the terminal run, and then assert `FAILED`.

A definition that is malformed is refused `INVALID_ARGUMENT` by `ValidateScenario` or `CreateRun`, and an unknown
`schema_version` is refused `UNSUPPORTED`, in both cases before any run exists. Branch on the `kind` of the `ErrorDetail` that accompanies a refusal (read it from the gRPC status details), not on the gRPC code: a typed `UNSUPPORTED` refusal currently arrives as `FailedPrecondition`, which is an implementation detail, not a guarantee ([#458](https://github.com/goodlabs-studio/kestrel-kafka/issues/458)). An unset or unrecognised outcome kind
is read as a non-pass. See the [recipe](../recipes/remote-scenario.md) for how to read each.

## Compatibility and support

The remote API is experimental and pre-1.0 ([ADR-0017](../../adr/0017-remote-control-api.md)). Use bindings that match the host version, and negotiate host features and execution capabilities before creating a run. The host is distributed in the release archive or development pin; the Go quickstart demonstrates a supported consumer workflow.

## Next

- [Consumer workflows](../using/consumer-workflows.md): reuse, bind your implementation, product interventions, compose and derive
- [Recipe: a complete remote-control scenario](../recipes/remote-scenario.md)
- [Remote consumer API reference](../../reference/remote-api.md) and the
  [generated schema reference](../../generated/proto/remote-v1/remote-v1.md)
- [Design: external harness integration](../../design/external-harness-integration.md), which maps a harness's needs
  onto this surface

For caller-owned orchestration see [external harness integration](../using/external-harness.md). For a reusable definition see [catalogue consumption](../using/catalogue.md).
