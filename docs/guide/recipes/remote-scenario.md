# Recipe: a complete remote-control scenario

!!! warning "Experimental"
    This recipe uses the remote consumer API `kestrel.remote.v1`, which is Accepted as an **experimental** pre-1.0
    contract, with parts not yet built, and a host distributed in the verified release archive or development pin. See the status table
    in [Quickstart: remote control](../getting-started/remote.md#compatibility-and-support).

## Problem

Your producer is not written in Java, or your test suite is not. You want to know whether an ordinary Kafka client,
in your language, **recovers when the broker answers its first Produce with a retriable error**, and you want the
verdict recorded by the thing that applied the fault rather than inferred from your own logs.

## Scenario

- **Given** a KESTREL host, a one-broker cluster with topic `t` (one partition), and a scenario definition that arms one
  fault and three assertions;
- **When** an unmodified franz-go producer with retries enabled sends a record, the first Produce to `t-0` is answered
  `NOT_LEADER_OR_FOLLOWER` (error 6) before it is applied, and the test then signals that the workload is done;
- **Then** the run ends `PASSED`: a Produce was observed at least twice, the fault was applied exactly once, and the
  client received a clean response afterwards within 30 seconds, and the client's own `ProduceSync` returned no error.

## Prerequisites

- Java 17, Go (the version in [`go.mod`](../../../kestrel-tests/remote-go/go.mod)), and a C compiler for `go test -race`.
- Either this repository (Gradle builds the host and the kfake sidecar) or a verified pin
  ([pinned consumption](../../development/pinned-consumption.md)). The host is not on Maven Central.
- Backend capabilities (kfake): before-apply `return_error` fault on Produce, request observation, fault-applied
  observation, and recovery judgement. A backend that lacks one makes the run end `UNSUPPORTED`, never `PASSED`.
- Setup, host lifecycle and the commands are in [Quickstart: remote control](../getting-started/remote.md); they are not
  repeated here.

## Implementation

All of the following is extracted from the sources the build compiles and runs.

The scenario is data. It is the same definition that the Java suite runs with an unmodified Apache Kafka producer:

```textproto title="cross-client.textproto: the scenario definition (complete)"
--8<-- "kestrel-tests/remote-go/contracts/cross-client.textproto:remote-scenario-definition"
```

The application under test is an unmodified franz-go producer that retries:

```go title="quickstart_test.go (excerpt): the workload"
--8<-- "kestrel-tests/remote-go/quickstart/quickstart_test.go:quickstart-workload"
```

The test loads the definition (which also checks that it parses as a `kestrel.remote.v1` `ScenarioDefinition`),
creates the run, follows the run's own event stream until the host announces the bootstrap servers
(`endpoints_published`, which a client that relies on it requires with the feature `scenario.run-sync.v1`), runs the workload
against them, signals the workload, and reads the terminal event that carries the outcome. Nothing polls `GetRun`:

```go title="quickstart_test.go (excerpt): create the run, await the endpoints event, produce, signal, await the terminal event"
--8<-- "kestrel-tests/remote-go/quickstart/quickstart_test.go:quickstart-run"
```

```go title="quickstart_test.go (excerpt): the verdict"
--8<-- "kestrel-tests/remote-go/quickstart/quickstart_test.go:quickstart-verdict"
```

The host lifecycle (start, credential, ready line, stop) is the first excerpt of the
[quickstart](../getting-started/remote.md#advanced-run-a-scenario-with-an-external-workload), and the complete file is
[`quickstart_test.go`](../../../kestrel-tests/remote-go/quickstart/quickstart_test.go). To run it:

```sh
./gradlew :kestrel-tests:remote-go:goTest -Pkestrel.goRun='TestQuickstart'
```

## Verification

The test establishes three independent things, and a pass needs all of them:

1. **Fault application.** The assertion `fault_applied` (`rule_id: "r1"`, `exactly: 1`) is judged by the host on the
   complete recorded trace: the rule matched and the error was applied once. A fault that never fired cannot pass.
2. **Client behaviour on the wire.** `request_observed` (`api_key: 0`, `at_least: 2`) requires the host to have
   observed at least two Produce requests, so the client **sent again** after the error, and `recovery` requires a clean
   response to a Produce after the fault within `within_millis: 30000`.
3. **The application's own result.** The test fails if `produceWithRetries` returns an error, so what the application saw
   agrees with what the host recorded.

The final check in the test is the rule that only `PASSED` is success: the run must be terminal, its outcome kind
`PASSED`, with at least one assertion, **every** assertion passed. A pass that judged nothing is not a pass. (The
conformance suite's [`crossclient_test.go`](../../../kestrel-tests/remote-go/conformance/crossclient_test.go), which runs
the same definition, additionally requires exactly the three assertions of the definition to have been judged.)

## Expected result

| Outcome | What it means for this recipe |
| --- | --- |
| `PASSED` (every assertion passed) | The client recovered from the retriable error, and the host recorded that the fault was applied and the client sent again. The only success. |
| `FAILED` | The scenario ran and an assertion did not hold, for example the client gave up (retries disabled) or never produced again. The assertion's `name` and `detail` say which. Fix the application, not the test. |
| `UNSUPPORTED` | The backend lacks a capability the definition needs; `missing_capability_ids` names them. Not a pass and not a failure of your application. See [unsupported capabilities](unsupported-capabilities.md). |
| `INVALID` | The definition or the traffic did not meet the scenario's own preconditions. Not a pass. |
| `INAPPLICABLE`, `CANCELLED`, `INFRASTRUCTURE_ERROR` | Not judged, not a pass. Look at `outcome.detail`. |
| A malformed definition | Refused `INVALID_ARGUMENT` before any run exists (an unknown `schema_version` is `UNSUPPORTED`). |

To see a failure rather than assume one, make the workload give up after the first error (for example
`kgo.RecordRetries(0)`) in a local copy of the test: the run must end `FAILED`, never `PASSED`. The Java equivalent
is [Detect a producer that does not recover](producer-does-not-recover.md).

## Limitations

- **Experimental, host distributed in the archive, parts of the contract not built**; see the status above. The wire may change.
- The cluster is simulated by the kfake backend, not a real Kafka broker. The scenario shows how your client behaves
  against that simulation of a retriable error; it does not prove the same behaviour against a real cluster
  (real-Kafka conformance covers two fault-free baselines only).
- The scenario uses an *external workload*: the host cannot run your client for you. Your test must start the client,
  point it at the published bootstrap servers, and call `SignalRun`.
- One retriable error is tested. This recipe does not cover timeouts, connection loss or transactions.
- Only Go is verified by a conformance suite in this repository.

## Related APIs

- [Remote consumer API schema reference](../../generated/proto/remote-v1/remote-v1.md): `Scenarios.CreateRun`,
  `GetRun`, `SignalRun`, `CancelRun`, `ScenarioDefinition`, `Run`, `RunOutcome`, `RunOutcomeKind`.
- [`remote.proto`](../../../kestrel-protocol/src/main/proto/kestrel/remote/v1/remote.proto)
- [ADR-0017: the remote control API](../../adr/0017-remote-control-api.md)
- [Quickstart: remote control](../getting-started/remote.md)
- [Recipes](index.md)
