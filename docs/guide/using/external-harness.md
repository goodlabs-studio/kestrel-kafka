# Integrate an existing test harness

This is imperative control for a system you already manage (for example a proxy running in a container). Start the remote host using the [remote quickstart](../getting-started/remote.md); the Kafka workload need not use the same language as the control client.

When the desired behavior is already described by a portable scenario, prefer runner-owned execution rather than
reimplementing the experiment here. Prefer [consumer-bound execution](consumer-workflows.md#test-your-own-implementation) when KESTREL can invoke the operations of your implementation. When you must own the workload sequence, Java `startExternal` and remote `CreateRun`/`SignalRun` use the shared
external workload control lane. Drive declared operations through the system under test, submit actual typed
receipts, and wait for explicit resume permission after checkpoint arrival. Supply declared intervention receipts
where needed; do not infer an earlier checkpoint from a terminal snapshot. Keep application-specific verdicts
separate from the engine verdict. See [catalogue usage](catalogue.md) and [managed actor execution](managed-actors.md).

## Arrange the endpoints and lifetimes

```text
 Harness -- gRPC --> KESTREL host -- controls --> Kafka backend
    |                                              ^
    +-- drives client --> system under test -------+
```

Open the session before configuring the SUT. Use the advertised Kafka endpoints, not the host's gRPC endpoint. For a separate container or pod, configure bind/advertised addresses through `ClusterSpec.endpoints` and verify reachability from that network. KESTREL cannot adopt an existing cluster. The host is an owned local process, not a shared service; the harness owns its SUT and all non-Kafka disruptions.

## Start with generated RPCs, not a framework

Copy `imperative_test.go` beside `quickstart_test.go` from the [remote quickstart](../getting-started/remote.md), using the same generated bindings and host classpath. This example uses the host launcher and producer helper from the quickstart, but no conformance fixture. It opens a session with its own credential, arms a lost-acknowledgement fault, drives the producer, waits for the applied fault, checks an independent offset witness, disarms and finishes the session.

??? example "Complete imperative and catalogue-binding tests (copy this file)"

    ```go
    --8<-- "kestrel-tests/remote-go/quickstart/imperative_test.go"
    ```

Run from the consumer Go module:

```sh
go test ./quickstart -run '^TestQuickstartImperative_LostAcknowledgment$' -count=1 -v
```

The high watermark is sufficient for the limited single-append claim in this empty single-partition test; it does not prove exact contents or retry identity. For stronger evidence use the [catalogue](catalogue.md). The caller's exclusive host cleanup releases resources on failed tests. Production harnesses should reconcile lost operation acknowledgements rather than blindly creating new keys.

## Walk through a complete imperative experiment

The following excerpt is from the Go remote conformance harness. `f` is the existing test fixture wrapping generated RPC stubs; it is **not** a KESTREL SDK. The [complete fixture and test](../../../kestrel-tests/remote-go/conformance/harness_lifecycle_test.go) live in the conformance package. This is a walkthrough of its verified lifecycle, not a standalone copy/paste program.

```go
--8<-- "kestrel-tests/remote-go/conformance/harness_lifecycle_test.go:external-lifecycle"
```

First declare needs; an unsupported opening is a successful operation with a typed unsupported result, not an opened cluster. Arm before selected traffic; drive the SUT; wait for the recorded fault; collect state; disarm and check residuals; finish for complete trace evidence. Judge the application yourself. The example checks the lifecycle, not a business recovery invariant.

## Failure handling

Remote mutations use idempotency keys. Preserve the key and exact request across retries for the same intended operation. Inspect `Operations.Get` when the RPC answer is lost; a different request under the same key is refused, and `UNRESOLVED` never means success. A successful operation envelope may contain a non-opening or a residual cleanup report, so check the typed result. Do not close a session before taking the witnesses needed for your verdict. Stop your workload and release the session even if it fails; close the host input and check termination. A completed cleanup does not turn a failed or incomplete experiment into a pass.

See [resource ownership](../concepts/lifecycle.md), [remote API map](../../reference/remote-api.md) and the [integration contract and limitations](../../design/external-harness-integration.md).
