# Use the scenario catalogue

The catalogue provides reusable, immutable revisions of resilience experiments. It is a source of definitions and workload contracts, not a server-side registry for your own code or a separate runner. Use it to avoid reinventing standard fault selection and evidence assertions.

## Select, bind, run, verify

| Stage | Java | Remote |
|---|---|---|
| Discover revisions | `Catalogue.list()` | `Catalogue.ListScenarios` |
| Bind inputs | `Catalogue.instantiate(id, revision, arguments)` | `Catalogue.InstantiateScenario` (or `DescribeScenario` for defaults) |
| Inspect | Scenario and ordered phases | Definition, digest, derived capabilities and workload instructions |
| Execute | Existing scenario runner with supplied workload | `Scenarios.CreateRun` with definition and separate target |
| Verify | Engine verdict and workload obligations | Terminal outcome, typed evidence, provenance and external checks |

Instantiation is read-only and provisions nothing. Choose an exact revision rather than implicitly choosing the latest. Bind arguments through instantiation: editing only the arguments field of a materialized definition does not change the concrete topology, rules or assertions. Keep the revision, definition digest and inputs in test results. The digest does not cover the workload instructions.

## Which experiment should I use?

| Goal | Catalogue ID | Important distinction |
|---|---|---|
| Idempotent retry after applied Produce response loss | `produce.after-apply-response-loss-retry` | Later revisions add exact log witnesses; revision 4 checks intermediate and final record truth |
| Committed vs aborted record visibility | `transaction.commit-abort-record-visibility` | Final visibility, not concurrent transaction atomicity |
| Retry an ambiguous offset commit | `consumer.offset-commit-after-apply-timeout` | Explicit timeout and retry; revision 2 adds a quiescent coordinator move, not a group rebalance |
| Recover after leader movement | `produce.leader-move-retry` | Quiescent movement and subsequent traffic, not an in-flight broker roll |

Browse the [generated catalogue reference](../../generated/inventory/catalogue.md) for default revisions, parameters, phases and requirements. Exact guarantees are defined in the [catalogue contract](../../design/remote-catalogue.md). The runtime catalogue is authoritative for available revisions and the derived capabilities. Discover it with the API map rather than copying a second list into your suite.

## Bind a definition with generated RPCs

The second test in `imperative_test.go` (complete file in [external integration](external-harness.md)) binds a non-default topic and prefix to revision 4. This is executable discovery and binding, not scenario execution.

```go
--8<-- "kestrel-tests/remote-go/quickstart/imperative_test.go:catalogue-bind"
```

```sh
go test ./quickstart -run '^TestQuickstartCatalogue_BindDefinition$' -count=1 -v
```

The returned definition goes into `CreateRun` with your execution target. The returned phases determine which operations the caller must perform; do not substitute a one-shot producer for the multi-phase workload. The [portable example](../recipes/portable-scenarios.md) demonstrates the execution and checkpoint protocol independently of catalogue binding.

## Satisfy the workload contract

A catalogue entry tells your harness what to do, not just which steps KESTREL performs. Inspect the ordered phases, inputs, checkpoints and readback requirements. For example, the applied-Produce recipe uses a single idempotent producer with acknowledged sequential sends, then pauses at the declared checkpoints; do not replace it with a new producer on every phase. Wait for each resume grant before sending the next traffic. Carry out any required readback through the SUT and fail the outer test if it differs, even if the engine verdict is `Passed`.

A backend may refuse the entry's capabilities; native qualification does not establish portability or fidelity across all Kafka versions. If your behavior is not in the catalogue, compose a [portable definition](../recipes/portable-scenarios.md), or write a Java-native scenario with your own assertions. A new server-side primitive is an API change, not a consumer plugin.
