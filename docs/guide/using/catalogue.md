---
description: Discover, instantiate and execute reusable Kafka behavioral scenarios with Java or the remote control API.
---

# Use the scenario catalogue

The catalogue provides reusable, immutable revisions of Kafka behavioral and resilience experiments (a superseded revision can be retired before 1.0; a request for a retired revision fails as an unknown revision, see the [revision lifecycle](../../design/remote-catalogue.md#catalogue-revision-lifecycle)), covering normal behavior as well as failures. Each versioned, executable behavioral specification is a *catalogue scenario* (or *catalogue definition*). The catalogue is a source of definitions and workload contracts, not a server-side registry for your own code or a separate runner. Use it to avoid reinventing standard fault selection and evidence assertions.

In Java, use the public `Kestrel` facade: `kestrel.catalogue()` discovers descriptors and instantiates exact revisions.

!!! note "What a packaged Java consumer can run"
    With the published artifacts you can **discover and bind** every catalogue revision, and **run** one by driving the workload yourself (an *external workload*, below). The optional `kestrel-kafka-actors` artifact adds a managed workload executor: register its provider and a `managed` request runs a definition with no workload code of yours (see [managed actors](managed-actors.md)). Without it `executors()` is empty. Remote consumers have the same two routes, the executor being installed on the host. The catalogue lists many definitions, but that is not the number the executor can run: preflight admission decides it, `preflight` refuses before provisioning what it cannot, and only a passing run qualifies anything. Which route a definition supports is declared by its workload form (actor plan or legacy phases) in the [generated catalogue](../../generated/inventory/catalogue.md). Managed reuse of catalogue definitions is tracked in [#344](https://github.com/goodlabs-studio/kestrel-kafka/issues/344).

## Select, bind, run, verify

| Stage | Java | Remote |
|---|---|---|
| Discover revisions | `kestrel.catalogue().listDescriptors()` | `Catalogue.ListScenarioDescriptors` |
| Inspect a revision descriptor | `kestrel.catalogue().describe(reference)` | `Catalogue.DescribeScenarioDescriptor` |
| Bind inputs | `kestrel.catalogue().instantiate(reference, Arguments.of("topic", "orders"))` | `Catalogue.InstantiateScenario` (or `DescribeScenario` for defaults) |
| Inspect | `PortableScenario`, typed actor plan or legacy phases | Definition, digest, required feature IDs, backend capabilities and workload contract |
| Execute | `scenarios().start(ExecutionRequest.of(entry).on(target).managed(executorRef))` or `startExternal(ExecutionRequest.of(entry).on(target).external(binding))` | `Scenarios.CreateManagedRun` or `CreateRun` |
| Verify | Engine verdict and workload obligations | Terminal outcome, typed evidence, provenance and external checks |

Instantiation is read-only and provisions nothing. Choose an exact revision rather than implicitly choosing the latest. Bind arguments through instantiation: editing only the arguments field of a materialized definition does not change the concrete topology, rules or assertions. Keep the revision, definition digest and inputs in test results. The definition digest identifies the materialized remote definition; retain the returned workload contract as well, because legacy workload instructions outside that definition are not covered by its digest.

## Find an experiment by what it establishes

The [generated catalogue reference](../../generated/inventory/catalogue.md) groups every definition by the behavior it covers, such as producer delivery and idempotence, consumer groups and offsets, transaction visibility, fetch continuity, metadata and coordinator discovery, and client recovery across broker changes. Each group is a namespace of the scenario identifier, so the grouping is derived from the runtime catalogue and cannot drift from it. Within a group, read the one-line purpose, then open the entry for the exact revision: it shows the parameters, the workload contract and the capabilities it requires.

Definitions do not yet carry structured preconditions, expected behavior or limitations; that is tracked in [#441](https://github.com/goodlabs-studio/kestrel-kafka/issues/441). Until then, read the bound definition for what it asserts.

## Which experiment should I use?

The table is **illustrative**: four of the available definitions, chosen to show how their distinctions read. It is not the complete catalogue. Discover the available definitions in the [generated scenario catalogue](../../generated/inventory/catalogue.md).

| Goal | Catalogue ID | Important distinction |
|---|---|---|
| Idempotent retry after applied Produce response loss | `produce.after-apply-response-loss-retry` | Revisions 5 to 8 judge the readback the workload reports; revision 8 also checks intermediate and final record truth |
| Committed vs aborted record visibility | `transaction.commit-abort-record-visibility` | Final visibility, not concurrent transaction atomicity |
| Retry an ambiguous offset commit | `consumer.offset-commit-after-apply-timeout` | Explicit timeout and retry; revision 2 adds a quiescent coordinator move, not a group rebalance |
| Recover after leader movement | `produce.leader-move-retry` | Quiescent movement and subsequent traffic, not an in-flight broker roll |

Browse the [generated catalogue reference](../../generated/inventory/catalogue.md) (grouped by identifier namespace, with an index) for default revisions, parameters, actor actions or legacy phases, and requirements. Exact guarantees are defined in the [catalogue contract](../../design/remote-catalogue.md). The runtime catalogue is authoritative for available revisions and the derived capabilities. Discover it with the API map rather than copying a second list into your suite.

## What discovery does and does not tell you

Five different properties are easily confused:

| Property | Established by |
|---|---|
| A definition is **available** | It is present in the runtime catalogue. |
| A backend is **eligible** | It satisfies the definition's required capabilities. |
| A workload executor is **eligible** | It supports the operations the definition requires. |
| **Behavioral qualification** | Recorded execution evidence for the relevant configuration. |
| **Real-Kafka conformance** | Separately recorded comparisons against Apache Kafka, kept in the [fidelity catalogue](../../conformance/fidelity-catalogue.tsv). |

A definition being discoverable establishes none of the latter four properties automatically. Check required capabilities against the [backend capability matrix](../../generated/inventory/capabilities.md) and validate the bound definition against your selected executor and target before provisioning. For caller-owned workloads, inspect the required operations in the definition.

## Discover, bind and run from Java

The first test discovers a revision and binds its parameters. Instantiation is read-only and provisions nothing.

```java title="PackagedCatalogueTest.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedCatalogueTest.java:catalogue-bind"
```

Running a revision with your own implementation is the next step ([the consumer workflows](consumer-workflows.md#test-your-own-implementation)). A legacy-phase definition such as `produce.after-apply-response-loss-retry` revision 8 declares ordered phases and their checkpoints (`entry.phases()`); KESTREL walks them, so the code you supply is a `PhaseExecutor` that performs an operation with your client and reads back, and holds no checkpoint name, record value or readback position:

```java title="BindOwnImplementationWorkflowTest.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/workflows/BindOwnImplementationWorkflowTest.java:bind-phases"
```

```java title="OrderPublisherPhases.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/workflows/OrderPublisherPhases.java:phase-executor"
```

When your code must own the control lane instead (arrive at each checkpoint and wait for the resume yourself), the run's bounded waits (`awaitEndpoints`, `arriveAndAwaitResume`) are the whole of the duty; see [external integration](external-harness.md). The table below is that lane's protocol for revision 8:

| Phase of the definition | What your harness does |
|---|---|
| endpoints | `awaitEndpoints`, then start the client on the bootstrap servers it returns. |
| `ready` | Arrive at `ready` **before** the first Produce, and wait for the resume (`arriveAndAwaitResume`). |
| `baseline` | Send the first record, wait for its acknowledgement, arrive at `baseline`; wait for the resume. |
| `retried` | Send the second record (the fault applies to this Produce and the idempotent producer retries it), wait for its acknowledgement, arrive at `retried`; wait for the resume. |
| final | Send the third record, read all three records back through your client, then complete the run with the readbacks you observed (`ExternalRun.Legacy.readback(...)`). Use `ExternalRun.Bare` only for a definition that declares no readback. |

The phase executor above reads the records back through its own consumer when KESTREL asks it to, after the second and third sends, and the engine reports both. On the external lane, where you own the order, sending records out of phase order is a common mistake; see [troubleshooting](../troubleshooting.md#the-harness-is-out-of-phase-order).

??? example "Complete file: BindOwnImplementationWorkflowTest.java"

    ```java title="BindOwnImplementationWorkflowTest.java (complete file)"
    --8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/workflows/BindOwnImplementationWorkflowTest.java"
    ```

## Bind a definition with generated RPCs

The second test in `imperative_test.go` (complete file in [external integration](external-harness.md)) binds a non-default topic and prefix to revision 8. This is executable discovery and binding, not scenario execution.

```go
--8<-- "kestrel-tests/remote-go/quickstart/imperative_test.go:catalogue-bind"
```

```sh
go test ./quickstart -run '^TestQuickstartCatalogue_BindDefinition$' -count=1 -v
```

The returned definition goes into `CreateRun` with your execution target. The returned legacy phases or typed actor plan determine which operations the caller must perform; do not substitute a one-shot producer for the multi-phase workload. The [portable example](../recipes/portable-scenarios.md) demonstrates the execution and checkpoint protocol independently of catalogue binding.

## Satisfy the workload contract

A catalogue entry defines both the experiment and its workload contract. Inspect the typed actors, ordered actions, inputs, checkpoints and receipt requirements, or the legacy phases when no actor plan is declared. For typed plans, use the [managed Java actor API](managed-actors.md) with a supporting executor or the explicit external workload binding. A consumer must report actual observations at the declared action boundaries, not reconstruct them from expected values or final snapshots. For example, the applied-Produce catalogue scenario uses a single idempotent producer with acknowledged sequential sends, then pauses at the declared checkpoints; do not replace it with a new producer on every phase. Wait for each resume grant before sending the next traffic. Carry out any required readback through the SUT and fail the outer test if it differs, even if the engine verdict is `Passed`.

A backend may refuse the entry's capabilities; native qualification does not establish portability or fidelity across all Kafka versions. If your behavior is not in the catalogue, compose a [portable definition](../recipes/portable-scenarios.md), or write a Java-native scenario with your own assertions. A new server-side primitive is an API change, not a consumer plugin.
