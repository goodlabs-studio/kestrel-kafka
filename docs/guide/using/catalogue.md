---
description: Discover, instantiate and execute reusable Kafka behavioral scenarios with Java or the remote control API.
---

# Use the scenario catalogue

The catalogue provides reusable, immutable revisions of Kafka behavioral and resilience experiments (a superseded revision can be retired before 1.0; a request for a retired revision fails as an unknown revision, see the [revision lifecycle](../../design/remote-catalogue.md#catalogue-revision-lifecycle)), covering normal behavior as well as failures. Each versioned, executable behavioral specification is a *catalogue scenario* (or *catalogue definition*). The catalogue is a source of definitions and workload contracts, not a server-side registry for your own code or a separate runner. Use it to avoid reinventing standard fault selection and evidence assertions.

In Java, use the public `Kestrel` facade: `kestrel.catalogue()` discovers descriptors and instantiates exact revisions.

!!! note "Execution with a matching pin"
    Discover and instantiate exact catalogue revisions on either surface. With the optional `kestrel-kafka-actors` artifact installed, KESTREL can perform supported operations in a **managed** run. To test your own implementation, use a **consumer-bound** run ([Java](consumer-workflows.md#test-your-own-implementation) or [remote](../getting-started/remote.md#bind-your-own-implementation)). The **external** lane remains available when you must own the workload sequence. Every registered recipe uses a typed actor plan; superseded phase revisions are retired, not translated. The [generated catalogue](../../generated/inventory/catalogue.md) lists available definitions and their requirements, not a support matrix. Preflight the complete execution request to determine eligibility; only actual passing execution qualifies the relevant configuration. Use a pin of this source revision, not an older release that lacks these capabilities.

Use the catalogue broadly to test your implementation, rather than selecting only a few cases because of broker startup or timer costs. Share infrastructure, preserve the selected definition's timing and evidence obligations, and record effective client configuration; see [running many scenarios efficiently](efficient-hosts.md). A successful catalogue run establishes the declared obligations for that run, not general Kafka conformance or your product's additional requirements.

## Select, bind, run, verify

| Stage | Java | Remote |
|---|---|---|
| Discover revisions | `kestrel.catalogue().descriptors()` | `Catalogue.ListScenarioDescriptors` |
| Inspect a revision descriptor | `kestrel.catalogue().describe(reference)` | `Catalogue.DescribeScenarioDescriptor` |
| Bind inputs | `kestrel.catalogue().instantiate(reference, Arguments.of("topic", "orders"))` | `Catalogue.InstantiateScenario` (no arguments takes every default) |
| Inspect | `PortableScenario` and its typed actor plan | Definition, digest, required feature IDs, backend capabilities and workload contract |
| Preflight | `kestrel.scenarios().preflight(request)` | `Scenarios.PreflightRun` |
| Execute managed | `scenarios().start(ExecutionRequest.of(entry).on(target).managed(executorRef))` | `Scenarios.CreateManagedRun` |
| Execute consumer-bound | `scenarios().start(ExecutionRequest.of(entry).on(target).operations(binding))` | `Scenarios.CreateBoundRun`, `OpenBindingSession` |
| Execute external (advanced) | `scenarios().startExternal(ExecutionRequest.of(entry).on(target).external(binding))` | `Scenarios.CreateRun`, `SignalRun` |
| Verify | Engine verdict and workload obligations | Terminal outcome, typed evidence, provenance and external checks |

Instantiation is read-only and provisions nothing. Choose an exact revision rather than implicitly choosing the latest. Bind arguments through instantiation: editing only the arguments field of a materialized definition does not change the concrete topology, rules or assertions. Keep the revision, definition digest and inputs in test results. The canonical definition digest covers the materialized definition, including its workload contract and assertions. Keep the selected execution target, binding and applicable provider/backend versions with the run provenance.

## Find an experiment by what it establishes

The [generated catalogue reference](../../generated/inventory/catalogue.md) groups every definition by the behavior it covers, such as producer delivery and idempotence, consumer groups and offsets, transaction visibility, fetch continuity, metadata and coordinator discovery, and client recovery across broker changes. Each group is a namespace of the scenario identifier, so the grouping is derived from the runtime catalogue and cannot drift from it. Within a group, read the one-line purpose, then open the entry for the exact revision: it shows the parameters, the workload contract and the capabilities it requires.

Read the bound definition for its actual premises, operation inputs and assertions; a human-readable purpose is not a complete behavioral specification. Descriptors also expose author-declared insertion slots, where present. See [composition](consumer-workflows.md#compose-with-your-own-checks-and-change-an-experiment-deliberately).

## Which experiment should I use?

The table is **illustrative**: four of the available definitions, chosen to show how their distinctions read. It is not the complete catalogue. Discover the available definitions in the [generated scenario catalogue](../../generated/inventory/catalogue.md).

| Goal | Catalogue ID | Important distinction |
|---|---|---|
| Idempotent retry after applied Produce response loss | `produce.after-apply-response-loss-retry` | Revision 11 judges the readback the workload reports and what each send did (a send required to be acknowledged that the client saw fail is Failed), and checks intermediate and final record truth; earlier revisions are retired |
| Committed vs aborted record visibility | `transaction.commit-abort-record-visibility` | Final visibility, not concurrent transaction atomicity |
| Retry an ambiguous offset commit | `consumer.offset-commit-after-apply-timeout` | Explicit timeout and retry; revision 6 adds a quiescent coordinator move, not a group rebalance |
| Recover after leader movement | `produce.leader-move-retry` | Quiescent movement and subsequent traffic, not an in-flight broker roll |

Browse the [generated catalogue reference](../../generated/inventory/catalogue.md) (grouped by identifier namespace, with an index) for default revisions, parameters, actor actions, and requirements. Exact guarantees are defined in the [catalogue contract](../../design/remote-catalogue.md). The runtime catalogue is authoritative for available revisions and the derived capabilities. Discover it with the API map rather than copying a second list into your suite.

## What discovery does and does not tell you

Keep these different evidence claims separate:

| Property | Established by |
|---|---|
| A definition is **available** | It is present in the runtime catalogue. |
| A backend is **eligible** | It satisfies the definition's required capabilities. |
| A workload executor is **eligible** | It supports the operations the definition requires. |
| **Source verification** | Passing operation-level contract tests for all operation kinds required by an admitted managed plan. |
| **Behavioral qualification** | Recorded execution evidence for the relevant configuration; artifact qualification runs against the verified pin. |
| **Real-Kafka conformance** | Separately recorded comparisons against Apache Kafka, kept in the [fidelity catalogue](../../conformance/fidelity-catalogue.tsv). |

A definition being discoverable establishes none of the other properties automatically. Check required capabilities against the [backend capability matrix](../../generated/inventory/capabilities.md) and validate the bound definition against your selected executor and target before provisioning. For caller-owned workloads, inspect the required operations in the definition. The generated [qualification reports and regression gate](managed-actors.md#the-qualification-report-and-the-regression-gate) record revision-specific evidence separately from the catalogue inventory.

## Discover, bind and run from Java

The first test discovers a revision and binds its parameters. Instantiation is read-only and provisions nothing.

```java title="PackagedCatalogueTest.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedCatalogueTest.java:catalogue-bind"
```

To execute without workload code, follow the [managed catalogue example](../getting-started/java.md). Running a revision with your own implementation is another option ([the consumer workflows](consumer-workflows.md#test-your-own-implementation)). Every registered recipe is a typed actor plan: KESTREL invokes the operations of the plan with your client and judges what you report, so the code you supply is an `OperationBinding` that performs an operation and reads back, and holds no checkpoint name, record value or readback position:

```java title="BindOwnImplementationWorkflowTest.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/workflows/BindOwnImplementationWorkflowTest.java:bind-recipe"
```

When your code must own the control lane instead (arrive at each checkpoint and wait for the resume yourself), use the run's bounded waits (`awaitEndpoints`, `arriveAndAwaitResume`) and submit the required actual observations; see [external integration](external-harness.md).

On the external lane, where you own the order, sending records out of phase order is a common mistake; see [troubleshooting](../troubleshooting.md#the-harness-is-out-of-phase-order).

??? example "Complete file: BindOwnImplementationWorkflowTest.java"

    ```java title="BindOwnImplementationWorkflowTest.java (complete file)"
    --8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/workflows/BindOwnImplementationWorkflowTest.java"
    ```

## Bind a definition with generated RPCs

The second test in `imperative_test.go` (complete file in [external integration](external-harness.md)) binds a non-default topic and prefix to revision 11. This is executable discovery and binding, not scenario execution.

```go
--8<-- "kestrel-tests/remote-go/quickstart/imperative_test.go:catalogue-bind"
```

```sh
go test ./quickstart -run '^TestQuickstartCatalogue_BindDefinition$' -count=1 -v
```

Preflight the returned definition with your chosen target and workload binding. Use `CreateManagedRun` for an installed executor or `CreateBoundRun` with `OpenBindingSession` for your own implementation; the [remote quickstart](../getting-started/remote.md) demonstrates both. Use `CreateRun` only for a workload you drive externally (or a definition with no workload). The [portable example](../recipes/portable-scenarios.md) demonstrates that advanced checkpoint protocol.

## Satisfy the workload contract

A catalogue entry defines both the experiment and its workload contract. Inspect its typed actors, ordered actions, inputs, checkpoints and receipt requirements. Use a [managed executor](managed-actors.md) or a [consumer binding](consumer-workflows.md#test-your-own-implementation) that can faithfully perform those operations. The engine invokes the operations in order; the performer reports actual observations, never values reconstructed from expectations. In an external workload the caller must also honour the declared sequence, checkpoint arrivals and explicit resume grants.

KESTREL judges required client readback and the other declared behavioral obligations, on both Java and remote surfaces. Missing required receipts are `Invalid`; an honest wrong observation is `Failed` when it contradicts the expectation. Independent witnesses do not substitute for required client observations, and a client claim does not establish independent broker state. Keep any product-specific obligations outside the generic verdict.

A backend may refuse the entry's capabilities; native qualification does not establish portability or fidelity across all Kafka versions. If your behavior is not in the catalogue, compose a [portable definition](../recipes/portable-scenarios.md), or write a Java-native scenario with your own assertions. A new server-side primitive is an API change, not a consumer plugin.
