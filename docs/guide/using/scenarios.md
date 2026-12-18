---
description: Author and execute reusable Kafka experiments with KESTREL scenario definitions, workloads and evidence assertions.
---

# Write and execute scenarios

Use scenario execution when KESTREL should own the cluster, coordinate declared steps and judge reusable assertions. A definition is data until it is run. The runner is the same semantic engine whether the definition originates in Java, a portable remote message or the catalogue.

## From a behavior to a definition

For reusable portable experiments, author operations and their expectations together with `PlanBuilder.operation(...).expecting(Expect...)`. The authoring layer compiles input-only requests and canonical assertions; the performer never receives the expected answer. Stable action handles can be used by further assertions without positional reference arithmetic. See [portable authoring](consumer-workflows.md#author-an-experiment-with-stable-action-ids) for executable examples, and use declared insertion slots or explicit derivation when adapting an existing definition.

The following native Java example illustrates the lower-level step model.

Given a one-partition topic and a producer that can retry, when the first Produce fails before apply, then the selected fault must occur, traffic must continue and all expected sends must be acknowledged. Choose a cluster, a request rule, a separate observation, explicit workload activation and completion, and assertions that distinguish success from failure.

```java
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:scenario-recovers"
```

Read this in order: select the request; define the phase/action; construct the scenario with its topology, declared capabilities, steps, assertions and deadline. `PrepareObservation` has no fault effect. The runner validates dependencies and derives requirements from steps and assertions. A later witness/assertion needs an unambiguous prior witness capture. Supply the actual application through a workload driver (or an external remote workload), not through the definition.

## Compose and execute

Use the [Java quickstart](../getting-started/java.md) for the complete test and JUnit mapping. For standalone Java orchestration, use `Kestrel.builder()` and `Kestrel.scenarios()` with a portable definition, execution target and the appropriate workload binding. Use `ScenarioBuilder` to author definitions, [managed actor execution](managed-actors.md) (a `managed` request) when a registered executor supports the declared actor plan, or `.operations(binding)` to bind your own implementation. Use `startExternal` when the caller must drive the workload sequence explicitly. For remote execution, preflight the definition and binding against a separate execution target, then use `CreateManagedRun`, `CreateBoundRun` or `CreateRun` for the selected lane. The [remote quickstart](../getting-started/remote.md) covers the first two; the [portable recipe](../recipes/portable-scenarios.md) shows the external flow with explicit resume. Use [synchronization](../concepts/synchronization.md) before adding parallel branches or interventions between traffic phases.

For a Java-native experiment, use `ScenarioBuilder.buildNative(reportType)`, a typed `Workload<R>` and `NativeAssertion<R>` with the facade’s `scenarios().start(ExecutionRequest.of(definition).on(target).workload(workload))` or `run(...)`. In a JUnit test, `@KestrelTest` injects the facade and `Scenarios` (the outcome policy over it); the quickstart shows the native definition and `Workload` pair run that way.

`scenarios().preflight(request)` judges the whole request without provisioning anything and reports the definition (semantic structure),
the binding (for example an external binding that does not match the definition), the executor (a managed or supplied executor and the
plan it must perform) and the target, each as established, refused or undeterminable. Use `canProceed()` or `isRefused()` to interpret
preflight; `refusalOutcome()` is present only when a start would produce a terminal scenario refusal. An unknown executor is refused but
starting it throws `NoSuchElementException` before a run exists. Structural preflight never establishes target support; use
`preflight(request, Preflight.Depth.TARGET)` for the backend’s static answer. Neither depth establishes that an actual backend session
will support or pass the experiment. The runner negotiates backend capabilities and judges retained evidence.

Do not hide a missing capability or unsupported definition in a helper. A run that fails validation is not a test of the application. A run that passes checks only its declared assertions: business obligations that no assertion declares remain with your harness (a readback a catalogue definition declares is judged). See [outcomes](../concepts/outcomes.md) and [catalogue consumption](catalogue.md).
