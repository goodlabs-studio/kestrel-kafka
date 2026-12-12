---
description: Author and execute reusable Kafka experiments with KESTREL scenario definitions, workloads and evidence assertions.
---

# Write and execute scenarios

Use scenario execution when KESTREL should own the cluster, coordinate declared steps and judge reusable assertions. A definition is data until it is run. The runner is the same semantic engine whether the definition originates in Java, a portable remote message or the catalogue.

## From a behavior to a definition

Given a one-partition topic and a producer that can retry, when the first Produce fails before apply, then the selected fault must occur, traffic must continue and all expected sends must be acknowledged. Choose a cluster, a request rule, a separate observation, explicit workload activation and completion, and assertions that distinguish success from failure.

```java
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:scenario-recovers"
```

Read this in order: select the request; define the phase/action; construct the scenario with its topology, declared capabilities, steps, assertions and deadline. `PrepareObservation` has no fault effect. The runner validates dependencies and derives requirements from steps and assertions. A later witness/assertion needs an unambiguous prior witness capture. Supply the actual application through a workload driver (or an external remote workload), not through the definition.

## Compose and execute

Use the [Java quickstart](../getting-started/java.md) for the complete test and JUnit mapping. For standalone Java orchestration, use `Kestrel.builder()` and `Kestrel.scenarios()` with a portable definition, execution target and the appropriate workload binding. Use `ScenarioBuilder` to author definitions, [managed actor execution](managed-actors.md) (a `managed` request) when a registered executor supports the declared actor plan, or `startExternal` when the caller must drive clients and interventions explicitly. For remote execution, validate the definition and create a run against a separate execution target; wait for workload publication/activation, drive the workload and send its completion report. The [portable recipe](../recipes/portable-scenarios.md) shows this entire flow with typed parameters, reusable fragments and explicit resume. Use [synchronization](../concepts/synchronization.md) before adding parallel branches or interventions between traffic phases.

For a Java-native experiment, use `ScenarioBuilder.buildNative(reportType)`, a typed `Workload<R>` and `NativeAssertion<R>` with the facade’s `scenarios().start(ExecutionRequest.of(definition).on(target).workload(workload))` or `run(...)`. In a JUnit test, `@KestrelTest` injects the facade and `Scenarios` (the outcome policy over it); the quickstart shows the native definition and `Workload` pair run that way.

`scenarios().preflight(request)` judges the whole request without provisioning anything and reports the definition (semantic structure),
the binding (for example an external binding that does not match the definition), the executor (a managed or supplied executor and the
plan it must perform) and the target, each as established, refused or undeterminable; a refusal is the outcome a start would end with. None of these
checks establishes that an actual backend session will support or pass the experiment. The runner negotiates backend capabilities and judges retained evidence.

Do not hide a missing capability or unsupported definition in a helper. A run that fails validation is not a test of the application. A run that passes checks only its declared assertions: business obligations that no assertion declares remain with your harness (a readback a catalogue definition declares is judged). See [outcomes](../concepts/outcomes.md) and [catalogue consumption](catalogue.md).
