# Write and execute scenarios

Use scenario execution when KESTREL should own the cluster, coordinate declared steps and judge reusable assertions. A definition is data until it is run. The runner is the same semantic engine whether the definition originates in Java, a portable remote message or the catalogue.

## From a behavior to a definition

Given a one-partition topic and a producer that can retry, when the first Produce fails before apply, then the selected fault must occur, traffic must continue and all expected sends must be acknowledged. Choose a cluster, a request rule, a separate observation, explicit workload activation and completion, and assertions that distinguish success from failure.

```java
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:scenario-recovers"
```

Read this in order: select the request; define the phase/action; construct the scenario with its topology, declared capabilities, steps, assertions and deadline. `PrepareObservation` has no fault effect. The runner validates dependencies and derives requirements from steps and assertions. A later witness/assertion needs an unambiguous prior witness capture. Supply the actual application through a workload driver (or an external remote workload), not through the definition.

## Compose and execute

Use the [Java quickstart](../getting-started/java.md) for the complete test and JUnit mapping. For standalone Java orchestration, use `Kestrel.builder()` and `Kestrel.scenarios()` with a portable definition, execution target and the appropriate workload binding. The lower-level `KestrelBootstrap.executeScenarioOn` creates an `ExecuteScenario`. Use [managed actor execution](managed-actors.md) when the executor supports the declared actor plan, or `startExternal` when the caller must drive clients and interventions explicitly. For remote execution, validate the definition and create a run against a separate execution target; wait for workload publication/activation, drive the workload and send its completion report. The [portable recipe](../recipes/portable-scenarios.md) shows this entire flow with typed parameters, reusable fragments and explicit resume. Use [synchronization](../concepts/synchronization.md) before adding parallel branches or interventions between traffic phases.

For portable definitions, `validate` checks semantic structure, `validateBinding` checks an external binding,
and `validateActors` checks a managed executor and target. None of these checks establishes that an actual backend
session will support or pass the experiment. The runner negotiates backend capabilities and judges retained evidence.

Do not hide a missing capability or unsupported definition in a helper. A run that fails validation is not a test of the application. A run that passes checks only its declared assertions: additional business/readback obligations remain with your harness. See [outcomes](../concepts/outcomes.md) and [catalogue consumption](catalogue.md).
