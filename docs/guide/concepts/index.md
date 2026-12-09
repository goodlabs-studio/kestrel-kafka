---
description: Choose imperative Kafka cluster control or runner-owned scenarios, and learn the KESTREL workload, fault, evidence and lifecycle model.
---

# The KESTREL programming model

KESTREL is a framework for controlled Kafka resilience experiments. It separates **what the application does**, **what happens to its Kafka environment**, and **what the test can establish from evidence**. Learn this model once; it applies to Java, the remote API and the reusable scenario catalogue.

## Two planes, one experiment

```text
 Test harness / scenario runner
   | controls and judges                    | drives
   v                                        v
 KESTREL control plane                 System under test
   | faults, mutations, witnesses           | ordinary Kafka protocol
   v                                        v
               Isolated Kafka environment
               (kfake or real Apache Kafka)
```

Your application uses an ordinary Kafka client and the returned bootstrap endpoints. KESTREL controls the environment, not the application's implementation or its operating-system scheduler. A proxy can itself be the system under test; your harness is responsible for starting it, wiring its upstream and exercising its client-facing endpoint.

## Design an experiment before choosing methods

| Question | KESTREL concept | Example |
|---|---|---|
| What must be true initially? | Cluster specification and initial workload | Empty one-partition topic, one idempotent producer |
| What do I want to change? | Fault rule or cluster mutation | Lose the response to a Produce after it applies |
| When must the change happen? | Request phase, occurrence, observation, checkpoint or barrier | Arm before the first selected request |
| What must the application do? | Workload | Retry using the same producer identity |
| What facts establish the result? | Trace, state witness, workload report | Applied fault, correlated retry, exact records and acknowledged send |
| What makes the test pass? | Assertions and verdict | Every required fact holds on adequate evidence |

For example, a Given/When/Then test of a lost acknowledgement needs more than a successful send: it must establish that the fault happened *after* apply and that recovery did not create duplicate records. Start with the behavioral claim, select a stimulus, choose evidence that can distinguish recovery from a false pass, and then encode the test. See [lost acknowledgements](../recipes/lost-acknowledgement.md) and [evidence](evidence.md).

## Choose who owns orchestration

| | Imperative control | Scenario execution |
|---|---|---|
| Entry point | Java `kestrel.clusters().open(...)` / remote `Sessions` | Java `kestrel.scenarios()` or JUnit `Scenarios` / remote `Scenarios` |
| Cluster lifetime | Caller owns an open handle/session | Runner owns the cluster |
| Stimulus and sequencing | Caller invokes operations | Definition declares steps |
| Workload | Caller drives and synchronizes it | Runner coordinates a supplied or external workload |
| Evidence and verdict | Caller collects and judges | Runner evaluates declared assertions; caller checks external obligations |
| Best for | Existing harness, application-specific coordination | Repeatable, validated, reusable experiments |

The [catalogue](../using/catalogue.md) is a source of versioned scenario definitions, not a third execution engine. You may also author portable definitions yourself. The control transport does not dictate the orchestration model: both Java and the remote API support imperative and scenario workflows.

For runner-owned execution, choose the workload binding independently of the backend. The Java managed actor API
executes a declared plan with an `ActorExecutor`; the Java external API and remote workload signals let a caller
perform native operations and interventions at explicit boundaries. A supplied native workload is also supported
for Java-authored scenarios. These are access modes over one runner, not separate engines.
See [managed actor execution](../using/managed-actors.md) and [scenario execution](../using/scenarios.md).

## Find your Java entry point

Create an environment with `Kestrel.builder()`, set a default `ExecutionTarget` if useful, and close the environment when finished. Three accessors cover the everyday workflows:

| Accessor | Purpose |
|---|---|
| `clusters()` | Open and control an isolated cluster directly. |
| `catalogue()` | Discover descriptors, describe a revision and instantiate a definition with parameters. |
| `scenarios()` | Inspect requirements, compose definitions, validate bindings and start runs. |

Use `RunOptions` to select a target and evidence retention for a run. Close owned handles and await their outcomes; use `ScenarioBuilder` for new definitions. See the [Java API map](../../reference/java-api.md) for exact signatures and the [four workflows](../using/consumer-workflows.md) for executable examples.

## Learn the abstractions

| Concept | Question it answers |
|---|---|
| [Clusters and resources](cluster.md) | What is provisioned, and what is a session? |
| [Scenarios and workloads](scenarios.md) | How do I describe and compose a test? |
| [Fault rules](faults.md) | Which request is affected, and what does the intervention mean? |
| [Cluster mutations](mutations.md) | How do I change topology or configuration? |
| [Synchronization](synchronization.md) | How do I establish causal order without sleeps? |
| [Observations and evidence](evidence.md) | What does KESTREL know about the execution? |
| [Assertions and outcomes](outcomes.md) | What does a pass establish? |
| [Capabilities and fidelity](capabilities.md) | Can this experiment run on my target? |
| [Lifecycle and ownership](lifecycle.md) | Who is responsible for resources and cleanup? |

These explanations do not redefine the public contracts. Use the [API maps](../../reference/index.md) for signatures, and the [ADR index](../../adr/README.md) for accepted decisions and implementation status. KESTREL and the remote API remain experimental; a backend capability is not a claim of production Kafka fidelity.
