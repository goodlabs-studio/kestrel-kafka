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

## Five independent choices

An experiment is described by five choices. They are independent, but not every combination is available: runtime admission and capability negotiation decide what can run, and [capabilities](capabilities.md) says how to check.

| Choice | Options |
|---|---|
| **Consumer objective** | Reuse a catalogue experiment, test your own implementation, compose an experiment with your own checks, or author a new one. |
| **Orchestration ownership** | KESTREL-managed (scenario execution) or consumer-managed ([imperative cluster control](../using/imperative.md), for a harness that already owns orchestration). |
| **Workload execution** | Managed (installed executor), consumer-bound (your implementation invoked by the engine), external (you drive the workload), or a supplied native Java workload for a Java-authored scenario. |
| **Control interface** | The Java `Kestrel` facade, or the versioned remote API (`kestrel.remote.v1`). |
| **Execution target** | kfake (the packaged simulator) or real Apache Kafka. |

Orchestration ownership is not workload execution: KESTREL can orchestrate a run whose workload you drive, and your harness can own orchestration while KESTREL only provides the cluster. The control interface carries control, never Kafka traffic: the system under test always talks native Kafka to the cluster.

## The life of an experiment

1. **Select or author** a behavioral specification: a catalogue revision, or one you compose or write.
2. **Bind** its parameters, execution target, workload binding and policy in an execution request. The definition and request own no live resources; a run owns execution and a result records its terminal outcome.
3. **Establish eligibility.** Admission checks the definition, the target's advertised capabilities and the workload requirements. A refusal is reported as `Unsupported`, `Inapplicable` or `Invalid`, never as a pass and never by silently weakening the experiment.
4. **Execute.** KESTREL coordinates the workload and interventions: faults, mutations, checkpoints.
5. **Evaluate** the outcome against the recorded evidence.
6. **Release** everything the run owns, whatever the outcome.

![Protocol observations, workload reports and independent witnesses are judged together by the assertions to give an outcome; only Passed is success.](../../assets/evidence-to-verdict.svg)

Three kinds of evidence meet at the verdict and are never confused: what the backend recorded, what your client reports, and what the backend's own state says. See [evidence](evidence.md) and [outcomes](outcomes.md).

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
executes a declared plan with an `OperationBinding`, either the managed executor that ships with KESTREL or your own implementation, which
performs the operations KESTREL invokes and the product interventions you bind; the Java external API and remote workload signals let a caller
own the control lane instead, at explicit boundaries. A supplied native workload is also supported
for Java-authored scenarios. These are access modes over one runner, not separate engines.
See [managed actor execution](../using/managed-actors.md) and [scenario execution](../using/scenarios.md).

## Find your Java entry point

Create an environment with `Kestrel.builder()`, set a default `ExecutionTarget` if useful, and close the environment when finished. Three accessors cover the everyday workflows:

| Accessor | Purpose |
|---|---|
| `clusters()` | Open and control an isolated cluster directly. |
| `catalogue()` | Discover descriptors, describe a revision and instantiate a definition with parameters. |
| `scenarios()` | Inspect requirements, compose definitions, preflight an `ExecutionRequest` and start runs. |

An execution is one value, an `ExecutionRequest`: definition, target, binding and a `RunPolicy` (evidence retention and cleanup bound). Build it with `ExecutionRequest.of(...)`, `on(target)` and a binding (`unbound`, `managed`, `operations`, `external` or a native `workload`); `scenarios().preflight(request)` reports, without provisioning anything, which part of it is refused. Close owned handles and await their outcomes; use `ScenarioBuilder` for new definitions. See the [Java API map](../../reference/java-api.md) for exact signatures and the [four workflows](../using/consumer-workflows.md) for executable examples.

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
