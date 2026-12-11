# The four consumer workflows

Choose a workflow according to what you want to reuse and which code you need to exercise. The excerpts below use the public `Kestrel` facade and come from repository acceptance tests against kfake; they are not standalone packaged examples. KESTREL owns the generic Kafka verdict and the experiment's sequence, while your implementation owns its own operations and application-specific assertions.

Java and the remote API express the same semantics. The remote equivalents are `Catalogue.ListScenarioDescriptors` and `InstantiateScenario`, `Scenarios.PreflightRun` and `CreateManagedRun`, `Scenarios.ComposeScenario`, and `CreateRun` with `SignalRun` for a consumer-owned client (see [the remote mapping](../../design/java-remote-mapping.md)). A Go consumer runs the same workflows in `consumer_workflow_test.go` and `managed_test.go`. **Binding your own implementation is Java only today** (the sections below): a remote consumer's own client runs on the external lane (`CreateRun` with `SignalRun`) until the host-driven binding session of #525 slice S7b exists, and that is a stated gap, not an equivalence.

## Reuse a catalogue scenario through a managed adapter

Discover an exact revision, bind it, preflight the complete plan against an installed provider, and run it. A provider is registered explicitly (`Kestrel.builder().actorExecutor(...)`, or `KestrelHost.start(options, providers)`); nothing is discovered, selected or loaded implicitly. A plan the provider cannot execute is `Unsupported` at `PREFLIGHT`, before any cluster exists. The optional Kafka adapter is a source module, not a published artifact.

```java
--8<-- "kestrel-tests/kfake-backend/src/test/java/studio/goodlabs/kafka/kestrel/tests/kfake/ManagedReuseWorkflowTest.java:reuse"
```

## Test your own implementation

Your own client or application is the system under test. You give KESTREL the operations your implementation performs, and the product interventions it can perform; KESTREL runs the experiment. It invokes the operations you declared in the order the experiment declares, handing each one its inputs and nothing the experiment expects, stops at each pause, applies the fault, takes its own witnesses, admits what you report you actually observed and judges the Kafka obligations. You write no endpoint wait, no pause loop, no completion signal and no assertion about Kafka, and your code holds no catalogue identity, pause name, record value or readback position. The application below is a small publisher; the defect of the defective variant is that it neither retries nor reports its failure.

```java
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/workflows/OrderPublisher.java:system-under-test"
```

The binding is the one thing you write: an `OperationBinding` that declares the operations and interventions it performs (`capabilities()`), performs each one when KESTREL invokes it (`Session.execute`) and reports what it actually observed (`Session.reports`). It is the same contract the managed Kafka executor implements; the only difference is who wrote it.

```java
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/workflows/OrderPublisherBinding.java:product-binding"
```

Running an experiment with it is one request. The experiment is chosen by the request, and the same binding runs every experiment whose operations it declares:

```java
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/workflows/BindOwnImplementationWorkflowTest.java:bind-implementation"
```

The defective publisher is judged `Failed` by the engine's retry-identity and state witnesses even though the binding reports everything it did. What the binding reports is a claim: it is admitted against the plan and never substitutes for the broker's own evidence.

**What KESTREL does with a binding that goes wrong.** None of these is a pass, and none of them is told what the experiment expects.

| The binding | Outcome | Where |
|---|---|---|
| does not declare an operation the experiment needs, an intervention it is asked to perform, or a plan whose operations have no inputs-only form yet | `Unsupported` at `PREFLIGHT`, naming the actions, with a structured diagnostic (`executor.unsupported`, `executor.interventions-unsupported`, `executor.intervention-unsupported`, `executor.no-inputs-only-form`); no backend or client is created | `scenarios().preflight(request)` and every start |
| has no choice bound for a checkpoint the experiment declares, or binds one it does not | `Invalid` (`binding.interventions-mismatch`) | preflight |
| returns no receipt for an observation the plan requires, or one attributed to another action | `Invalid`: an omitted or inadmissible consumer observation is never an infrastructure error and never a pass | at completion |
| reports an observation that contradicts what the broker recorded | `Failed` on KESTREL's own witnesses | at judgment |
| throws, or does not perform an intervention it was asked to | `InfrastructureError` naming the cause (an intervention that returns no receipt is `Invalid`); the run does not resume past the pause | at the failure |
| hangs | bounded by the run's deadline and its cleanup bound; never a pass | at the deadline |

A plan that awaits an external barrier is never bindable, whoever the binding is: no action of a plan signals a barrier, so a binding could signal one only by knowing the recipe. Run such a plan on the external lane.

## Product interventions

An experiment can ask the product to do something at a pause (restart a service, flush a cache). You derive the experiment that declares the pause as an intervention checkpoint, bind the product action your binding performs to it, and KESTREL invokes that action exactly once, at the pause, with the run's stable identity, so the product side can be idempotent. It records the receipt (`RunEvent.InterventionRecorded`), and the receipt must equal the action you bound. KESTREL never retries an intervention and does not claim exactly-once external effects.

```java
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/workflows/InterveneWorkflowTest.java:intervene"
```

The receipt is a claim, never proof of the product's effect. The effect is judged where you declared it: by a KESTREL witness taken at the pause (here, that the record sent before the pause is durable), and by whatever the product verifies about itself inside the intervention. The generic Kafka verdict and the product verdict stay separate: the run must be `Passed`, and your own checks hold as well. An intervention that fails ends the run `InfrastructureError`, one that is not performed is `Invalid`, and neither ever resumes the pause.

## Legacy phase recipes

A retained catalogue revision whose workload is an ordered list of phases (not a typed plan) runs through a `PhaseExecutor`, a Java-only bridge. KESTREL walks the phases; the executor performs the operation of each and reads back, and it holds no pause name and no readback position. The remote API has no counterpart: a remote request for a phase recipe is refused at preflight, and such a recipe is migrated to a typed plan, which both the Java and the remote binding run (the bridge is removed after the last phase recipe has a qualified typed successor).

```java
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/workflows/OrderPublisherPhases.java:phase-executor"
```

```java
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/workflows/BindOwnImplementationWorkflowTest.java:bind-phases"
```

## Own the control lane (advanced)

When your code must own the sequence (a product loop KESTREL cannot invoke operation by operation, or an experiment that drives the lane by hand) use `startExternal` and the run's bounded waits; see [external integration](external-harness.md). It remains supported and is documented as the advanced path, not as the way to test an implementation.

**Measured, before and after (#525 S7).** The binding itself is 98 lines (the consumer's operations, receipts and readback client; see the design's [measured table](../../design/consumer-api-consolidation.md#143-measured-after-s7-java-operation-binding) for where a target was not met). The baseline is the external-lane test of an implementation (`driveLostResponse`, `awaitState`, `pause`); the counting rule is in [the design](../../design/consumer-api-consolidation.md#142-baseline-measured-on-commit-8c83b0ea-and-targets).

| | Consumer-owned orchestration | Abstractions named by the test | Lifecycle duties | Kafka assertions outside KESTREL | Recipe-specific knowledge in the binding |
|---|---|---|---|---|---|
| Before: control lane, typed plan | 35 lines | 8 | 6 | 1 | 5 constants |
| After: operation binding | 0 lines of lane code (4 to bind the entry, build the request, run and assert) | 5 | 2 | 0 | 0 in the binding (checked by `OperationBindingWorkflowTest`), 1 in the test (which experiment) |

## Author an experiment with stable action ids

A typed plan names its actions. Write the name once, keep the reference `PlanBuilder.add` returns, and hand it to every later action and
assertion that refers to the action: a reference never says where the action is, so adding an action later cannot re-point it, a
reference to an action of the wrong kind is refused when the plan is built, and the same definition means the same thing to Java and to a
remote client (the id form of the wire carries the names).

```java
--8<-- "kestrel-tests/kfake-backend/src/test/java/studio/goodlabs/kafka/kestrel/tests/kfake/AuthoredPlanWorkflowTest.java:author-ids"
```

The `epochProbe` sequence is added twice with different parameters (`old` and `new`), each in its own scope, and the oracle holds the two references it returned. The line that adds `warm-up` shows the edit this is for: it moves every later action one place and leaves every reference where it was.

Before this, the same plan identified an action by its position, an assertion held that number, and inserting one action silently pointed
the assertion at another. The catalogue revisions that were authored that way keep their positions as frozen `#<n>` ids, so their digests do
not change.

## Compose with your own checks, and change an experiment deliberately

An experiment has obligations (what it asserts) and an execution contract (what it does to the cluster and to its clients, and when). Composition keeps them apart, and
says which promise it makes.

**An additive extension** keeps both. It adds assertions about evidence the experiment already collects, and, only where the experiment's author has declared an
insertion slot, steps at a named pause or actions at a named anchor. Base steps, assertions and actor action ids are preserved, the extension's assertions are conjunctive with
the base's, and the output records the digest of the base it was made from. A missing, ambiguous or nested anchor is refused atomically.

```java
--8<-- "kestrel-tests/kfake-backend/src/test/java/studio/goodlabs/kafka/kestrel/tests/kfake/ConsumerWorkflowsTest.java:consumer-extension"
```

```java
--8<-- "kestrel-tests/kfake-backend/src/test/java/studio/goodlabs/kafka/kestrel/tests/kfake/ConsumerWorkflowsTest.java:compose"
```

**Why an insertion needs a slot.** A read does not change the log, offsets, membership or topology, and it can still change the experiment: it can consume a fault that
fires on the second matching request, change the request counts and order that the assertions measure, advance a client's state, sit inside a recovery or absence window,
or add a connection to attribute. A wait changes timing, which is what absence evidence measures. So the effect of an action is only a first filter, and an insertion is
accepted only when its interference footprint (the API keys it may send, the topics and partitions it touches, whether it uses an existing client, opens a connection or
consumes time) is empty or covered by a slot that the experiment's author declared at that anchor. A slot is a contract its author states and an executable fixture
exercises. It is not a proof that an arbitrary implementation, product code or timing cannot interfere, and KESTREL builds no interference analyser. No catalogue revision
declares a slot today; the author of a revision does, in a new revision of their own:

```java
--8<-- "kestrel-tests/kfake-backend/src/test/java/studio/goodlabs/kafka/kestrel/tests/kfake/ComposeWorkflowTest.java:compose-slot"
```

The reusable fragment is the ordinary Java function that builds an insertion, used here twice with different parameters (each use has its own identity and its own evidence reference):

```java
--8<-- "kestrel-tests/kfake-backend/src/test/java/studio/goodlabs/kafka/kestrel/tests/kfake/ComposeWorkflowTest.java:compose-fragment"
```

A read inserted where no slot covers it is refused even though it is read-only, with "cannot be established as experiment-neutral for this definition; use a derived definition".

**A derived definition** is the way to change what the experiment does: an effectful action, a fault, a product intervention, an extra witness or wait. It is a new experiment with
recorded lineage and no inherited promise: it must be renamed, it judges only the base assertions you restate, it inherits no slot, and it is never presented as the original exact
definition or catalogue revision.

```java
--8<-- "kestrel-tests/kfake-backend/src/test/java/studio/goodlabs/kafka/kestrel/tests/kfake/ConsumerWorkflowsTest.java:derive"
```

`declareIntervention` (a product intervention at an existing actor checkpoint) is only available to a derivation: the binding's receipt is a claim, not proof that the intended effect
occurred, and KESTREL cannot show that what the product does there leaves the experiment unchanged.

Remotely, `ComposeScenario` takes either an `extension` or a `derive` and returns a new concrete definition (new name, no catalogue revision, no recipe identity) whose `lineage`
holds the digest of the base it was made from, so the Java and the remote composition of the same inputs have the same definition and the same digest. Stated capability
requirements, variants, premises, compatibility requirements and a declared client are all carried (`stated_capability_ids` needs the `scenario.stated-requirements.v1` feature);
a definition the encoding cannot carry losslessly is refused, never approximated. Inserted actions need `scenario.insertion-slots.v1` and a derivation `scenario.derivation.v1`,
which the request lists.

## Author a new experiment

Use the existing domain types: a typed fragment for repeated steps, witnesses, and independent oracles. Validate before executing; an invalid definition, or one needing a capability the target does not advertise, is refused before anything is provisioned and names what is missing.

```java
--8<-- "kestrel-tests/kfake-backend/src/test/java/studio/goodlabs/kafka/kestrel/tests/kfake/ConsumerWorkflowsTest.java:author-experiment"
```

```java
--8<-- "kestrel-tests/kfake-backend/src/test/java/studio/goodlabs/kafka/kestrel/tests/kfake/ConsumerWorkflowsTest.java:author-and-run"
```

## What these examples do not establish

They run against kfake in this repository. They are not a claim of real-Kafka conformance, of qualification of the whole catalogue, or of a published distribution of the optional Kafka adapter.
