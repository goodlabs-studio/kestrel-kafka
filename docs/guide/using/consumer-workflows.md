# The four consumer workflows

Choose a workflow according to what you want to reuse and which code you need to exercise. The excerpts below use the public `Kestrel` facade and come from repository acceptance tests against kfake; they are not standalone packaged examples. KESTREL owns the generic Kafka verdict and the experiment's sequence, while your implementation owns its own operations and application-specific assertions.

Java and the remote API express the same semantics. The remote equivalents are `Catalogue.ListScenarioDescriptors` and `InstantiateScenario`, `Scenarios.PreflightRun` and `CreateManagedRun`, `Scenarios.ComposeScenario`, and `CreateBoundRun` with `OpenBindingSession` for a consumer-owned implementation (see [the remote mapping](../../design/java-remote-mapping.md)). A Go consumer runs the same workflows in `consumer_workflow_test.go` and `managed_test.go`. Binding your own implementation exists in both: Java binds an `OperationBinding` ([below](#test-your-own-implementation)), and a remote consumer registers its operations and serves a host-driven binding session ([below](#test-your-own-implementation-from-another-language)). A remote consumer's own client can still run on the external lane (`CreateRun` with `SignalRun`), the advanced mode in which the consumer owns the sequence.

## Reuse a catalogue scenario through a managed adapter

Discover an exact revision, bind it, preflight the complete plan against an installed provider, and run it. A provider is registered explicitly (`Kestrel.builder().actorExecutor(...)`, or `KestrelHost.start(options, providers)`); nothing is discovered, selected or loaded implicitly. A plan the provider cannot execute is `Unsupported` at `PREFLIGHT`, before any cluster exists. The optional `kestrel-kafka-actors` artifact is packaged in the distribution built from this source. See [managed actors](managed-actors.md) for provider installation and qualification. Match the artifact and documentation versions.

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
| does not declare an operation the experiment needs or an intervention it is asked to perform | `Unsupported` at `PREFLIGHT`, naming the actions, with a structured diagnostic (`executor.unsupported`, `executor.interventions-unsupported`, `executor.intervention-unsupported`); no backend or client is created | `scenarios().preflight(request)` and every start |
| has no choice bound for a checkpoint the experiment declares, or binds one it does not | `Invalid` (`binding.interventions-mismatch`) | preflight |
| returns no receipt for an observation the plan requires, or one attributed to another action | `Invalid`: an omitted or inadmissible consumer observation is never an infrastructure error and never a pass | at incremental receipt admission or completion |
| reports an observation that contradicts what the broker recorded | `Failed` on KESTREL's own witnesses | at judgment |
| throws, or does not perform an intervention it was asked to | `InfrastructureError` naming the cause (an intervention that returns no receipt is `Invalid`); the run does not resume past the pause | at the failure |
| hangs | bounded by the run's deadline and its cleanup bound; never a pass | at the deadline |

A plan that awaits an external barrier is never bindable, whoever the binding is: no action of a plan signals a barrier, so a binding could signal one only by knowing the recipe. Run such a plan on the external lane.

## Test your own implementation from another language

A consumer that is not on the JVM binds its implementation the same way, and the host does the orchestrating (#525 S7b, feature `scenario.binding-session.v1`). You register the operations your implementation can perform, create the run with `CreateBoundRun`, and serve one bidirectional stream, `OpenBindingSession`. The host owns the sequence, the pauses, the faults, the witnesses and the verdict; it invokes you **one operation at a time**, handing you the inputs of that operation (never what the experiment expects to observe, never the recipe, a checkpoint or the next action), and you answer with what you actually observed as a typed receipt. No code is transferred, and you send no completion: the verdict is `Run.outcome`. The consumer below is test code on the generated bindings and reusable session module (`kestrel-tests/remote-go/reference-binding` holds the product code): a small order publisher on an unmodified Kafka client that registers what it can do and holds no catalogue identity, pause name, record value or readback position (a test scans its source for them).

```go
--8<-- "kestrel-tests/remote-go/reference-binding/orderpublisher.go:binding-registration"
```

Running an experiment the host selects is a declaration, a preflight, a creation and serving the session; the same registration runs every experiment whose operations it declares:

```go
--8<-- "kestrel-tests/remote-go/workflows/workflow_bind_test.go:bind-remote"
```

`PreflightRun` accepts the same declaration (`remote_binding`) and is answered by the same admission as the Java `operations(binding, interventions...)` request: an operation you did not register is `Unsupported` at `PREFLIGHT` naming the actions, a choice that is not one of the definition's checkpoints is `Invalid`, and a definition with no typed actor plan (an untyped external workload) has no remote binding at all and is `Unsupported` at `PREFLIGHT` (run it on the external lane). Nothing is provisioned until your consumer has attached.

**The session is explicit, and it never repeats an effect that may have happened.** You journal each delivery before you acknowledge it and acknowledge it (`DeliveryAck`, which is not a receipt and never evidence) before you act. If the stream drops you reattach at a higher epoch, which fences the session before it, and say from your own journal where you stand. A delivery is redelivered only when the same process, which holds the journal, attests that it never acted on it; in every other case (a fresh process, a lost journal, an acknowledged delivery) the effect is unknown and the run ends `InfrastructureError`, never `Passed`, and the operation is never run again.

| What happens | Outcome | Where |
|---|---|---|
| the consumer never attaches within the host's attach bound | `InfrastructureError`, nothing provisioned | `binding never attached` |
| a receipt is missing where the plan requires one, or answers another action | `Invalid` | the receipt contract, as the Java binding's |
| a receipt contradicts what the broker recorded | `Failed` on KESTREL's own witnesses | at judgment |
| the consumer reports a failure of its own (`Failure`) | `InfrastructureError`, the consumer told to stop and release | at the failure |
| an invocation overruns the bound it was given (`deadline_millis`, relative) | `InfrastructureError`; the consumer is told to stop, and a receipt that arrives afterwards is recorded as late and never admitted | `binding exceeded bound` |
| the stream is lost and not reattached within the reattach bound | `InfrastructureError` | `binding lost` |
| the effect of an outstanding invocation cannot be known | `InfrastructureError`, never repeated | `unknown outcome` |
| `CancelRun` with an invocation outstanding | `Cancelled`; the consumer aborts and releases | |

**What a reusable consumer costs.** The numbers below separate what is written once and reused from what is written per experiment. For this experiment, the consumer writes seven lines of test-side orchestration and no recipe-specific binding code. The reusable binding infrastructure (the session loop, the journal, reconnect, cancel and cleanup) is hundreds of lines and is distributed: it is the Go module `bindingsession` that travels in the pinned distribution beside the generated bindings (`kestrel-remote-go-binding-session`, unpublished, version-aligned with the host; it is not a Go SDK and promises nothing beyond the protocol), and the isolated consumer acceptance builds the reference product on the copy the pin carries. What stays the consumer's is its product: its client, its operations and its receipts (`kestrel-tests/remote-go/reference-binding` is the worked example, kept apart from the session on purpose). A binding can be handed every kind of action except a checkpoint and a bare wait, which the engine performs itself, and the receipt of each kind is admitted as it is reported; a plan whose operation your application does not perform is refused before anything is provisioned, with the operation named.

**Measured, remote (#525 S7b; remasured at S22).** The test-side orchestration of an experiment is seven code lines in the `bind-remote` snippet (declare, instantiate, preflight with its failure, create, serve, finish) and none of them is a lane, checkpoint, completion or assertion line; the baseline for the same workflow on the external lane is 44 control lines, 12 definition-load lines and 25 verdict lines, a poll loop and a final signal. The reference consumer's session machinery, journal and product (`bindingsession/session.go`, `bindingsession/journal.go`, `orderpublisher.go`) are 614, 207 and 655 raw lines at the S22 tip; the target of 30 lines for the session loop is not met and is not a target that may omit the journal, `DeliveryAck`, `Resume`, epoch handling, cancellation and cleanup, which is what the lines are. They are written once and are the same for every experiment (see the design's [measured table](../../design/consumer-api-consolidation.md#144-measured-after-s7b-remote-operation-binding)). The counting rule is unchanged from [14.2](../../design/consumer-api-consolidation.md#142-baseline-measured-on-commit-8c83b0ea-and-targets) and the [review pack](../../design/consumer-api-review-pack.md#4-ergonomics-measurements); these figures replace the pre-S22 carry-forward and are not taken from §14.5.

## Product interventions

An experiment can ask the product to do something at a pause (restart a service, flush a cache). You derive the experiment that declares the pause as an intervention checkpoint, bind the product action your binding performs to it, and KESTREL invokes that action exactly once, at the pause, with the run's stable identity, so the product side can be idempotent. It records the receipt (`RunEvent.InterventionRecorded`), and the receipt must equal the action you bound. KESTREL never retries an intervention and does not claim exactly-once external effects.

```java
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/workflows/InterveneWorkflowTest.java:intervene"
```

The receipt is a claim, never proof of the product's effect. The effect is judged where you declared it: by a KESTREL witness taken at the pause, of something the intervention did that can be seen beside the product (here, the publisher records how far it had published as the committed offset of its own consumer group, and the witness reads that offset), and by whatever the product verifies about itself inside the intervention. A binding that returns the receipt and omits the effect fails the witness: the example's negative control claims the intervention without performing it, and the verdict is `Failed`. Do not pick a witness of an unrelated property of the experiment (the end offset of the topic, say): it would pass whether or not the product did anything. The generic Kafka verdict and the product verdict stay separate: the run must be `Passed`, and your own checks hold as well. An intervention that fails ends the run `InfrastructureError`, one that is not performed is `Invalid`, and neither ever resumes the pause.

## Own the control lane (advanced)

When your code must own the sequence (a product loop KESTREL cannot invoke operation by operation, or an experiment that drives the lane by hand) use `startExternal` and the run's bounded waits; see [external integration](external-harness.md). It remains supported and is documented as the advanced path, not as the way to test an implementation.

**Measured, before and after (#525 S7; remasured at S22).** The binding itself was 98 lines at S7 and is 114 code lines without imports in the packaged acceptance binding at the S22 tip (105 in the kfake-backend twin), because a binding now reports what the client saw for each send; it is the consumer's operations, receipts and readback client (see the design's [measured table](../../design/consumer-api-consolidation.md#143-measured-after-s7-java-operation-binding) for where a target was not met). The `bind-implementation` snippet stays at 4 code lines; the managed `reuse` snippet is 20 code lines of which about 8 are orchestration by hand count (the rest assert provenance). The baseline is the external-lane test of an implementation (`driveLostResponse`, `awaitState`, `pause`); the counting rule is in [the design](../../design/consumer-api-consolidation.md#142-baseline-measured-on-commit-8c83b0ea-and-targets). These figures are remasured from the tip's sources and are not carried from §14.5.

| | Consumer-owned orchestration | Abstractions named by the test | Lifecycle duties | Kafka assertions outside KESTREL | Recipe-specific knowledge in the binding |
|---|---|---|---|---|---|
| Before: control lane, typed plan | 35 lines | 8 | 6 | 1 | 5 constants |
| After: operation binding | 0 lines of lane code (4 to bind the entry, build the request, run and assert) | 5 | 2 | 0 | 0 in the binding (checked by `OperationBindingWorkflowTest`), 1 in the test (which experiment) |

## Author an experiment with stable action ids

A typed plan names its actions. Add each with `PlanBuilder.operation`, which returns the operation; state what its receipt, answer or read must show beside it with `expecting(Expect...)`, and hand `operation.ref()` to any bespoke assertion that refers to the action. A reference never says where the action is, so adding an action later cannot re-point it, a reference to an action of the wrong kind is refused when the plan is built, an operation that must be judged and states nothing is refused when you ask the plan for its assertions (state it, or say `observedOnly()`), and the same definition means the same thing to Java and to a remote client (the wire carries the ids).

```java
--8<-- "kestrel-tests/kfake-backend/src/test/java/studio/goodlabs/kafka/kestrel/tests/kfake/AuthoredPlanWorkflowTest.java:author-ids"
```

The `epochProbe` sequence is added twice with different parameters (`old` and `new`), each in its own scope, and the oracle holds the two references it returned. The acknowledgement the send must have is stated on the send (`Expect.acknowledged()`), compiled by `plan.assertions` and added with `ScenarioBuilder.assertions`. The line that adds `warm-up` shows the edit this is for: it moves every later action one place and leaves every reference where it was.

Before this, the same plan identified an action by its position, an assertion held that number, and inserting one action silently pointed
the assertion at another. Generated `#<n>` identities are stable symbolic ids in a materialized definition, not positional references. Named and generated identities can coexist. Preserve existing identities when composing a definition.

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
exercises. It is not a proof that an arbitrary implementation, product code or timing cannot interfere, and KESTREL builds no interference analyser. A consumer inserts
*at a slot by its descriptive id* (for example `after-retry`) and never names a position inside the recipe's plan. A catalogue revision declares the insertion points its author
offers: `Catalogue.Descriptor.slots()` lists them before anything is instantiated (remotely, `CatalogueDescriptor.slots`), and the instantiated entry carries them with the footprint
each covers. The revisions of the lost acknowledgement of an idempotent Produce, the lost commit response of a transaction and the cooperative member churn of a group declare some;
an insertion at a name that is not declared is refused, naming the ones that are:

```java
--8<-- "kestrel-tests/kfake-backend/src/test/java/studio/goodlabs/kafka/kestrel/tests/kfake/ComposeWorkflowTest.java:compose-slot"
```

The reusable fragment is the ordinary Java function that builds an insertion, used here twice with different parameters (each use has its own identity and its own evidence reference):

```java
--8<-- "kestrel-tests/kfake-backend/src/test/java/studio/goodlabs/kafka/kestrel/tests/kfake/ComposeWorkflowTest.java:compose-fragment"
```

A read inserted where no slot covers it is refused even though it is read-only, with "cannot be established as experiment-neutral for this definition; use a derived definition".

A derived definition may also declare extra cluster topics (`Derivation.Builder.withTopic`, remotely `DeriveScenario.extra_topics` under `scenario.derivation-topics.v1`): a
multi-topic experiment changes the topology, and a changed topology is a changed experiment, so it belongs to a derivation (new identity, explicit lineage, nothing inherited) and
never to an extension. A derivation adds topics and never redefines one the base holds.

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
a definition the encoding cannot carry losslessly is refused, never approximated. Inserted actions need `scenario.insertion-slots.v2` and a derivation `scenario.derivation.v1`,
which the request lists.

## Author a new experiment

Use the existing domain types: a typed fragment for repeated steps, witnesses, and independent oracles. Validate before executing; an invalid definition, or one needing a capability the target does not advertise, is refused before anything is provisioned and names what is missing.

```java
--8<-- "kestrel-tests/kfake-backend/src/test/java/studio/goodlabs/kafka/kestrel/tests/kfake/ConsumerWorkflowsTest.java:author-experiment"
```

```java
--8<-- "kestrel-tests/kfake-backend/src/test/java/studio/goodlabs/kafka/kestrel/tests/kfake/ConsumerWorkflowsTest.java:author-and-run"
```

## Run it from a JUnit test

JUnit is a layer over the same facade, not a second way to execute. `@KestrelTest(backend = "kfake")` builds one `Kestrel` for each test over the run's shared registry, with that backend as its default target, and injects it with `Scenarios`, the outcome policy over it. `scenarios.target()` is the default target, so the request is the one a Java consumer builds anywhere else, and `scenarios.run(request)` starts it on the facade, awaits it and returns only if the run `Passed`. A request that names a managed executor needs that executor installed: `@KestrelTest(executors = KafkaActorExecutorProvider.class)` installs it for the test (nothing is discovered).

```java title="JUnitWorkflowTest.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/workflows/JUnitWorkflowTest.java:junit-facade"
```

Every other outcome is mapped by the table of [ADR-0008](../../adr/0008-consumer-api-distribution-release.md) and never rewritten: `Failed` throws `ScenarioFailedError`, `Invalid` throws `ScenarioNotVerifiedError` and is never skippable, `InfrastructureError` and `Cancelled` have exceptions of their own, and `Unsupported` and `Inapplicable` fail the test by default and abort it (reported as skipped, never as passed) only under the explicit `unsupported` and `inapplicable` policies of the annotation. A run the test started itself, with `kestrel.scenarios().start(...)`, is mapped the same way by `scenarios.require(run.await(bound))`; a wait that ends before the run does is a `ScenarioWaitTimeoutException`, which is not an outcome. The facade is closed when the test ends, so a run the test left going is cancelled and every cluster still open is closed.

## What these examples do not establish

They run against kfake in this repository. The pinned consumer lanes also exercise the distributed artifacts, including the optional Kafka executor and Go binding-session module. These examples do not establish qualification of every catalogue revision or real-Kafka conformance, and development-pin qualification does not establish that a release has been published. See [qualification](managed-actors.md#what-is-qualified-and-how-it-is-established).
