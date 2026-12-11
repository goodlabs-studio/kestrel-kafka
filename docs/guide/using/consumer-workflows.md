# The four consumer workflows

Choose a workflow according to what you want to reuse and which code you need to exercise. The excerpts below use the public `Kestrel` facade and come from repository acceptance tests against kfake; they are not standalone packaged examples. KESTREL owns the generic Kafka verdict, while your harness owns application-specific assertions.

Java and the remote API express the same semantics. The remote equivalents are `Catalogue.ListScenarioDescriptors` and `InstantiateScenario`, `Scenarios.PreflightRun` and `CreateManagedRun`, `Scenarios.ComposeScenario`, and `CreateRun` with `SignalRun` for a consumer-owned client (see [the remote mapping](../../design/java-remote-mapping.md)). A Go consumer runs the same workflows in `consumer_workflow_test.go` and `managed_test.go`.

## Reuse a catalogue scenario through a managed adapter

Discover an exact revision, bind it, preflight the complete plan against an installed provider, and run it. A provider is registered explicitly (`Kestrel.builder().actorExecutor(...)`, or `KestrelHost.start(options, providers)`); nothing is discovered, selected or loaded implicitly. A plan the provider cannot execute is `Unsupported` at `PREFLIGHT`, before any cluster exists. The optional Kafka adapter is a source module, not a published artifact.

```java
--8<-- "kestrel-tests/kfake-backend/src/test/java/studio/goodlabs/kafka/kestrel/tests/kfake/ManagedReuseWorkflowTest.java:reuse"
```

## Test an implementation

Your own client is the system under test. The harness waits for the run's bootstrap servers (`awaitEndpoints`), drives the plan's declared operations with it, arrives at each declared pause and waits to be resumed (`arriveAndAwaitResume`), then says which operations it performed. Both waits are bounded and return at once if the run ends or is cancelled first, so the harness owns no wait loop. The application is a small publisher; the defect of the defective variant is that it neither retries nor reports its failure.

```java
--8<-- "kestrel-tests/kfake-backend/src/test/java/studio/goodlabs/kafka/kestrel/tests/kfake/ConsumerWorkflowsTest.java:system-under-test"
```

```java
--8<-- "kestrel-tests/kfake-backend/src/test/java/studio/goodlabs/kafka/kestrel/tests/kfake/ConsumerWorkflowsTest.java:drive-declared-workload"
```

```java
--8<-- "kestrel-tests/kfake-backend/src/test/java/studio/goodlabs/kafka/kestrel/tests/kfake/ConsumerWorkflowsTest.java:test-an-implementation"
```

A completion claim is the harness's own statement, never evidence. The defective publisher is judged `Failed` by the engine's retry-identity and state witnesses even though the harness reports completion.

## Author an experiment with stable action ids

A typed plan names its actions. Write the name once, keep the reference `PlanBuilder.add` returns, and hand it to every later action and
assertion that refers to the action: a reference never says where the action is, so adding an action later cannot re-point it, a
reference to an action of the wrong kind is refused when the plan is built, and the same definition means the same thing to Java and to a
remote client (the id form of the wire carries the names).

```java
var plan = new PlanBuilder();
plan.add("open-probe", new ActorWorkload.Open("probe"));
// a reusable sequence takes its own namespace, so it can be added again with other parameters
ActionRef first = epochProbe(plan.scoped("first"), "probe", Optional.empty(), 0);
ActionRef second = epochProbe(plan.scoped("second"), "probe", Optional.of(first), 1);
var history = new LeaderEpochHistoryOracle("probe", partition, first, second, "old", "new", "final", 0, 4);
```

Before this, the same plan identified an action by its position, an assertion held that number, and inserting one action silently pointed
the assertion at another. The catalogue revisions that were authored that way keep their positions as frozen `#<n>` ids, so their digests do
not change.

## Compose with your own interventions and assertions

Extend an existing generic experiment at a named pause. The extension only adds: base steps, assertions and actor action ids are preserved, the extension's assertions are conjunctive with the base's, and an extension step may not create or consume workload checkpoints or signals. A missing, ambiguous or nested anchor is refused atomically. `declareIntervention` adds an existing actor checkpoint to the plan's interventions; the binding's receipt is a claim, not proof that the intended effect occurred.

```java
--8<-- "kestrel-tests/kfake-backend/src/test/java/studio/goodlabs/kafka/kestrel/tests/kfake/ConsumerWorkflowsTest.java:consumer-extension"
```

```java
--8<-- "kestrel-tests/kfake-backend/src/test/java/studio/goodlabs/kafka/kestrel/tests/kfake/ConsumerWorkflowsTest.java:compose"
```

Remotely, `ComposeScenario` returns a new concrete definition (new name, no catalogue revision, no recipe identity) with the digest of the base it was made from. Stated capability requirements, variants, premises, compatibility requirements and a declared client are all carried (`stated_capability_ids` needs the `scenario.stated-requirements.v1` feature); a definition the encoding cannot carry losslessly is refused, never approximated.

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
