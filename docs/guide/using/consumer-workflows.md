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
