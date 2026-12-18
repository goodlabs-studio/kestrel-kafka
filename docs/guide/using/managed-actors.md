---
description: Run declared Kafka actor workloads using a registered Java executor, validate support and inspect scenario results.
---

# Execute managed Java actors

A portable definition can declare native actors and their ordered operations as data. With a supporting
`OperationBinding`, the Java runner executes those operations, coordinates checkpoints and admits the actual typed
client reports. You do not have to implement a checkpoint loop or send a completion signal yourself.
The engine still owns the independent backend witnesses and correctness verdict.

## Choose the execution mode

| Need | Use |
|---|---|
| Execute a declared actor plan with the Java client adapter KESTREL ships | `ExecutionRequest.of(...).on(target).managed(ref)` with a registered provider, started with `kestrel.scenarios().start` or `run` |
| Test your own client or application, with its product interventions | `.operations(binding, interventions...)` with your own `OperationBinding`: KESTREL invokes the operations you declare in the experiment's sequence and judges the Kafka obligations ([consumer workflows](consumer-workflows.md#test-your-own-implementation)) |
| Own the control lane yourself (advanced) | `.external(binding)` with `startExternal` and `ExternalWorkloadBinding`, or the remote run and workload-signal API |
| Execute a Java-authored scenario with application code | A native `Workload<R>` binding (`ExecutionRequest.of(nativeDefinition).on(target).workload(...)`) |
| Own the cluster and all sequencing yourself | [Imperative control](imperative.md) |

All runner-owned modes use the canonical scenario semantics. Managed execution does not automatically support
all catalogue plans, and it does not replace external application lifecycle or product assertions.

## Select and run a definition

1. Bind the exact catalogue ID, revision and arguments with `kestrel.catalogue().instantiate`, or author a
   `PortableScenario`. Inspect its actor workload and independent evidence obligations.
2. Choose an `ExecutionTarget` and a `RunPolicy`, including the evidence-retention policy. Choose an executor
   that supports the declared client profile, actions and target security configuration.
3. Register a provider with `Kestrel.builder().actorExecutor(provider)`, build the request with its exact reference (`managed`) and call `scenarios().preflight(request)`. Use `preflight.canProceed()` (not an empty
   `refusalOutcome()`) to decide whether start is known to be refused. Structural preflight does not ask the backend, so its overall status is undeterminable unless a
   definite refusal is found. Neither depth is proof of runtime backend support or native execution success. A managed run repeats admission before provisioning.
4. Start the request with `start` (or `run`, which also awaits and closes); a request built from a catalogue entry retains its revision and parameters in provenance. Await the result within a bound. Close the handle and the owning `Kestrel` environment. An executor opens run-scoped clients,
   reports actual observations and performs bounded cleanup.
5. Inspect `result.scenario().outcome()`, `result.report()`, `result.provenance()` and, when requested, `result.judgedEvidence()`.
   Only `Passed` is success. Keep separate assertions for any application-specific obligations.

## The optional Kafka Java client adapter

`KafkaActorExecutor` is distributed as the optional artifact `studio.goodlabs.kafka.kestrel:kestrel-kafka-actors`, in the pinned
distribution beside the other artifacts. It declares the Apache Kafka client and does not bundle it, so your build resolves the
client; the exact-wire operations are qualified against the client version recorded in the qualification runs, so keep to it.
Nothing discovers the executor: register `new KafkaActorExecutorProvider()` with `Kestrel.builder().actorExecutor(...)`. A remote
host installs it by putting the artifact and the Kafka client with its dependencies on the host classpath and naming the provider,
`studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutorProvider`, with `--managed-executor`; a remote consumer puts the executor jar and the Kafka client on `KESTREL_HOST_CLASSPATH` of the pin's `bin/kestrel-host` launcher ([pinned consumption](../../development/pinned-consumption.md#the-host-distribution-and-its-launcher)). The adapter is an `OperationBinding` like your own: the same contract, with KESTREL as the implementer.

The adapter supports a qualified subset of native producer, consumer, transactional and administrative operations as well as exact-wire probes. It refuses unsupported profiles,
actions and target configurations, including unsupported security configurations, rather than approximating
wire exchanges or inventing receipts. The adapter declares no product intervention (it has no product to act on), so a plan with intervention checkpoints is refused by the same capability check a consumer's binding meets, before provisioning; bind such a plan to your own `OperationBinding` that declares the intervention, or use external control. A plan that awaits an external barrier is refused for every binding. A backend must separately advertise the capabilities required by the experiment.

### What is qualified, and how it is established

Three statements are kept apart in the generated reports; this guide does not maintain a static support matrix:

- **Preflight-admitted:** `preflight` found no refusal for that exact catalogue revision. Admission is not a run.
- **Source-verified:** every operation kind the executor is handed has a contract test over a fake peer (`SourceVerificationTest` and the tests it
  collects, in `kestrel-adapters/kafka-actors`) that passes: the real Kafka clients run against the peer, and the test asserts the effect that reached it and
  the receipt the session reports. The kinds are derived (the sealed set of operations, restricted to those some registered, admitted plan contains), a kind
  with no passing test fails the build by name, and a revision is source-verified when every kind of its own plan is. It is established by the tests alone:
  never inferred from admission and never from a run.
- **Artifact-qualified:** the generated inventory is run from the pinned consumer (`PackagedManagedQualificationTest` in `kestrel-consumer-acceptance`),
  which resolves only the staged artifacts, with the distributed provider and the packaged sidecar, as part of `:kestrel-dist:acceptPinnedConsumption`.
  The inventory is derived from the catalogue and from the provider's own preflight, so a new revision is judged without editing a list. A revision the
  provider admits is run end to end against the kfake sidecar through a `managed` request and must be `Passed` on judged evidence. A revision it refuses
  must be refused at preflight as `Unsupported` with the blocker named; that is reported as not qualified and is never counted as a pass. Any other
  result, including an admitted revision with a bad outcome, fails the inventory. The repository runs the same inventory against the source modules
  (`ManagedQualificationTest`), and that run is the source lane of the report below, not artifact qualification.

Every refusal names its blocker and its kind. A `[kfake qualification]` blocker, and any text that says its cause is not established, is a
**temporary conservative admission blocker**: a plan declaring it did not pass in an observed run on that backend, and the executor does not admit
it until the cause is found. It is not a proven limit of kfake or of the Java client, and it is lifted by a fix or by a qualification run, not by an
edit to a list. A `[client limit]` states what the Java client's API lacks, a `[consumer binding]` what only a consumer's own runtime can supply, and
`[not implemented]` work that has not been done.

#### The qualification report and the regression gate

Each inventory run writes a machine-readable report, one tab-separated record per registered revision in a deterministic order: its id and
revision, the provider reference, the backend, the admission status (`admitted` or `refused-at-preflight`), the source-verification status (`verified`,
`unverified`, or `not-assessed`), the qualification result of the run in that lane (`passed` or `not-qualified`; in the pinned lane that is artifact
qualification), the blocker text verbatim, and the lane (`source` or `pinned`). The three statuses are three fields and none is derived from another. The source
lane reads the source-verification status from the operation kinds whose contract tests passed in the same build; the pinned lane sees only the staged
artifacts, cannot consult those tests, and reports `not-assessed`. The reports are generated evidence: CI uploads them as the
artifacts `managed-qualification-source` and `managed-qualification-pinned`, and they are never committed or kept as a support matrix.

A gate (`:kestrel-tests:simulator-conformance:compareQualification`, the `qualification-gate` job of CI) compares them. The source and pinned
lanes must agree on every revision's admission, result and blocker; an admitted revision that is not source-verified fails the gate by name, as does a
source lane that assessed nothing or a pinned lane that claims a source verification it cannot establish. Against the report of a previous build, a revision that passed there and is now refused, not qualified or absent
fails the gate unless a justification names that revision and says why, so reduced admission is always a stated decision; a revision that newly
passes is reported as an improvement. How to run it, and how to supply a baseline and justifications, is in
[pinned consumption](../../development/pinned-consumption.md#managed-qualification-report-and-regression-gate).

To see what a given provider admits, ask it: `preflight` a `managed` request for each revision of `kestrel.catalogue().descriptors()`.

The [native acceptance fixture](../../../kestrel-tests/kfake-backend/src/test/java/studio/goodlabs/kafka/kestrel/tests/kfake/KafkaActorExecutorTest.java)
shows the managed execution API with real Kafka Java clients against the kfake sidecar, including held Produce
responses, before-apply disconnect recovery and compaction offset gaps. It is a repository integration fixture,
not a standalone packaged-consumer example or a claim of real-Kafka conformance. Run its acceptance cases from
this source checkout:

```sh
./gradlew :kestrel-adapters:kafka-actors:test
./gradlew :kestrel-tests:kfake-backend:test --tests '*KafkaActorExecutorTest'
```

Use the [Java API map](../../reference/java-api.md) for signatures and the [catalogue reference](../../generated/inventory/catalogue.md)
for the actual default plans. For packaged managed and consumer-bound examples, follow
[Java and JUnit quickstart](../getting-started/java.md).

## Implement a reusable executor

The `OperationBinding` preflight (`capabilities()` and `unsupported(...)`) is pure: inspect the input-only `OperationRequest` and target context without opening clients or a backend.
Its `Session` receives a binding context with the negotiated endpoints and each declared consumer-owned action under its stable id. The engine admits cumulative receipt snapshots incrementally and does not allow admitted claims to be withdrawn or replaced. Execute actual native operations; retain observations at their proper boundaries, respect interruption,
and report immutable typed claims only after the actions complete. Do not dispatch on catalogue IDs, convert
expected values into observations, or reinterpret a local timeout as a Kafka response. The engine, not the adapter,
coordinates checkpoints and evaluates the semantic report contract. External control remains available when an
experiment needs caller-managed interventions.

## Registered providers and the remote host

`Kestrel.builder().actorExecutor(provider)` registers an exact `ActorExecutorProvider` (id and revision). `scenarios().executors()` and a `managed` request use it, and a request built from a catalogue entry records the exact catalogue revision and bound parameters in `run.provenance()`. The same registry is available to the host through `KestrelHost.start(options, providers)` or `HostMain --managed-executor CLASS`, which serves `ListManagedExecutors`, `PreflightRun` and `CreateManagedRun`. See [the four consumer workflows](consumer-workflows.md). `KafkaActorExecutorProvider` is the optional adapter's provider; it executes the plans it admits and refuses the rest, before provisioning, with every reason stated; preflight a request to learn whether a plan can execute on the selected target: `scenarios().preflight(request)` judges the definition, the binding and the executor without I/O, and `preflight(request, Preflight.Depth.TARGET)` also asks the registered backend's own static answer (is it registered, can it present the Kafka target, does it support every capability, fault and state read the definition requires) without opening a cluster. Both report per part with stable codes and are never a verdict or qualification; the remote `PreflightRun` answers identically.
