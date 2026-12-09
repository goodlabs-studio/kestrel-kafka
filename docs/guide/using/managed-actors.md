# Execute managed Java actors

A portable definition can declare native actors and their ordered operations as data. With a supporting
`ActorExecutor`, the Java runner executes those operations, coordinates checkpoints and admits the actual typed
client reports. You do not have to implement a checkpoint loop or send a completion signal yourself.
The engine still owns the independent backend witnesses and correctness verdict.

## Choose the execution mode

| Need | Use |
|---|---|
| Execute a declared actor plan with a supporting Java client adapter | `kestrel.scenarios().startActors` or `runActors` |
| Drive your own clients or bind application-specific interventions | `startExternal` and `ExternalWorkloadBinding`, or the remote run and workload-signal API |
| Execute a Java-authored scenario with application code | A native workload binding or the lower-level `WorkloadDriver` |
| Own the cluster and all sequencing yourself | [Imperative control](imperative.md) |

All runner-owned modes use the canonical scenario semantics. Managed execution does not automatically support
all catalogue plans, and it does not replace external application lifecycle or product assertions.

## Select and run a definition

1. Bind the exact catalogue ID, revision and arguments with `kestrel.catalogue().bind`, or author a
   `PortableScenario`. Inspect its actor workload and independent evidence obligations.
2. Choose an `ExecutionTarget` and `RunOptions`, including the evidence-retention policy. Choose an executor
   that supports the declared client profile, actions and target security configuration.
3. Call `validateActors` before execution. An empty result means preflight found no refusal; it is not proof of
   backend support or native execution success. A managed run repeats admission before provisioning.
4. Use `startActors` to obtain an owned run handle and await its outcome, or use `runActors` for bounded synchronous
   execution. Close the handle and the owning `Kestrel` environment. An executor opens run-scoped clients,
   reports actual observations and performs bounded cleanup.
5. Inspect `result.scenario().outcome()`, `result.report()` and, when requested, `result.judgedEvidence()`.
   Only `Passed` is success. Keep separate assertions for any application-specific obligations.

## The optional Kafka Java client adapter

`KafkaActorExecutor` is an optional source module, `:kestrel-adapters:kafka-actors`; it is not a separate artifact
in the pinned release distribution. Use the source module when working in the KESTREL build, or implement
`ActorExecutor` using the public contracts. Do not add an assumed Maven coordinate for this adapter.

The adapter supports a subset of native producer and direct-consumer operations. It refuses unsupported profiles,
actions and target configurations, including unsupported security configurations, rather than approximating
wire exchanges or inventing receipts. Managed runs with external barriers or interventions are refused by
the runner before provisioning; use external control instead. A backend must separately advertise the capabilities required by the experiment.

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
for the actual default plans. For a packaged-consumer example that does not require this source-only adapter, follow
[Java and JUnit quickstart](../getting-started/java.md).

## Implement a reusable executor

The `ActorExecutor` preflight is pure: inspect the whole definition and target without opening clients or a backend.
Its `Session` receives bootstrap endpoints and each declared non-checkpoint action with its original one-based
ordinal. Execute actual native operations; retain observations at their proper boundaries, respect interruption,
and report immutable typed claims only after the actions complete. Do not dispatch on catalogue IDs, convert
expected values into observations, or reinterpret a local timeout as a Kafka response. The engine, not the adapter,
coordinates checkpoints and evaluates the semantic report contract. External control remains available when an
experiment needs caller-managed interventions.

## Registered providers and the remote host

`Kestrel.builder().actorExecutor(provider)` registers an exact `ActorExecutorProvider` (id and revision). `scenarios().managedExecutors()`, `validateManaged` and `startManaged` use it, and `startManaged(entry, ...)` records the exact catalogue revision and bound parameters in `run.provenance()`. The same registry is available to the host through `KestrelHost.start(options, providers)` or `HostMain --managed-executor CLASS`, which serves `ListManagedExecutors`, `ValidateManagedRun` and `CreateManagedRun`. See [the four consumer workflows](consumer-workflows.md). `KafkaActorExecutorProvider` is the optional adapter's provider; it executes the plans it admits and refuses the rest, before provisioning, with every reason stated; validate a run to learn whether a plan can execute on the selected target.
