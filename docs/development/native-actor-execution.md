# Managed native actor execution

Status: source candidate; actual Kafka client adapter compilation and sidecar acceptance are pending. This is not a replacement for remote native clients or the explicit Java external control API.

## Behavior before mechanics

* Given a valid portable actor plan and a supporting executor, when started, the canonical scenario runner calls native actions in declaration order, with original one-based action ordinals, and owns every checkpoint rendezvous. Adapters do not receive checkpoints as actions. Typed observations are admitted by `ActorReportContract`, independent witnesses and oracles still decide the verdict, and the returned run retains judged evidence according to `RunOptions`.
* Given an unsupported action/profile, an external intervention/barrier or a malformed definition, when started, refuse before provisioning a backend. Never substitute cached metadata for a declared exact Metadata exchange, or a local wait timeout for a Kafka response.
* Given a malformed or missing report, failed cleanup or cancellation, when execution terminates, no successful managed completion is fabricated. Owned clients close even after failure; no later action runs on the cancelled workload thread.
* Given queued native sends, when a negative interval or completion is requested, record actual callbacks and arrival order. An early completion fails the quiet interval. Never infer acknowledgments from sends. Independent backend evidence still judges fault and append behavior.

`ExternalRunCases.managedExecution` exercises the first three with a lifecycle-only backend double. `NativeActorSupportCases` verifies the optional adapter's actual source vocabulary. `KafkaActorExecutorTest` is the real-client acceptance gate on the production sidecar; it must pass without skips. These tests do not demonstrate real-Kafka backend fidelity.

## Consumer workflow

```java
var executor = new KafkaActorExecutor();
var definition = Catalogue.list().stream()
    .filter(entry -> entry.id().equals("fetch.compaction-offset-gaps"))
    .findFirst().orElseThrow().definition();
var options = new RunOptions(ExecutionTarget.of("kfake"),
    RunOptions.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);
try (var kestrel = Kestrel.builder().build();
     var run = kestrel.scenarios().startActors(definition, options, executor)) {
    var result = run.await(Duration.ofMinutes(5));
    // Inspect result.scenario().outcome(); only Passed is success.
    // Client observations and independently judged evidence are distinct.
}
```

Use the source module `:kestrel-adapters:kafka-actors` in the Gradle project; it is not yet a published artifact. Native client classes remain outside the domain, application, core and public adapter signatures. The driving adapter depends only on public consumer/domain contracts and the Kafka Java client. Consumers can supply their own `ActorExecutor` for other action families, or use `startExternal` to control native clients and product interventions explicitly.

## Actual source vocabulary

The optional Java adapter currently implements plaintext producer and idempotent producer, fixed-partition keyed/unkeyed produce, asynchronous queue/callbacks, negative callback intervals, bounded non-wire Produce attempts, direct assigned consumer open/poll, native beginning/end offsets, partition pause/resume, exact positional readback and bounded value windows, and owned lifecycle. It retains typed action-indexed outcomes and named client-read evidence where required. Producer batching is disabled in the native adapter, as the workload submits individual records; the actual independent request and log assertions are unchanged. No hidden application-level retries. Java native retry behavior is not asserted to be identical to franz-go. Explicit profiles requiring its request overhead, minimum metadata refresh age or EOF recovery are refused. Client-side Kafka timeout and interruption are not accepted as protocol results. The adapter's success is not independent log evidence. No artificial receipt is generated for unsupported operations.

Default plans passing pure preflight: `produce.held-head-pipeline`, `produce.before-apply-disconnect-idempotent`, `produce.before-apply-disconnect-plain`, `fetch.compaction-offset-gaps`. All other 158 are refused by this executor; all 162 are structurally admitted by the shared external report contract. Native group membership, transaction lifecycle, exact-wire operations, subscribed consumers, secure clients, external-native runtimes and specialized metadata/request routing must still be implemented faithfully before extending native preflight. Retained real-Kafka fidelity scenarios still need genuine backend support. Do not promote source coverage to behavioral or distribution qualification.

## Verification

Run `:kestrel-adapters:kafka-actors:test`, `:kestrel-bootstrap:test`, `:kestrel-tests:architecture:test`, and `:kestrel-tests:kfake-backend:test --tests '*KafkaActorExecutorTest'`; then the full joint gates for the stacked receipts. Four real sidecar acceptance tests must pass; retain faults, callback ordering, native records/offsets and independent evidence. Current environment executed the standalone strict Java core/contract and pure native preflight checks, not Kafka-client-dependent compilation or acceptance. No real-Kafka, product or release gate is waived.
