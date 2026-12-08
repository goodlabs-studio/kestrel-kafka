# Managed native actor execution

Status: source candidate. Every plan the executor admits is run against the real kfake sidecar by `KafkaActorExecutorTest`; the per-plan inventory is [workload execution coverage](workload-execution-coverage.md). This is not a replacement for remote native clients or the explicit Java external control API.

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

Native transactions: a transactional producer (`transactional.id`, idempotent, optional transaction timeout) whose identity exchange (`initTransactions`) runs at its first `BeginTransaction`; native begin, commit and abort; `EndTransaction` retries only a reported retriable error within its separate retry bound; `FailedCommit` requires the client to return a refusal before its deadline (a success or a local timeout is not one) and records a typed receipt whose Kafka code is the client's own mapping of the exception it surfaced, a client claim; `AbandonTransaction` closes the producer without waiting (an optional abort is only an attempt). `Metadata` is admitted only as a producer's first exchange: `partitionsFor` on a client that has never fetched the topic sends Metadata, while a later call would be answered from the client's cache and is refused in preflight. `ProduceAttempt` accepts declared Kafka error codes, and a retry window when the attempt must end in success: the application resends the same record after a native refusal, paced by a short backoff, until it is acknowledged or the bound expires (only the final success is reported; earlier attempts are for the independent trace). Client-failure outcomes (which need a delivery profile) are not executed.

Exact wire (`WireOperations`): `WireMetadata` (named, versions 4 to 12, typed receipt checked by the shared admission; fresh-transport retry is refused), `WireConnect` (a fresh socket to the leader the SUT advertises, not the backend control plane), `WireProduce` (one acks=all record at the stated version), `WireListOffset` and `WirePartitionRead` for Fetch up to v12 and ListOffsets, each compared with its declared expected error or offset on that one response. Fetch v13 and later (topic-ID addressed) stay refused.

Native administration: one retained `Admin` client per actor, one multi-resource request per action (never split), each resource's own Kafka error reported in a typed receipt checked by the shared admission; delete, partition expansion, incremental config and config description are executed. Exact controller routes are refused, and native CreateTopics is refused against kfake (its response omits the config list the Java Admin client decodes; a kfake patch is not authorised by ADR-0018).

Classic group members (`GroupMember`): a native consumer subscribed with the actor's group (cooperative-sticky when declared), owned by one poll thread from subscription to close because the Kafka consumer is not thread-safe. It records what the client observed (records received, the assignment it holds, revocation callbacks, errors); `AwaitAssignment`, `BindPartition`, `AwaitValues` and `CheckRevocations` wait on those observed states, never on elapsed time, and report them as typed control-lane receipts. Closing a member sends LeaveGroup. `CommitConsumed` commits the member's actual consumed positions on its own poll thread (auto-commit is off when a plan commits explicitly, so no undeclared OffsetCommit is added); `CheckConsumerErrors` waits for the declared Kafka error among those the client surfaced, and the terminal error list taken at close must agree with every error receipt. Static membership is not executed, a refused-Heartbeat window the native consumer's own cadence does not produce is refused, and a group-expiry wait shorter than the default 45 s session timeout is refused.

Exact classic group (`GroupWire`): one member driven by exact requests at fixed versions (FindCoordinator v3, JoinGroup v5, SyncGroup v3, Heartbeat v3, LeaveGroup v2, OffsetCommit v7, OffsetFetch v7). The member identity belongs to the actor, not its socket; a stale coordinator route is kept until an explicit discovery replaces it; each call returns the actual response error, compared with the declared expectation, with no retry or rerouting. JOIN_STABLE and SYNC_OR_REJOIN are bounded client recovery algorithms rather than single requests and are refused.

Exact classic transaction (`TransactionWire`): one transactional identity per actor driven by exact requests (FindCoordinator v3, InitProducerId v3 or explicit v1, AddPartitionsToTxn v3, a transactional Produce v7 at the next sequence sent to the partition leader on its own socket, EndTxn v3 or explicit v1 with an optional deliberate epoch offset for stale-identity controls). The producer id, epoch and sequence belong to the actor; each response error is compared with the declared EXACT, NONZERO or ANY outcome with no retry. Group transaction (consume-process-produce), offset staging and the share/overlapping-init variants are not executed.

Admitted behaviour is listed per plan, with every reason for each refusal, in [workload execution coverage](workload-execution-coverage.md), generated from the executor's own admission and checked by a test. Refusals the Java client cannot express are explicit: a subscription without a group, a withheld `InitProducerId` response (`initTransactions()` is synchronous), Fetch topic-ID error faults that this consumer never triggers, external interventions. Native group membership, exact-wire operations beyond coordinator lookup, subscribed consumers, secure clients, external-native runtimes and specialized metadata/request routing must still be implemented faithfully before extending admission. Retained real-Kafka fidelity scenarios still need genuine backend support. Do not promote source coverage to real-Kafka, behavioural-on-other-backends or distribution qualification.

## Verification

Run `:kestrel-adapters:kafka-actors:test`, `:kestrel-bootstrap:test`, `:kestrel-tests:architecture:test`, and `:kestrel-tests:kfake-backend:test --tests '*KafkaActorExecutorTest'`; then the full joint gates for the stacked receipts. Every admitted plan must pass on the sidecar; retain faults, callback ordering, native records/offsets and independent evidence. Current environment executed the standalone strict Java core/contract and pure native preflight checks, not Kafka-client-dependent compilation or acceptance. No real-Kafka, product or release gate is waived.
