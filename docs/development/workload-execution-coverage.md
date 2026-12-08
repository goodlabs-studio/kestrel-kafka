# Workload execution coverage (Java native executor)

Status: source implementation of `:kestrel-adapters:kafka-actors`; behavioural evidence is limited to the kfake backend, as stated below. Part of the reusable workload-execution work (#338).

Four things are kept apart and never averaged:

| Level | Meaning | Where it is decided |
|---|---|---|
| Structural admission | The plan is a valid portable definition and the typed report contract can carry its evidence. | `ActorWorkload`, `ActorReportContract` (all default plans) |
| Executor admission | This executor will run the plan, faithfully, on the target. | `NativeActorSupport.blockers`, the table below |
| Behavioural qualification | An admitted plan actually passes against a real backend, judged by independent oracles. | `KafkaActorExecutorTest` runs **every** admitted plan on the kfake sidecar; a plan cannot be admitted without it |
| Distribution qualification | The executor is installable and managed as a release artifact. | Not claimed; the module is source only (ADR-0008) |

The table is generated from the executor's own admission by `NativeActorCoverageTest`, which fails when this file differs. To regenerate after changing admission:

```sh
KESTREL_WRITE_COVERAGE=1 ./gradlew :kestrel-adapters:kafka-actors:test --tests '*NativeActorCoverageTest*'
```

## What "refused" means

A refusal is a statement that this executor cannot do the plan faithfully, not that the plan is wrong. The reasons fall into three kinds, and each has a different remedy:

* **Not yet implemented, implementable with the Java client or exact wire.** The action is named in the reason (`unsupported native action n: X`). These are the work that remains in #338; the order is driven by how many plans each unlocks.
* **The Java client cannot express the declared behaviour.** Examples: a subscription without a consumer group, forcing a Metadata exchange the client would answer from its cache, `initTransactions()` being synchronous while the plan requires a held identity response. The executor refuses rather than substitute different wire behaviour. These plans need a different native client binding, supplied through `startExternal` or a consumer-provided `ActorExecutor`.
* **External intervention.** Plans that need the product under test to be acted on (restarts, configuration, listener changes) need the consumer to supply that intervention; a generic executor cannot.

## Evidence limits

An executable plan has passed on **kfake** with the Apache Kafka Java client at the repository's pinned version. That is not real-Kafka fidelity: ADR-0009's conformance catalogue records which scenarios are reproduced against Apache Kafka, and none of the plans here is promoted by this table. Client acknowledgements and typed claims are never independent evidence; every verdict comes from the host's witnesses and oracles.

## Inventory

<!-- BEGIN GENERATED COVERAGE -->

162 default actor plans: **30 executable** by the Java native executor, 132 refused.

| Plan | Obligations | Java native executor | Reasons refused |
|---|---|---|---|
| `admin.expand-alter-topic` | EXACT_WIRE | refused | unsupported native action: TopicAdmin |
| `admin.multi-resource-create-topics` | EXACT_WIRE | refused | unsupported native action: CreateTopics |
| `admin.multi-resource-delete-topics` | EXACT_WIRE | refused | unsupported native action: TopicAdmin |
| `admin.not-controller-recovery` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native action: TopicAdmin |
| `admin.validate-only` | EXACT_WIRE | refused | unsupported native action: TopicAdmin |
| `authorization.scoped-topic-batch` | NATIVE_CLIENT | refused | external interventions and barriers need explicit consumer control; unsupported native action: ScopedTopicExchange |
| `client.broker-incarnation-recovery` | NATIVE_CLIENT | refused | unsupported native producer profile: writer; unsupported native action: OpenDirectConsumer; unsupported native action: PollRecords |
| `client.broker-retirement-recovery` | NATIVE_CLIENT | refused | unsupported native producer profile: writer; unsupported native action: OpenDirectConsumer; unsupported native action: PollRecords |
| `client.java37-broker-roll` | CONSUMER_OWNED | refused | unsupported native actor role: EXTERNAL_NATIVE; unsupported native action: ExternalOpen; unsupported native action: ExternalSend; unsupported native action: ExternalFinish |
| `client.java4-broker-roll` | CONSUMER_OWNED, EXACT_WIRE | refused | unsupported native actor role: EXTERNAL_NATIVE; unsupported native action: ProbeApiVersions; unsupported native action: ExternalOpen; unsupported native action: ExternalSend; unsupported native action: ExternalFinish |
| `client.librdkafka-broker-roll` | CONSUMER_OWNED, EXACT_WIRE | refused | unsupported native actor role: EXTERNAL_NATIVE; unsupported native action: ProbeApiVersions; unsupported native action: ExternalOpen; unsupported native action: ExternalSend; unsupported native action: ExternalFinish |
| `client.native-version-broker-roll` | NATIVE_CLIENT | refused | unsupported native producer profile: writer; unsupported native action: OpenDirectConsumer; unsupported native action: PollRecords |
| `client.new-broker-discovery` | NATIVE_CLIENT | refused | unsupported native producer profile: writer; unsupported native action: OpenDirectConsumer; unsupported native action: PollRecords |
| `client.sarama-broker-roll` | CONSUMER_OWNED | refused | unsupported native actor role: EXTERNAL_NATIVE; unsupported native action: ExternalOpen; unsupported native action: ExternalSend; unsupported native action: ExternalFinish |
| `client.throttle-response-and-recovery` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native action: WireConnect; unsupported native action: WireThrottleProbe; unsupported native action: NativeTimedProduce |
| `consumer.applied-commit-timeout-retained` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native actor role: CLASSIC_GROUP_WIRE; unsupported native action: GroupExchange |
| `consumer.classic-wire-lifecycle` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native actor role: CLASSIC_GROUP_WIRE; unsupported native action: GroupExchange |
| `consumer.commit-coordinator-loading` | NATIVE_CLIENT | refused | unsupported native actor role: CONSUMER; unsupported native action: AwaitValues; unsupported native action: CommitConsumed |
| `consumer.commit-unavailable-isolation` | NATIVE_CLIENT | refused | unsupported native actor role: CONSUMER; unsupported native action: AwaitValues; unsupported native action: CommitConsumed |
| `consumer.concurrent-produce-poll` | NATIVE_CLIENT | refused | unsupported native actor role: SUBSCRIBED_CONSUMER; unsupported native action: StartPollWindow; unsupported native action: JoinPollWindow |
| `consumer.cooperative-member-churn` | NATIVE_CLIENT | refused | unsupported native actor role: CONSUMER; unsupported native action: AwaitAssignment; unsupported native action: AwaitValues; unsupported native action: CheckRevocations; unsupported native action: BindPartition; unsupported native action: Produce |
| `consumer.coordinator-loading-retained` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native actor role: CLASSIC_GROUP_WIRE; unsupported native action: GroupExchange |
| `consumer.coordinator-move-commit` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native actor role: CLASSIC_GROUP_WIRE; unsupported native action: GroupExchange |
| `consumer.coordinator-move-fetch` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native actor role: CLASSIC_GROUP_WIRE; unsupported native actor role: CONSUMER; unsupported native action: GroupExchange; unsupported native action: AwaitValues |
| `consumer.coordinator-move-join` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native actor role: CLASSIC_GROUP_WIRE; unsupported native action: GroupExchange |
| `consumer.coordinator-move-leave` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native actor role: CLASSIC_GROUP_WIRE; unsupported native action: GroupExchange |
| `consumer.coordinator-move-sync` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native actor role: CLASSIC_GROUP_WIRE; unsupported native action: GroupExchange |
| `consumer.coordinator-outage-expiry` | NATIVE_CLIENT | refused | unsupported native actor role: CONSUMER; unsupported native action: AwaitValues |
| `consumer.coordinator-unavailable-rediscovery` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native actor role: CLASSIC_GROUP_WIRE; unsupported native action: GroupExchange |
| `consumer.departed-offset-commit` | EXACT_WIRE | refused | external interventions and barriers need explicit consumer control; unsupported native actor role: CLASSIC_GROUP_WIRE; unsupported native action: GroupExchange; unsupported native action: OffsetRequest |
| `consumer.duplicate-static-fencing` | NATIVE_CLIENT | refused | unsupported native actor role: CONSUMER; unsupported native action: AwaitValues; unsupported native action: CheckConsumerErrors |
| `consumer.explicit-member-leave` | NATIVE_CLIENT | refused | unsupported native actor role: CONSUMER; unsupported native action: AwaitAssignment; unsupported native action: AwaitValues |
| `consumer.group-authorization-retained` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native actor role: CLASSIC_GROUP_WIRE; unsupported native action: GroupExchange |
| `consumer.group-capacity-retained` | EXACT_WIRE | refused | unsupported native actor role: CLASSIC_GROUP_WIRE; unsupported native action: LookupCoordinator; unsupported native action: BindGroupCoordinator; unsupported native action: GroupExchange |
| `consumer.group-retention-disconnected` | NATIVE_CLIENT | refused | unsupported native actor role: MANUAL_GROUP_CONSUMER; unsupported native action: OpenGroupConsumer; unsupported native action: CommitRecord; unsupported native action: PollRecords |
| `consumer.isolated-coordinator-move` | NATIVE_CLIENT | refused | unsupported native actor role: CONSUMER; unsupported native action: AwaitValues; unsupported native action: CheckConsumerErrors |
| `consumer.late-join-after-removal` | EXACT_WIRE | refused | unsupported native actor role: CLASSIC_GROUP_WIRE; unsupported native action: GroupExchange; unsupported native action: MemberRequest; unsupported native action: AwaitMemberRequest |
| `consumer.live-illegal-generation` | NATIVE_CLIENT | refused | unsupported native actor role: CONSUMER; unsupported native action: AwaitValues |
| `consumer.live-rebalance-in-progress` | NATIVE_CLIENT | refused | unsupported native actor role: CONSUMER; unsupported native action: AwaitValues |
| `consumer.live-unknown-member` | NATIVE_CLIENT | refused | unsupported native actor role: CONSUMER; unsupported native action: AwaitValues |
| `consumer.membership-errors-then-move` | NATIVE_CLIENT | refused | unsupported native actor role: CONSUMER; unsupported native action: AwaitValues |
| `consumer.mixed-coordinator-discovery` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native actor role: CLASSIC_GROUP_WIRE; unsupported native action: BindGroupCoordinator; unsupported native action: GroupExchange |
| `consumer.mixed-offset-fetch` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native actor role: CLASSIC_GROUP_WIRE; unsupported native action: BindGroupCoordinator; unsupported native action: GroupExchange; unsupported native action: BatchOffsetFetch; unsupported native action: LookupCoordinator |
| `consumer.native-broker-outage` | NATIVE_CLIENT | refused | unsupported native actor role: SUBSCRIBED_CONSUMER; unsupported native action: PollNative; unsupported native action: ProduceAttempt |
| `consumer.native-classic-lifecycle` | NATIVE_CLIENT | refused | unsupported native actor role: CONSUMER; unsupported native action: AwaitValues; unsupported native action: CommitConsumed |
| `consumer.native-coordinator-move` | NATIVE_CLIENT | refused | unsupported native actor role: CONSUMER; unsupported native action: AwaitValues; unsupported native action: CommitConsumed |
| `consumer.retired-generation-late-heartbeat` | EXACT_WIRE | refused | unsupported native actor role: CLASSIC_GROUP_WIRE; unsupported native action: GroupExchange; unsupported native action: MemberRequest; unsupported native action: AwaitMemberRequest |
| `consumer.static-member-intervention` | NATIVE_CLIENT | refused | external interventions and barriers need explicit consumer control; unsupported native actor role: CONSUMER; unsupported native action: AwaitValues |
| `consumer.subscription-all-partitions` | NATIVE_CLIENT | refused | unsupported native actor role: SUBSCRIBED_CONSUMER |
| `consumer.transactional-offset-stability` | EXACT_WIRE | refused | unsupported native actor role: CLASSIC_GROUP_WIRE; unsupported native actor role: CLASSIC_TRANSACTION_WIRE; unsupported native action: GroupExchange; unsupported native action: TransactionExchange; unsupported native action: StageTransactionalOffset; unsupported native action: StableOffsetFetch |
| `coordinator.ordered-directory-batches` | EXACT_WIRE | executable |  |
| `coordinator.share-partition-isolation` | EXACT_WIRE | refused | unsupported native action: ShareCoordinatorLookup |
| `fetch.abandoned-native-poll` | NATIVE_CLIENT | refused | external interventions and barriers need explicit consumer control; unsupported native actor role: SUBSCRIBED_CONSUMER; unsupported native action: OpenAbandonablePoll; unsupported native action: ResetAbandonablePoll |
| `fetch.compaction-offset-gaps` | NATIVE_CLIENT | executable |  |
| `fetch.concurrent-reader-sessions` | NATIVE_CLIENT | refused | unsupported native actor role: SUBSCRIBED_CONSUMER |
| `fetch.fenced-epoch-relay` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native action: WireConnect; unsupported native action: WirePartitionRead |
| `fetch.future-epoch-relay` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native action: WireConnect; unsupported native action: WirePartitionRead |
| `fetch.held-response-leader-move` | NATIVE_CLIENT | refused | unsupported native actor role: SUBSCRIBED_CONSUMER; unsupported native action: PollNative |
| `fetch.latest-offset-election` | NATIVE_CLIENT | refused | unsupported native action: AwaitDirectFetch |
| `fetch.live-fenced-epoch` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native action: WireConnect; unsupported native action: WirePartitionRead |
| `fetch.live-inconsistent-topic-id` | NATIVE_CLIENT | refused | the Java consumer does not address Fetch by topic ID here, so the topic-ID error fault is never applied |
| `fetch.live-unknown-topic-id` | NATIVE_CLIENT | refused | the Java consumer does not address Fetch by topic ID here, so the topic-ID error fault is never applied |
| `fetch.retention-mid-read` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native action: WireConnect; unsupported native action: WireListOffset |
| `fetch.retention-reset-policy` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native action: PollRecords; unsupported native action: WireConnect; unsupported native action: WireListOffset |
| `fetch.sequential-reader-sessions` | NATIVE_CLIENT | refused | unsupported native actor role: SUBSCRIBED_CONSUMER |
| `fetch.session-epoch-recovery` | NATIVE_CLIENT | refused | unsupported native actor role: SUBSCRIBED_CONSUMER; unsupported native action: PollNative |
| `fetch.session-id-recovery` | NATIVE_CLIENT | refused | unsupported native actor role: SUBSCRIBED_CONSUMER; unsupported native action: PollNative |
| `fetch.session-partition-move` | NATIVE_CLIENT | refused | unsupported native actor role: SUBSCRIBED_CONSUMER; unsupported native action: PollNative |
| `fetch.session-pause-resume` | NATIVE_CLIENT | refused | unsupported native actor role: SUBSCRIBED_CONSUMER |
| `fetch.session-reuse` | NATIVE_CLIENT | refused | unsupported native actor role: SUBSCRIBED_CONSUMER |
| `fetch.session-topic-id-recovery` | NATIVE_CLIENT | refused | unsupported native actor role: SUBSCRIBED_CONSUMER; unsupported native action: PollNative |
| `fetch.successor-fresh-session` | NATIVE_CLIENT | refused | unsupported native action: PollNative |
| `fetch.triggered-leader-move` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native actor role: SUBSCRIBED_CONSUMER; unsupported native action: WireConnect; unsupported native action: WirePartitionRead |
| `fetch.truncation-reset-policy` | NATIVE_CLIENT | refused | unsupported native action: PollRecords |
| `metadata.absent-leader-recovery` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native action: WireMetadata |
| `metadata.auto-create-transient` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native action: WireMetadata; unsupported native action: OpenDiscovery |
| `metadata.broker-directory-omission` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native producer profile: writer; unsupported native action: WireMetadata |
| `metadata.concurrent-auto-create` | NATIVE_CLIENT | refused | unsupported native action: OpenDiscovery |
| `metadata.controller-advertisement-follow` | EXACT_WIRE | refused | unsupported native action: ControllerExchange |
| `metadata.create-after-discovery` | NATIVE_CLIENT | refused | unsupported native actor role: SUBSCRIBED_CONSUMER; unsupported native action: OpenDiscovery; unsupported native action: PollNative; unsupported native action: AwaitDiscovery |
| `metadata.deleted-subscription-topic` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native actor role: SUBSCRIBED_CONSUMER; unsupported native action: OpenSubscription; unsupported native action: PollTopicRecords; unsupported native action: WireMetadata |
| `metadata.election-window` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native action: WireMetadata |
| `metadata.leader-epoch-history` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native action: CaptureLeaderEpoch; unsupported native action: WireConnect; unsupported native action: EpochEndOffset |
| `metadata.leader-unavailable-recovery` | NATIVE_CLIENT | executable |  |
| `metadata.missing-topic-bounded` | EXACT_WIRE, NATIVE_CLIENT | refused | external interventions and barriers need explicit consumer control; unsupported native action: WireMetadata; unsupported native action: OpenDiscovery |
| `metadata.offline-replica-routing` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native action: WireMetadata |
| `metadata.partition-growth-live-clients` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native actor role: MANUAL_GROUP_CONSUMER; unsupported native action: OpenKeyedProducer; unsupported native action: OpenGroupConsumer; unsupported native action: ProduceKeyed; unsupported native action: PollProduced; unsupported native action: TopicAdmin; unsupported native action: WireMetadata |
| `metadata.pipeline-fifo` | EXACT_WIRE | refused | unsupported native action: MetadataPipeline; unsupported native action: WireMetadata |
| `metadata.pipeline-isolation` | EXACT_WIRE | refused | unsupported native action: MetadataPipeline; unsupported native action: WireMetadata |
| `metadata.topic-incarnation` | EXACT_WIRE, NATIVE_CLIENT | refused | external interventions and barriers need explicit consumer control; unsupported native action: WireConnect; unsupported native action: WireMetadata; unsupported native action: WirePartitionRead |
| `produce.acknowledgment-modes` | EXACT_WIRE | refused | unsupported native action: WireConnect; unsupported native action: WireAcksProduce |
| `produce.acks-all-idempotent-rolls` | NATIVE_CLIENT | executable |  |
| `produce.acks-all-plain-rolls` | NATIVE_CLIENT | executable |  |
| `produce.after-append-replica-shortfall` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native action: WireConnect; unsupported native action: WireProduce |
| `produce.before-apply-disconnect-idempotent` | NATIVE_CLIENT | executable |  |
| `produce.before-apply-disconnect-plain` | NATIVE_CLIENT | executable |  |
| `produce.compressed-leader-roll-gzip` | NATIVE_CLIENT | executable |  |
| `produce.compressed-leader-roll-lz4` | NATIVE_CLIENT | executable |  |
| `produce.compressed-leader-roll-snappy` | NATIVE_CLIENT | executable |  |
| `produce.compressed-leader-roll-zstd` | NATIVE_CLIENT | executable |  |
| `produce.crash-after-apply-election` | NATIVE_CLIENT | refused | unsupported native actor role: SUBSCRIBED_CONSUMER; unsupported native action: PollRecords |
| `produce.delivery-timeout-outage` | NATIVE_CLIENT | refused | unsupported native producer profile: writer; unsupported native action: ProduceAttempt |
| `produce.duplicate-sequence-relay` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native action: WireConnect; unsupported native action: WireProduce |
| `produce.existing-client-leader-move` | NATIVE_CLIENT | executable |  |
| `produce.first-init-loss-unknown-id` | NATIVE_CLIENT | refused | unsupported native producer profile: writer |
| `produce.graceful-leader-restart` | NATIVE_CLIENT | refused | unsupported native actor role: SUBSCRIBED_CONSUMER; unsupported native action: ProduceAttempt; unsupported native action: PollNative |
| `produce.held-head-pipeline` | NATIVE_CLIENT | executable |  |
| `produce.inflight-backend-disconnect` | NATIVE_CLIENT | refused | unsupported native action: OpenRawProducer; unsupported native action: StartRawProduce; unsupported native action: AwaitRawProduce; unsupported native action: CheckRawConnection |
| `produce.invalid-epoch-recovery` | NATIVE_CLIENT | refused | unsupported native action: ProduceAttempt |
| `produce.leader-outage-bootstrap-up` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native action: WireMetadata; unsupported native action: ProduceAttempt |
| `produce.leader-recovery-intervention` | NATIVE_CLIENT | refused | external interventions and barriers need explicit consumer control |
| `produce.mixed-topic-outcomes` | EXACT_WIRE | refused | unsupported native action: WireConnect; unsupported native action: WireMetadata; unsupported native action: WireBatchProduce |
| `produce.native-all-broker-outage` | NATIVE_CLIENT | refused | unsupported native actor role: SUBSCRIBED_CONSUMER; unsupported native action: ProduceAttempt |
| `produce.native-broker-outage` | NATIVE_CLIENT | refused | unsupported native actor role: SUBSCRIBED_CONSUMER; unsupported native action: ProduceAttempt |
| `produce.non-transactional-init` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native action: EstablishRouting; unsupported native action: WireInitProducerId |
| `produce.oversized-terminal` | NATIVE_CLIENT | executable |  |
| `produce.repeated-leader-flips` | NATIVE_CLIENT | executable |  |
| `produce.replica-shortfall-before-apply` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native producer profile: native; unsupported native action: WireConnect; unsupported native action: WireProduce |
| `produce.sequence-error-route-stability` | NATIVE_CLIENT | refused | external interventions and barriers need explicit consumer control |
| `produce.spurious-unknown-topic` | NATIVE_CLIENT | refused | unsupported native action: ProduceAttempt |
| `produce.stale-leader-answer` | NATIVE_CLIENT | executable |  |
| `produce.topic-authorization-isolation` | NATIVE_CLIENT | executable |  |
| `produce.two-topic-leader-move` | NATIVE_CLIENT | executable |  |
| `produce.unknown-producer-recovery` | NATIVE_CLIENT | executable |  |
| `protocol.unknown-tag-equivalence` | EXACT_WIRE | refused | unsupported native action: ProtocolProbePair |
| `transaction.abortable-end-recovery` | NATIVE_CLIENT | refused | external interventions and barriers need explicit consumer control; unsupported native action: FinalizedFeature |
| `transaction.abortable-produce-recovery` | NATIVE_CLIENT | refused | external interventions and barriers need explicit consumer control; unsupported native action: FinalizedFeature |
| `transaction.acknowledged-abort-finality` | NATIVE_CLIENT | executable |  |
| `transaction.broker-timeout-recovery` | NATIVE_CLIENT | executable |  |
| `transaction.classic-coordinator-move` | NATIVE_CLIENT | refused | unsupported native action: ReadTopics |
| `transaction.classic-offset-atomicity` | NATIVE_CLIENT | refused | unsupported native actor role: GROUP_TRANSACTION; unsupported native action: SeedRecord; unsupported native action: ProcessOne |
| `transaction.classic-protocol-order` | NATIVE_CLIENT | executable |  |
| `transaction.competing-producer-fencing` | NATIVE_CLIENT | executable |  |
| `transaction.concurrent-transactions-retry` | NATIVE_CLIENT | executable |  |
| `transaction.coordinator-discovery` | EXACT_WIRE, NATIVE_CLIENT | refused | unsupported native action: LookupCoordinator; unsupported native action: InitAtCoordinator |
| `transaction.coordinator-restart-abort` | NATIVE_CLIENT | executable |  |
| `transaction.coordinator-restart-atomicity` | NATIVE_CLIENT | refused | unsupported native action: ResolveTransaction; unsupported native action: SettleTransaction; unsupported native action: RecoverTransaction |
| `transaction.end-abort-response-loss` | NATIVE_CLIENT | executable |  |
| `transaction.end-commit-response-loss` | NATIVE_CLIENT | executable |  |
| `transaction.enrol-response-loss` | NATIVE_CLIENT | executable |  |
| `transaction.group-coordinator-move-atomicity` | NATIVE_CLIENT | refused | unsupported native actor role: GROUP_TRANSACTION; unsupported native action: SeedRecord; unsupported native action: ProcessOne; unsupported native action: ResolveTransaction; unsupported native action: RecoverTransaction |
| `transaction.implicit-offset-atomicity` | NATIVE_CLIENT | refused | unsupported native actor role: GROUP_TRANSACTION; unsupported native action: FinalizedFeature; unsupported native action: SeedRecord; unsupported native action: ProcessOne |
| `transaction.implicit-protocol-order` | NATIVE_CLIENT | refused | unsupported native action: FinalizedFeature |
| `transaction.init-response-loss` | NATIVE_CLIENT | refused | Java initTransactions() is synchronous: a withheld InitProducerId response blocks the actor before the control lane can release it |
| `transaction.invalid-epoch-end` | NATIVE_CLIENT | refused | unsupported native action: ProduceAttempt |
| `transaction.invalid-epoch-enrol` | NATIVE_CLIENT | refused | unsupported native action: ProduceAttempt |
| `transaction.invalid-state-end` | NATIVE_CLIENT | refused | unsupported native action: ProduceAttempt |
| `transaction.invalid-state-enrol` | NATIVE_CLIENT | refused | unsupported native action: ProduceAttempt |
| `transaction.leader-crash-atomicity` | NATIVE_CLIENT | refused | unsupported native action: ResolveTransaction; unsupported native action: SettleTransaction |
| `transaction.multi-partition-leader-move` | NATIVE_CLIENT | executable |  |
| `transaction.native-produce-identity` | NATIVE_CLIENT | refused | unsupported native action: ObserveProducerIdentity |
| `transaction.overlapping-init-fencing` | EXACT_WIRE | refused | unsupported native actor role: CLASSIC_TRANSACTION_WIRE; unsupported native action: TransactionExchange; unsupported native action: StartTransactionInit; unsupported native action: AwaitTransactionInit; unsupported native action: ProbeSupersededTransaction |
| `transaction.producer-fenced-end` | NATIVE_CLIENT | refused | unsupported native action: ProduceAttempt |
| `transaction.producer-fenced-enrol` | NATIVE_CLIENT | refused | unsupported native action: ProduceAttempt |
| `transaction.rejected-end-reuse` | NATIVE_CLIENT | executable |  |
| `transaction.unknown-producer-recovery` | NATIVE_CLIENT | refused | unsupported native action: ResolveTransaction; unsupported native action: SettleTransaction; unsupported native action: RecoverTransaction |
| `transaction.wire-commit-abort-continuity` | EXACT_WIRE | refused | unsupported native actor role: CLASSIC_TRANSACTION_WIRE; unsupported native action: TransactionExchange |
| `transaction.wire-competing-sockets` | EXACT_WIRE | refused | unsupported native actor role: CLASSIC_TRANSACTION_WIRE; unsupported native action: TransactionExchange |
| `transaction.wire-fenced-end-relay` | EXACT_WIRE | refused | unsupported native actor role: CLASSIC_TRANSACTION_WIRE; unsupported native action: TransactionExchange |
| `transaction.wire-repeated-abort` | EXACT_WIRE | refused | unsupported native actor role: CLASSIC_TRANSACTION_WIRE; unsupported native action: TransactionExchange |
| `transaction.wire-unknown-producer-reinit` | EXACT_WIRE | refused | unsupported native actor role: CLASSIC_TRANSACTION_WIRE; unsupported native action: TransactionExchange |
| `transaction.wire-wrong-epoch-recovery` | EXACT_WIRE | refused | unsupported native actor role: CLASSIC_TRANSACTION_WIRE; unsupported native action: TransactionExchange |

<!-- END GENERATED COVERAGE -->
