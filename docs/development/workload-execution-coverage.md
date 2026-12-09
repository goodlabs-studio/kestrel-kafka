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

A refusal is a statement that this executor cannot do the plan faithfully, not that the plan is wrong. Each reason is prefixed with its kind (`[not implemented]`, `[client limit]`, `[kfake qualification]` or `[consumer binding]`), so that a restriction that only reflects what has been qualified so far is never mistaken for a limit of Java or Kafka. The kinds, each with a different remedy:

* **Not yet implemented, implementable with the Java client or exact wire.** The action is named in the reason (`[not implemented] unsupported native action: X`). These are the work that remains in #338; the order is driven by how many plans each unlocks.
* **The Java client cannot express the declared behaviour (`[client limit]`).** Examples: a subscription without a consumer group, forcing a Metadata exchange the client would answer from its cache. A synchronous client call is not by itself such a limit: `initTransactions()` blocks, but the executor runs it on an owned operation when a plan queues work and reaches a checkpoint while the identity response is held, so that plan is executed. The executor refuses rather than substitute different wire behaviour. These plans need a different native client binding, supplied through `startExternal` or a consumer-provided `ActorExecutor`.
* **kfake qualification restriction (`[kfake qualification]`).** The plan was run on the kfake sidecar and its declared fault or timing was not reproduced, or kfake itself fails the exchange. This is a statement about that backend and about what has been established, not a proven limit of the Java client or of Kafka: the cause is often not established, and the plan may well pass on real Kafka. These refusals are applied to the kfake target only (`NativeActorSupport.blockers` checks the target): on any other target the plan is admitted with no qualification claim, so that it can be qualified there, and admission is not support. They are to be re-examined when real-Kafka qualification runs, not treated as permanent.
* **Consumer-owned external intervention (`[consumer binding]`).** Plans that need the product under test to be acted on (restarts, configuration, listener changes) need the consumer to supply that intervention; a generic executor cannot.

## Real Kafka applicability

The executor admits more plans on a target other than kfake (the `[kfake qualification]` restrictions are scoped to kfake), but admission is not applicability: the backend must advertise what the plan's scenario requires. `RealKafkaActorExecutorTest.applicability` (opt-in, tagged `real-kafka`; it starts no broker) compares, for every plan the executor admits on the `kafka` target, the scenario's required capabilities with what the real Kafka backend advertises, and writes the result to `build/real-kafka-actor-applicability.tsv`.

Measured on this branch: of 162 actor plans the executor refuses 51 on the `kafka` target and admits 111, and **none of the 111 can run on the real Kafka backend**, because it does not advertise capabilities they need. The most frequent gaps are `state.guarantee.at-least-frontier` (101 plans), `state.read.topology` (58), `observation.field.response-written.errors` (58), `cluster.mutation` (55), `cluster.mutation.move-leader` (36) and several request-observation fields; one plan needs more than the one broker the backend fronts. A run on it ends `Unsupported` at preflight, before anything is provisioned, so the actor catalogue is qualified on kfake only, and a plan restricted on kfake cannot be re-examined on real Kafka until that backend advertises the missing capabilities. That is a backend change, not an executor limit, and it is not part of #338.

Qualifying a plan on real Kafka is a separate, explicit act: `./gradlew :kestrel-tests:kfake-backend:realKafkaActorQualification -PrealKafkaPlans=<plan-id>[,...]` (needs Docker) requires a Passed verdict with judged evidence for each named plan and fails when none is named or a plan cannot run. It is not part of `realKafkaConformance`, which keeps only experiments the documented capabilities can satisfy.

## Blocker analysis

Tracked is not the same as demonstrably blocked. This section keeps three things apart: what was **observed**, what is **established** from it, and what is only a **hypothesis**. Aggregate counts are not kept here: the generated **Refusal breakdown** under the table is derived from the same admission and cannot drift. It shows that implementing the remaining unimplemented operations in isolation admits almost nothing (only one plan is refused for an unimplemented operation alone), and that the plans carrying only a kfake restriction are a minority of those carrying any kfake restriction. An earlier statement that kfake changes would unblock "about 28" plans was wrong.

**Method.** Each plan whose only refusal is a kfake restriction was run through the executor and the sidecar with the restriction bypassed by a throwaway wrapper (not committed, never counted as support). Separately, the Java consumer was driven directly against the sidecar with a request-observation probe, because a run that ends at a step deadline retains no trace. The probe records every request the client sends: its version, the partitions it names and its fetch session.

| Plan | Observed | Established | Hypothesis, not established |
|---|---|---|---|
| `admin.multi-resource-create-topics`, `admin.not-controller-recovery` | `NullPointerException: ... "configs" is null` in the Java Admin client | kfake builds the CreateTopics response configuration list only from entries (`third_party/kfake/19_create_topics.go`), so a topic created without configuration is answered with a null array (#379) | That Apache Kafka never answers a null list (not re-verified against a live broker) |
| `consumer.group-retention-disconnected` | `KafkaException: Unexpected error in fetch offset response: The group id does not exist.` | The Java consumer treats GROUP_ID_NOT_FOUND on its first OffsetFetch as fatal (#410) | That Apache Kafka answers this request without an error (not re-verified) |
| `consumer.isolated-coordinator-move` | The Heartbeat fault was applied (`fault-applied:move=1` passed) but no Heartbeat response with error 16 was attributable in the declared window | The Java consumer heartbeats every 3 s (measured: +3011, +6011, +9015, +12029 ms after the first request); the plan declares no heartbeat profile for its dynamic member | That the cadence alone, rather than how the response is attributed, explains the missing response |
| `fetch.live-fenced-epoch`, `fetch.live-unknown-topic-id`, `fetch.live-inconsistent-topic-id` | `DEADLINE_EXCEEDED` waiting for the second fault (`fetch-error-2`) to be applied | The Java 3.9.0 consumer sends **Fetch v17 (addressed by topic ID)** to kfake, so an earlier recorded claim that it does not address Fetch by topic ID was wrong. After its first two Fetches every later Fetch names **no partition** (measured: sessions 2 to 12 carry an empty partition list), so a selector that names the partition has nothing to match until the client names it again | Whether and when the client names the partition again after an injected error, and so whether the second occurrence can ever match |
| `fetch.truncation-reset-policy` | `DEADLINE_EXCEEDED` waiting for the truncating answer to be matched | The declared fault never matched | Client, matcher, workload or backend: the request stream of this plan was not captured. The same partition-less incremental Fetch behaviour is a candidate, not a finding |
| `fetch.successor-fresh-session` | Passed 5 of 6 runs; the sixth ended `DEADLINE_EXCEEDED` waiting for an incremental Fetch on broker 0 | Intermittent, so not qualified; its restriction stays | Whether the intermittence comes from client polling, session state transitions, broker responses or how the executor drives the poll |

Of these, only the two admin plans and `consumer.group-retention-disconnected` have an established kfake behaviour that blocks them. The rest are unexplained or are specification gaps, and none of them needs permission to modify kfake to investigate.

**Admission restrictions that were broader than the evidence.** The native CreateTopics restriction no longer applies to a `TopicAdmin` exact controller route, which does not use the Admin client; a native controller-routed `ControllerExchange` that creates keeps it, because that action is a native CreateTopics. The manual-group-consumer restriction now applies only when no earlier action of the plan commits offsets for the member's group before the member first uses it, which is the situation shown to fail; both catalogue plans that carry it still do. The `DIRECT_CONTROLLER` administration route is recorded as an unimplemented operation that needs a control endpoint, separate from the consumer target, that the executor is not given (it receives bootstrap addresses only). Whether the framework or the consumer should supply that endpoint is not established, and no public API is proposed here.

**Proposals (not authorised, nothing implemented; each needs its own ADR-0018 authorisation and a differential check against Apache Kafka first):**

* #379. Two fidelity levels must be kept apart. *Interoperability:* a non-nil empty configuration list when the topic has none, enough for the Java Admin client to decode the response. *Fidelity:* the effective topic configuration entries (defaults, sources, per-entry semantics) that Apache Kafka returns. The proposal must say which it needs, distinguish successful creation, validation-only requests and per-topic errors, and not initialise every entry indiscriminately, since an absent list can mean different things for different outcomes. The interoperability level may be enough for the blocked experiments; that is to be shown, not assumed.
* #410. The conditions that matter must not be collapsed into one change: a group that has never existed, a group that exists but has never committed, a group with committed offsets, a group that was deleted, a request naming explicit partitions, a request for all offsets, and the legacy versus the batched OffsetFetch. The change must be scoped to the request versions and group state the failing Java consumer actually produces (a manual group consumer's first OffsetFetch for a group with no coordinator state). It must not suppress GROUP_ID_NOT_FOUND generally, and a synthetic committed offset is not an acceptable workaround, because it changes the experiment's initial state.

**Open investigations** (no kfake authorisation needed): capture the request stream of the truncation plan and of the fetch-fault plans through an injected error, to separate client, executor, matcher and backend; capture where the Heartbeat response goes in the isolated-coordinator plan and decide whether that plan should declare a heartbeat profile; and run the successor-fresh-session plan repeatedly, with its request stream, to explain the intermittent miss.

**Client routes (assessment only).** The client-limit plans split into intrinsic Java API differences (a subscription without a group, per-request throttle observation), behaviour a newer client may provide (KIP-890 implicit enrolment, which the pinned 3.9.0 client does not use), configuration the actor model may already express (the heartbeat and session timing of a member, a producer delivery timeout, where a plan declares it) and behaviour that is another client's (franz-go minimum metadata refresh age, counted unknown-topic retries). A client upgrade and a managed franz-go executor are separate architectural decisions that preserve Java-owned orchestration and the typed evidence contracts; neither is started.

## Evidence limits

An executable plan has passed on **kfake** with the Apache Kafka Java client at the repository's pinned version. That is not real-Kafka fidelity: ADR-0009's conformance catalogue records which scenarios are reproduced against Apache Kafka, and none of the plans here is promoted by this table. Client acknowledgements and typed claims are never independent evidence; every verdict comes from the host's witnesses and oracles.

## Java and remote parity

`ManagedHostWorkflowTest` runs **every** plan the executor admits through the remote host and requires a Passed verdict, judged evidence and the typed completion. The host exports each receipt family the executor produces (control-lane snapshots, refused commits, exact Metadata, native administration). A plan admitted without host export would be refused by the host before provisioning, never run or passed remotely; such a plan must be named in the test's pinned set, which is empty.

## Tracked blockers

Every refusal reason maps to an issue, and the inventory test fails if one does not. The last column of the table names the issues for each plan.

| Blocker | Issue |
|---|---|
| Subscribed-consumer plans need a groupless-subscription native binding | #359 |
| External-native runtime plans need consumer-provided bindings | #360 |
| Plans needing external interventions (and static membership) need consumer control | #361 |
| Held InitProducerId, topic-ID Fetch, fenced-epoch, heartbeat-window and group-expiry behaviour the Java client cannot express or reproduce | #362 |
| Umbrella for the implementable operations below | #363 |
| franz-go-specific producer profiles | #372 |
| ProduceAttempt variants | #373 |
| PollRecords/PollNative error policies | #374 |
| Remaining exact-wire operations | #375 |
| Group transactions, offset staging, transaction resolution | #376 |
| Coordinator discovery, binding, batched offsets | #377 |
| Remaining native client operations | #378 |
| kfake CreateTopics response (Java Admin client NPE; needs ADR-0018 decision) | #379 |

## Inventory

<!-- BEGIN GENERATED COVERAGE -->

162 default actor plans: **102 executable** by the Java native executor, 60 refused.

| Plan | Obligations | Java native executor | Reasons refused | Tracked in |
|---|---|---|---|---|
| `admin.expand-alter-topic` | EXACT_WIRE | executable |  |  |
| `admin.multi-resource-create-topics` | EXACT_WIRE | refused | [kfake qualification] native CreateTopics against kfake: a topic created without configuration is answered with a null configuration list (kfake builds the list only when there are entries) and the Java Admin client fails with a NullPointerException decoding it (#379; a kfake change needs its own ADR-0018 authorisation) | #379 |
| `admin.multi-resource-delete-topics` | EXACT_WIRE | executable |  |  |
| `admin.not-controller-recovery` | EXACT_WIRE, NATIVE_CLIENT | refused | [kfake qualification] native CreateTopics against kfake: a topic created without configuration is answered with a null configuration list (kfake builds the list only when there are entries) and the Java Admin client fails with a NullPointerException decoding it (#379; a kfake change needs its own ADR-0018 authorisation) | #379 |
| `admin.validate-only` | EXACT_WIRE | refused | [not implemented] exact controller administration route (CONTROLLER) is not executed; [not implemented] exact controller administration route (DIRECT_CONTROLLER) needs a control endpoint, separate from the consumer target, that the executor is not given (it receives bootstrap addresses only); whether the framework or the consumer should supply it is not established | #375 |
| `authorization.scoped-topic-batch` | NATIVE_CLIENT | refused | [consumer binding] external interventions and barriers need explicit consumer control: the plan names checkpoints at which the consumer acts on the system under test and signals, which a generic executor cannot do; [not implemented] unsupported native action: ScopedTopicExchange | #361, #375 |
| `client.broker-incarnation-recovery` | NATIVE_CLIENT | refused | [client limit] writer requires a minimum metadata refresh age; the Java producer has no setting that states a minimum interval between refreshes (metadata.max.age.ms is a maximum; retry.backoff.ms paces refreshes only after a failure), so the declared refresh behaviour is not reproduced faithfully; [not implemented] explicit idempotent delivery timeout of writer (delivery.timeout.ms) is not qualified; [not implemented] unsupported native action: OpenDirectConsumer; [kfake qualification] tolerated consumer-error poll policy ANY is not executed on kfake: the plans declaring it did not pass there (truncation fault never matched) | #372, #362, #378, #374 |
| `client.broker-retirement-recovery` | NATIVE_CLIENT | refused | [client limit] writer requires a minimum metadata refresh age; the Java producer has no setting that states a minimum interval between refreshes (metadata.max.age.ms is a maximum; retry.backoff.ms paces refreshes only after a failure), so the declared refresh behaviour is not reproduced faithfully; [not implemented] explicit idempotent delivery timeout of writer (delivery.timeout.ms) is not qualified; [not implemented] unsupported native action: OpenDirectConsumer; [kfake qualification] tolerated consumer-error poll policy ANY is not executed on kfake: the plans declaring it did not pass there (truncation fault never matched) | #372, #362, #378, #374 |
| `client.java37-broker-roll` | CONSUMER_OWNED | refused | [consumer binding] unsupported native actor role: EXTERNAL_NATIVE (the actor is a client of another library or language in the consumer's own runtime, supplied through startExternal; this executor drives only the Java client); [consumer binding] unsupported native action: ExternalOpen (it drives a client in the consumer's own runtime); [consumer binding] unsupported native action: ExternalSend (it drives a client in the consumer's own runtime); [consumer binding] unsupported native action: ExternalFinish (it drives a client in the consumer's own runtime) | #360 |
| `client.java4-broker-roll` | CONSUMER_OWNED, EXACT_WIRE | refused | [consumer binding] unsupported native actor role: EXTERNAL_NATIVE (the actor is a client of another library or language in the consumer's own runtime, supplied through startExternal; this executor drives only the Java client); [not implemented] unsupported native action: ProbeApiVersions; [consumer binding] unsupported native action: ExternalOpen (it drives a client in the consumer's own runtime); [consumer binding] unsupported native action: ExternalSend (it drives a client in the consumer's own runtime); [consumer binding] unsupported native action: ExternalFinish (it drives a client in the consumer's own runtime) | #360 |
| `client.librdkafka-broker-roll` | CONSUMER_OWNED, EXACT_WIRE | refused | [consumer binding] unsupported native actor role: EXTERNAL_NATIVE (the actor is a client of another library or language in the consumer's own runtime, supplied through startExternal; this executor drives only the Java client); [not implemented] unsupported native action: ProbeApiVersions; [consumer binding] unsupported native action: ExternalOpen (it drives a client in the consumer's own runtime); [consumer binding] unsupported native action: ExternalSend (it drives a client in the consumer's own runtime); [consumer binding] unsupported native action: ExternalFinish (it drives a client in the consumer's own runtime) | #360 |
| `client.native-version-broker-roll` | NATIVE_CLIENT | refused | [client limit] writer requires a minimum metadata refresh age; the Java producer has no setting that states a minimum interval between refreshes (metadata.max.age.ms is a maximum; retry.backoff.ms paces refreshes only after a failure), so the declared refresh behaviour is not reproduced faithfully; [not implemented] explicit idempotent delivery timeout of writer (delivery.timeout.ms) is not qualified; [not implemented] unsupported native action: OpenDirectConsumer; [kfake qualification] tolerated consumer-error poll policy ANY is not executed on kfake: the plans declaring it did not pass there (truncation fault never matched) | #372, #362, #378, #374 |
| `client.new-broker-discovery` | NATIVE_CLIENT | refused | [client limit] writer requires a minimum metadata refresh age; the Java producer has no setting that states a minimum interval between refreshes (metadata.max.age.ms is a maximum; retry.backoff.ms paces refreshes only after a failure), so the declared refresh behaviour is not reproduced faithfully; [not implemented] explicit idempotent delivery timeout of writer (delivery.timeout.ms) is not qualified; [not implemented] unsupported native action: OpenDirectConsumer; [kfake qualification] tolerated consumer-error poll policy ANY is not executed on kfake: the plans declaring it did not pass there (truncation fault never matched) | #372, #362, #378, #374 |
| `client.sarama-broker-roll` | CONSUMER_OWNED | refused | [consumer binding] unsupported native actor role: EXTERNAL_NATIVE (the actor is a client of another library or language in the consumer's own runtime, supplied through startExternal; this executor drives only the Java client); [consumer binding] unsupported native action: ExternalOpen (it drives a client in the consumer's own runtime); [consumer binding] unsupported native action: ExternalSend (it drives a client in the consumer's own runtime); [consumer binding] unsupported native action: ExternalFinish (it drives a client in the consumer's own runtime) | #360 |
| `client.throttle-response-and-recovery` | EXACT_WIRE, NATIVE_CLIENT | refused | [not implemented] unsupported native action: WireThrottleProbe; [client limit] unsupported native action: NativeTimedProduce (the Java producer exposes no public per-request throttle observation, only windowed metrics) | #375 |
| `consumer.applied-commit-timeout-retained` | EXACT_WIRE, NATIVE_CLIENT | executable |  |  |
| `consumer.classic-wire-lifecycle` | EXACT_WIRE, NATIVE_CLIENT | executable |  |  |
| `consumer.commit-coordinator-loading` | NATIVE_CLIENT | executable |  |  |
| `consumer.commit-unavailable-isolation` | NATIVE_CLIENT | executable |  |  |
| `consumer.concurrent-produce-poll` | NATIVE_CLIENT | refused | [client limit] unsupported native actor role: SUBSCRIBED_CONSUMER (an ungrouped topic subscription is a franz-go behaviour; the Java consumer cannot subscribe without a group, so it cannot be executed faithfully); [not implemented] unsupported native action: StartPollWindow; [not implemented] unsupported native action: JoinPollWindow | #359 |
| `consumer.cooperative-member-churn` | NATIVE_CLIENT | executable |  |  |
| `consumer.coordinator-loading-retained` | EXACT_WIRE, NATIVE_CLIENT | executable |  |  |
| `consumer.coordinator-move-commit` | EXACT_WIRE, NATIVE_CLIENT | executable |  |  |
| `consumer.coordinator-move-fetch` | EXACT_WIRE, NATIVE_CLIENT | executable |  |  |
| `consumer.coordinator-move-join` | EXACT_WIRE, NATIVE_CLIENT | executable |  |  |
| `consumer.coordinator-move-leave` | EXACT_WIRE, NATIVE_CLIENT | executable |  |  |
| `consumer.coordinator-move-sync` | EXACT_WIRE, NATIVE_CLIENT | executable |  |  |
| `consumer.coordinator-outage-expiry` | NATIVE_CLIENT | refused | [client limit] group expiry within PT45S cannot be met by a Java consumer with its default 45 s session timeout, which the plan does not override (run on kfake with the boundary case of a 45 s wait admitted, the group did not expire within it in three of three runs) | #362 |
| `consumer.coordinator-unavailable-rediscovery` | EXACT_WIRE, NATIVE_CLIENT | executable |  |  |
| `consumer.departed-offset-commit` | EXACT_WIRE | refused | [consumer binding] external interventions and barriers need explicit consumer control: the plan names checkpoints at which the consumer acts on the system under test and signals, which a generic executor cannot do; [not implemented] unsupported native action: OffsetRequest | #361, #377 |
| `consumer.duplicate-static-fencing` | NATIVE_CLIENT | executable |  |  |
| `consumer.explicit-member-leave` | NATIVE_CLIENT | executable |  |  |
| `consumer.group-authorization-retained` | EXACT_WIRE, NATIVE_CLIENT | executable |  |  |
| `consumer.group-capacity-retained` | EXACT_WIRE | executable |  |  |
| `consumer.group-retention-disconnected` | NATIVE_CLIENT | refused | [kfake qualification] a manual group consumer's first OffsetFetch for a group that has never committed is answered GROUP_ID_NOT_FOUND by kfake, which the pinned Java client treats as fatal (#410); no earlier action of the plan commits offsets for group orders-reset | #410 |
| `consumer.isolated-coordinator-move` | NATIVE_CLIENT | refused | [kfake qualification] the native Java consumer's own heartbeat cadence did not produce the declared refused Heartbeat response in its window (cause not established) | #362 |
| `consumer.late-join-after-removal` | EXACT_WIRE | executable |  |  |
| `consumer.live-illegal-generation` | NATIVE_CLIENT | executable |  |  |
| `consumer.live-rebalance-in-progress` | NATIVE_CLIENT | executable |  |  |
| `consumer.live-unknown-member` | NATIVE_CLIENT | executable |  |  |
| `consumer.membership-errors-then-move` | NATIVE_CLIENT | executable |  |  |
| `consumer.mixed-coordinator-discovery` | EXACT_WIRE, NATIVE_CLIENT | executable |  |  |
| `consumer.mixed-offset-fetch` | EXACT_WIRE, NATIVE_CLIENT | executable |  |  |
| `consumer.native-broker-outage` | NATIVE_CLIENT | refused | [client limit] unsupported native actor role: SUBSCRIBED_CONSUMER (an ungrouped topic subscription is a franz-go behaviour; the Java consumer cannot subscribe without a group, so it cannot be executed faithfully); [kfake qualification] tolerated consumer errors in a native poll are not executed on kfake: the declaring plan did not pass there (no incremental Fetch observed) | #359, #374 |
| `consumer.native-classic-lifecycle` | NATIVE_CLIENT | executable |  |  |
| `consumer.native-coordinator-move` | NATIVE_CLIENT | executable |  |  |
| `consumer.retired-generation-late-heartbeat` | EXACT_WIRE | executable |  |  |
| `consumer.static-member-intervention` | NATIVE_CLIENT | refused | [consumer binding] external interventions and barriers need explicit consumer control: the plan names checkpoints at which the consumer acts on the system under test and signals, which a generic executor cannot do | #361 |
| `consumer.subscription-all-partitions` | NATIVE_CLIENT | refused | [client limit] unsupported native actor role: SUBSCRIBED_CONSUMER (an ungrouped topic subscription is a franz-go behaviour; the Java consumer cannot subscribe without a group, so it cannot be executed faithfully) | #359 |
| `consumer.transactional-offset-stability` | EXACT_WIRE | executable |  |  |
| `coordinator.ordered-directory-batches` | EXACT_WIRE | executable |  |  |
| `coordinator.share-partition-isolation` | EXACT_WIRE | executable |  |  |
| `fetch.abandoned-native-poll` | NATIVE_CLIENT | refused | [consumer binding] external interventions and barriers need explicit consumer control: the plan names checkpoints at which the consumer acts on the system under test and signals, which a generic executor cannot do; [client limit] unsupported native actor role: SUBSCRIBED_CONSUMER (an ungrouped topic subscription is a franz-go behaviour; the Java consumer cannot subscribe without a group, so it cannot be executed faithfully); [not implemented] unsupported native action: OpenAbandonablePoll; [not implemented] unsupported native action: ResetAbandonablePoll | #361, #359, #378 |
| `fetch.compaction-offset-gaps` | NATIVE_CLIENT | executable |  |  |
| `fetch.concurrent-reader-sessions` | NATIVE_CLIENT | refused | [client limit] unsupported native actor role: SUBSCRIBED_CONSUMER (an ungrouped topic subscription is a franz-go behaviour; the Java consumer cannot subscribe without a group, so it cannot be executed faithfully) | #359 |
| `fetch.fenced-epoch-relay` | EXACT_WIRE, NATIVE_CLIENT | executable |  |  |
| `fetch.future-epoch-relay` | EXACT_WIRE, NATIVE_CLIENT | executable |  |  |
| `fetch.held-response-leader-move` | NATIVE_CLIENT | refused | [client limit] unsupported native actor role: SUBSCRIBED_CONSUMER (an ungrouped topic subscription is a franz-go behaviour; the Java consumer cannot subscribe without a group, so it cannot be executed faithfully); [kfake qualification] tolerated consumer errors in a native poll are not executed on kfake: the declaring plan did not pass there (no incremental Fetch observed) | #359, #374 |
| `fetch.latest-offset-election` | NATIVE_CLIENT | refused | [client limit] unsupported native action: AwaitDirectFetch (the Java consumer exposes no public signal that its first Fetch has been written) | #378 |
| `fetch.live-fenced-epoch` | EXACT_WIRE, NATIVE_CLIENT | refused | [kfake qualification] the declared FENCED_LEADER_EPOCH Fetch fault is not applied the declared number of times to the native Java consumer: its incremental Fetches name no partition after the first two requests (measured), so the selector has nothing to match until the client names the partition again; the cause is not established beyond that | #362 |
| `fetch.live-inconsistent-topic-id` | NATIVE_CLIENT | refused | [kfake qualification] the declared topic ID Fetch error fault is not applied the declared number of times to the native Java consumer: the consumer sends Fetch addressed by topic ID (v17, measured) but after its first two requests its incremental Fetches name no partition, so a selector that names the partition has nothing to match until the client names it again; whether and when it does after an error is not established | #362 |
| `fetch.live-unknown-topic-id` | NATIVE_CLIENT | refused | [kfake qualification] the declared topic ID Fetch error fault is not applied the declared number of times to the native Java consumer: the consumer sends Fetch addressed by topic ID (v17, measured) but after its first two requests its incremental Fetches name no partition, so a selector that names the partition has nothing to match until the client names it again; whether and when it does after an error is not established | #362 |
| `fetch.retention-mid-read` | EXACT_WIRE, NATIVE_CLIENT | executable |  |  |
| `fetch.retention-reset-policy` | EXACT_WIRE, NATIVE_CLIENT | executable |  |  |
| `fetch.sequential-reader-sessions` | NATIVE_CLIENT | refused | [client limit] unsupported native actor role: SUBSCRIBED_CONSUMER (an ungrouped topic subscription is a franz-go behaviour; the Java consumer cannot subscribe without a group, so it cannot be executed faithfully) | #359 |
| `fetch.session-epoch-recovery` | NATIVE_CLIENT | refused | [client limit] unsupported native actor role: SUBSCRIBED_CONSUMER (an ungrouped topic subscription is a franz-go behaviour; the Java consumer cannot subscribe without a group, so it cannot be executed faithfully); [kfake qualification] tolerated consumer errors in a native poll are not executed on kfake: the declaring plan did not pass there (no incremental Fetch observed) | #359, #374 |
| `fetch.session-id-recovery` | NATIVE_CLIENT | refused | [client limit] unsupported native actor role: SUBSCRIBED_CONSUMER (an ungrouped topic subscription is a franz-go behaviour; the Java consumer cannot subscribe without a group, so it cannot be executed faithfully); [kfake qualification] tolerated consumer errors in a native poll are not executed on kfake: the declaring plan did not pass there (no incremental Fetch observed) | #359, #374 |
| `fetch.session-partition-move` | NATIVE_CLIENT | refused | [client limit] unsupported native actor role: SUBSCRIBED_CONSUMER (an ungrouped topic subscription is a franz-go behaviour; the Java consumer cannot subscribe without a group, so it cannot be executed faithfully); [kfake qualification] tolerated consumer errors in a native poll are not executed on kfake: the declaring plan did not pass there (no incremental Fetch observed) | #359, #374 |
| `fetch.session-pause-resume` | NATIVE_CLIENT | refused | [client limit] unsupported native actor role: SUBSCRIBED_CONSUMER (an ungrouped topic subscription is a franz-go behaviour; the Java consumer cannot subscribe without a group, so it cannot be executed faithfully) | #359 |
| `fetch.session-reuse` | NATIVE_CLIENT | refused | [client limit] unsupported native actor role: SUBSCRIBED_CONSUMER (an ungrouped topic subscription is a franz-go behaviour; the Java consumer cannot subscribe without a group, so it cannot be executed faithfully) | #359 |
| `fetch.session-topic-id-recovery` | NATIVE_CLIENT | refused | [client limit] unsupported native actor role: SUBSCRIBED_CONSUMER (an ungrouped topic subscription is a franz-go behaviour; the Java consumer cannot subscribe without a group, so it cannot be executed faithfully); [kfake qualification] tolerated consumer errors in a native poll are not executed on kfake: the declaring plan did not pass there (no incremental Fetch observed) | #359, #374 |
| `fetch.successor-fresh-session` | NATIVE_CLIENT | refused | [kfake qualification] tolerated consumer errors in a native poll are not executed on kfake: the declaring plan did not pass there (no incremental Fetch observed) | #374 |
| `fetch.triggered-leader-move` | EXACT_WIRE, NATIVE_CLIENT | refused | [client limit] unsupported native actor role: SUBSCRIBED_CONSUMER (an ungrouped topic subscription is a franz-go behaviour; the Java consumer cannot subscribe without a group, so it cannot be executed faithfully); [not implemented] unsupported native action: WirePartitionRead | #359, #375 |
| `fetch.truncation-reset-policy` | NATIVE_CLIENT | refused | [kfake qualification] tolerated consumer-error poll policy DATA_LOSS_ONLY is not executed on kfake: the plans declaring it did not pass there (truncation fault never matched) | #374 |
| `metadata.absent-leader-recovery` | EXACT_WIRE, NATIVE_CLIENT | executable |  |  |
| `metadata.auto-create-transient` | EXACT_WIRE, NATIVE_CLIENT | refused | [client limit] writer counts unknown-topic retries; a Java producer has no such count (max.block.ms bounds how long it waits for the topic's metadata); [client limit] writer requires a minimum metadata refresh age; the Java producer has no setting that states a minimum interval between refreshes (metadata.max.age.ms is a maximum; retry.backoff.ms paces refreshes only after a failure), so the declared refresh behaviour is not reproduced faithfully; [not implemented] explicit discovery delivery and metadata-age settings of writer (delivery.timeout.ms, metadata.max.age.ms) are not qualified | #378, #372, #362 |
| `metadata.broker-directory-omission` | EXACT_WIRE, NATIVE_CLIENT | refused | [client limit] producer profile of writer states a produce overhead (client socket time beyond the broker's timeout); the Java producer has one request.timeout.ms bounding both, so the profile is not translated faithfully | #372 |
| `metadata.concurrent-auto-create` | NATIVE_CLIENT | executable |  |  |
| `metadata.controller-advertisement-follow` | EXACT_WIRE | refused | [not implemented] unsupported native action: ControllerExchange (the controller probes are not implemented); [kfake qualification] native CreateTopics against kfake: a topic created without configuration is answered with a null configuration list (kfake builds the list only when there are entries) and the Java Admin client fails with a NullPointerException decoding it (#379; a kfake change needs its own ADR-0018 authorisation) | #377, #379 |
| `metadata.create-after-discovery` | NATIVE_CLIENT | refused | [client limit] unsupported native actor role: SUBSCRIBED_CONSUMER (an ungrouped topic subscription is a franz-go behaviour; the Java consumer cannot subscribe without a group, so it cannot be executed faithfully); [client limit] writer must not auto-create the topic, but a Java producer's Metadata request always permits it (auto-creation is the broker's setting, allow.auto.create.topics is a consumer setting); [client limit] writer counts unknown-topic retries; a Java producer has no such count (max.block.ms bounds how long it waits for the topic's metadata); [client limit] writer requires a minimum metadata refresh age; the Java producer has no setting that states a minimum interval between refreshes (metadata.max.age.ms is a maximum; retry.backoff.ms paces refreshes only after a failure), so the declared refresh behaviour is not reproduced faithfully; [not implemented] explicit discovery delivery and metadata-age settings of writer (delivery.timeout.ms, metadata.max.age.ms) are not qualified; [client limit] reader must not auto-create the topic, but a Java producer's Metadata request always permits it (auto-creation is the broker's setting, allow.auto.create.topics is a consumer setting); [client limit] reader requires a minimum metadata refresh age; the Java producer has no setting that states a minimum interval between refreshes (metadata.max.age.ms is a maximum; retry.backoff.ms paces refreshes only after a failure), so the declared refresh behaviour is not reproduced faithfully; [not implemented] explicit discovery delivery and metadata-age settings of reader (delivery.timeout.ms, metadata.max.age.ms) are not qualified; [kfake qualification] tolerated consumer errors in a native poll are not executed on kfake: the declaring plan did not pass there (no incremental Fetch observed); [not implemented] unsupported native action: AwaitDiscovery | #359, #378, #372, #362, #374 |
| `metadata.deleted-subscription-topic` | EXACT_WIRE, NATIVE_CLIENT | refused | [client limit] unsupported native actor role: SUBSCRIBED_CONSUMER (an ungrouped topic subscription is a franz-go behaviour; the Java consumer cannot subscribe without a group, so it cannot be executed faithfully); [not implemented] unsupported native action: OpenSubscription; [not implemented] unsupported native action: PollTopicRecords | #359 |
| `metadata.election-window` | EXACT_WIRE, NATIVE_CLIENT | executable |  |  |
| `metadata.leader-epoch-history` | EXACT_WIRE, NATIVE_CLIENT | executable |  |  |
| `metadata.leader-unavailable-recovery` | NATIVE_CLIENT | executable |  |  |
| `metadata.missing-topic-bounded` | EXACT_WIRE, NATIVE_CLIENT | refused | [consumer binding] external interventions and barriers need explicit consumer control: the plan names checkpoints at which the consumer acts on the system under test and signals, which a generic executor cannot do; [client limit] writer must not auto-create the topic, but a Java producer's Metadata request always permits it (auto-creation is the broker's setting, allow.auto.create.topics is a consumer setting); [client limit] writer counts unknown-topic retries; a Java producer has no such count (max.block.ms bounds how long it waits for the topic's metadata); [client limit] writer requires a minimum metadata refresh age; the Java producer has no setting that states a minimum interval between refreshes (metadata.max.age.ms is a maximum; retry.backoff.ms paces refreshes only after a failure), so the declared refresh behaviour is not reproduced faithfully; [not implemented] explicit discovery delivery and metadata-age settings of writer (delivery.timeout.ms, metadata.max.age.ms) are not qualified | #361, #378, #372, #362 |
| `metadata.offline-replica-routing` | EXACT_WIRE, NATIVE_CLIENT | executable |  |  |
| `metadata.partition-growth-live-clients` | EXACT_WIRE, NATIVE_CLIENT | refused | [not implemented] unsupported native action: OpenKeyedProducer; [not implemented] unsupported native action: OpenGroupConsumer; [not implemented] unsupported native action: ProduceKeyed; [not implemented] unsupported native action: PollProduced; [not implemented] exact controller administration route (DIRECT_CONTROLLER) needs a control endpoint, separate from the consumer target, that the executor is not given (it receives bootstrap addresses only); whether the framework or the consumer should supply it is not established; [kfake qualification] a manual group consumer's first OffsetFetch for a group that has never committed is answered GROUP_ID_NOT_FOUND by kfake, which the pinned Java client treats as fatal (#410); no earlier action of the plan commits offsets for group orders-group | #378, #375, #410 |
| `metadata.pipeline-fifo` | EXACT_WIRE | executable |  |  |
| `metadata.pipeline-isolation` | EXACT_WIRE | executable |  |  |
| `metadata.topic-incarnation` | EXACT_WIRE, NATIVE_CLIENT | refused | [consumer binding] external interventions and barriers need explicit consumer control: the plan names checkpoints at which the consumer acts on the system under test and signals, which a generic executor cannot do; [not implemented] unsupported native action: WirePartitionRead | #361, #375 |
| `produce.acknowledgment-modes` | EXACT_WIRE | executable |  |  |
| `produce.acks-all-idempotent-rolls` | NATIVE_CLIENT | executable |  |  |
| `produce.acks-all-plain-rolls` | NATIVE_CLIENT | executable |  |  |
| `produce.after-append-replica-shortfall` | EXACT_WIRE, NATIVE_CLIENT | executable |  |  |
| `produce.before-apply-disconnect-idempotent` | NATIVE_CLIENT | executable |  |  |
| `produce.before-apply-disconnect-plain` | NATIVE_CLIENT | executable |  |  |
| `produce.compressed-leader-roll-gzip` | NATIVE_CLIENT | executable |  |  |
| `produce.compressed-leader-roll-lz4` | NATIVE_CLIENT | executable |  |  |
| `produce.compressed-leader-roll-snappy` | NATIVE_CLIENT | executable |  |  |
| `produce.compressed-leader-roll-zstd` | NATIVE_CLIENT | executable |  |  |
| `produce.crash-after-apply-election` | NATIVE_CLIENT | refused | [client limit] unsupported native actor role: SUBSCRIBED_CONSUMER (an ungrouped topic subscription is a franz-go behaviour; the Java consumer cannot subscribe without a group, so it cannot be executed faithfully); [kfake qualification] tolerated consumer-error poll policy ANY is not executed on kfake: the plans declaring it did not pass there (truncation fault never matched) | #359, #374 |
| `produce.delivery-timeout-outage` | NATIVE_CLIENT | refused | [client limit] producer profile of writer states a produce overhead (client socket time beyond the broker's timeout); the Java producer has one request.timeout.ms bounding both, so the profile is not translated faithfully; [not implemented] unsupported native action: ProduceAttempt | #372, #373 |
| `produce.duplicate-sequence-relay` | EXACT_WIRE, NATIVE_CLIENT | executable |  |  |
| `produce.existing-client-leader-move` | NATIVE_CLIENT | executable |  |  |
| `produce.first-init-loss-unknown-id` | NATIVE_CLIENT | refused | [client limit] writer requires retrying a first read that ends in EOF, a franz-go connection behaviour for which the Java client has no stated equivalent setting | #372 |
| `produce.graceful-leader-restart` | NATIVE_CLIENT | refused | [client limit] unsupported native actor role: SUBSCRIBED_CONSUMER (an ungrouped topic subscription is a franz-go behaviour; the Java consumer cannot subscribe without a group, so it cannot be executed faithfully); [kfake qualification] tolerated consumer errors in a native poll are not executed on kfake: the declaring plan did not pass there (no incremental Fetch observed) | #359, #374 |
| `produce.held-head-pipeline` | NATIVE_CLIENT | executable |  |  |
| `produce.inflight-backend-disconnect` | NATIVE_CLIENT | executable |  |  |
| `produce.invalid-epoch-recovery` | NATIVE_CLIENT | executable |  |  |
| `produce.leader-outage-bootstrap-up` | EXACT_WIRE, NATIVE_CLIENT | refused | [not implemented] unsupported native action: WireMetadata; [client limit] a Java producer fails an undeliverable record only when its delivery.timeout.ms (120 s by default) expires; the plan requires a native Produce to fail within seconds and states no client settings, so the failure cannot be reached without choosing configuration the plan does not state | #375, #362 |
| `produce.leader-recovery-intervention` | NATIVE_CLIENT | refused | [consumer binding] external interventions and barriers need explicit consumer control: the plan names checkpoints at which the consumer acts on the system under test and signals, which a generic executor cannot do | #361 |
| `produce.mixed-topic-outcomes` | EXACT_WIRE | executable |  |  |
| `produce.native-all-broker-outage` | NATIVE_CLIENT | refused | [client limit] unsupported native actor role: SUBSCRIBED_CONSUMER (an ungrouped topic subscription is a franz-go behaviour; the Java consumer cannot subscribe without a group, so it cannot be executed faithfully) | #359 |
| `produce.native-broker-outage` | NATIVE_CLIENT | refused | [client limit] unsupported native actor role: SUBSCRIBED_CONSUMER (an ungrouped topic subscription is a franz-go behaviour; the Java consumer cannot subscribe without a group, so it cannot be executed faithfully) | #359 |
| `produce.non-transactional-init` | EXACT_WIRE, NATIVE_CLIENT | executable |  |  |
| `produce.oversized-terminal` | NATIVE_CLIENT | executable |  |  |
| `produce.repeated-leader-flips` | NATIVE_CLIENT | executable |  |  |
| `produce.replica-shortfall-before-apply` | EXACT_WIRE, NATIVE_CLIENT | refused | [client limit] native requires a minimum metadata refresh age; the Java producer has no setting that states a minimum interval between refreshes (metadata.max.age.ms is a maximum; retry.backoff.ms paces refreshes only after a failure), so the declared refresh behaviour is not reproduced faithfully | #372 |
| `produce.sequence-error-route-stability` | NATIVE_CLIENT | refused | [consumer binding] external interventions and barriers need explicit consumer control: the plan names checkpoints at which the consumer acts on the system under test and signals, which a generic executor cannot do | #361 |
| `produce.spurious-unknown-topic` | NATIVE_CLIENT | executable |  |  |
| `produce.stale-leader-answer` | NATIVE_CLIENT | executable |  |  |
| `produce.topic-authorization-isolation` | NATIVE_CLIENT | executable |  |  |
| `produce.two-topic-leader-move` | NATIVE_CLIENT | executable |  |  |
| `produce.unknown-producer-recovery` | NATIVE_CLIENT | executable |  |  |
| `protocol.unknown-tag-equivalence` | EXACT_WIRE | executable |  |  |
| `transaction.abortable-end-recovery` | NATIVE_CLIENT | refused | [consumer binding] external interventions and barriers need explicit consumer control: the plan names checkpoints at which the consumer acts on the system under test and signals, which a generic executor cannot do; [client limit] transaction version 2 implicit enrolment (KIP-890) needs a Java client newer than the pinned 3.9.0, which enrols with legacy AddPartitionsToTxn; independent protocol evidence rejected it on kfake | #361, #362 |
| `transaction.abortable-produce-recovery` | NATIVE_CLIENT | refused | [consumer binding] external interventions and barriers need explicit consumer control: the plan names checkpoints at which the consumer acts on the system under test and signals, which a generic executor cannot do; [client limit] transaction version 2 implicit enrolment (KIP-890) needs a Java client newer than the pinned 3.9.0, which enrols with legacy AddPartitionsToTxn; independent protocol evidence rejected it on kfake | #361, #362 |
| `transaction.acknowledged-abort-finality` | NATIVE_CLIENT | executable |  |  |
| `transaction.broker-timeout-recovery` | NATIVE_CLIENT | executable |  |  |
| `transaction.classic-coordinator-move` | NATIVE_CLIENT | executable |  |  |
| `transaction.classic-offset-atomicity` | NATIVE_CLIENT | executable |  |  |
| `transaction.classic-protocol-order` | NATIVE_CLIENT | executable |  |  |
| `transaction.competing-producer-fencing` | NATIVE_CLIENT | executable |  |  |
| `transaction.concurrent-transactions-retry` | NATIVE_CLIENT | executable |  |  |
| `transaction.coordinator-discovery` | EXACT_WIRE, NATIVE_CLIENT | executable |  |  |
| `transaction.coordinator-restart-abort` | NATIVE_CLIENT | executable |  |  |
| `transaction.coordinator-restart-atomicity` | NATIVE_CLIENT | executable |  |  |
| `transaction.end-abort-response-loss` | NATIVE_CLIENT | executable |  |  |
| `transaction.end-commit-response-loss` | NATIVE_CLIENT | executable |  |  |
| `transaction.enrol-response-loss` | NATIVE_CLIENT | executable |  |  |
| `transaction.group-coordinator-move-atomicity` | NATIVE_CLIENT | executable |  |  |
| `transaction.implicit-offset-atomicity` | NATIVE_CLIENT | refused | [client limit] transaction version 2 implicit enrolment (KIP-890) needs a Java client newer than the pinned 3.9.0, which enrols with legacy AddPartitionsToTxn; independent protocol evidence rejected it on kfake | #362 |
| `transaction.implicit-protocol-order` | NATIVE_CLIENT | refused | [client limit] transaction version 2 implicit enrolment (KIP-890) needs a Java client newer than the pinned 3.9.0, which enrols with legacy AddPartitionsToTxn; independent protocol evidence rejected it on kfake | #362 |
| `transaction.init-response-loss` | NATIVE_CLIENT | executable |  |  |
| `transaction.invalid-epoch-end` | NATIVE_CLIENT | executable |  |  |
| `transaction.invalid-epoch-enrol` | NATIVE_CLIENT | executable |  |  |
| `transaction.invalid-state-end` | NATIVE_CLIENT | executable |  |  |
| `transaction.invalid-state-enrol` | NATIVE_CLIENT | executable |  |  |
| `transaction.leader-crash-atomicity` | NATIVE_CLIENT | executable |  |  |
| `transaction.multi-partition-leader-move` | NATIVE_CLIENT | executable |  |  |
| `transaction.native-produce-identity` | NATIVE_CLIENT | executable |  |  |
| `transaction.overlapping-init-fencing` | EXACT_WIRE | executable |  |  |
| `transaction.producer-fenced-end` | NATIVE_CLIENT | executable |  |  |
| `transaction.producer-fenced-enrol` | NATIVE_CLIENT | executable |  |  |
| `transaction.rejected-end-reuse` | NATIVE_CLIENT | executable |  |  |
| `transaction.unknown-producer-recovery` | NATIVE_CLIENT | executable |  |  |
| `transaction.wire-commit-abort-continuity` | EXACT_WIRE | executable |  |  |
| `transaction.wire-competing-sockets` | EXACT_WIRE | executable |  |  |
| `transaction.wire-fenced-end-relay` | EXACT_WIRE | executable |  |  |
| `transaction.wire-repeated-abort` | EXACT_WIRE | executable |  |  |
| `transaction.wire-unknown-producer-reinit` | EXACT_WIRE | executable |  |  |
| `transaction.wire-wrong-epoch-recovery` | EXACT_WIRE | executable |  |  |

### Refusal breakdown

Plans carrying each kind (a plan can carry several, so these overlap):

| Kind | Plans |
|---|---|
| client limit | 38 |
| consumer binding | 14 |
| kfake qualification | 24 |
| not implemented | 22 |

Exact combinations of kinds (no double counting, total 60):

| Kinds | Plans |
|---|---|
| client limit | 14 |
| kfake qualification | 9 |
| client limit + kfake qualification | 8 |
| client limit + not implemented | 7 |
| client limit + kfake qualification + not implemented | 5 |
| consumer binding | 5 |
| consumer binding + not implemented | 5 |
| client limit + consumer binding | 2 |
| client limit + consumer binding + not implemented | 2 |
| kfake qualification + not implemented | 2 |
| not implemented | 1 |

<!-- END GENERATED COVERAGE -->
