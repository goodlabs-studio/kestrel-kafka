# ADR-0006: Observation contract

**Status:** Accepted

**Implementation:** Verified for the kfake backend: transaction visibility on partition offsets (S6b, #63, #65: the last stable offset reflects open transactions, capability `state.field.partition-offsets.last-stable-offset`, and read_committed and read_uncommitted readers agree with it, `transaction.visibility.isolation`, proven by `TransactionVisibilityContract` with an unmodified transactional producer and consumers; offsets and delivered-record counts only, never record contents, D5b-01 stays Unsupported); six event types and nine typed fields (#61, and connection identity on three events, #120), each advertised behind a contract that runs against the real sidecar. The typed fields and event types not yet recorded are listed under [Implementation status](#implementation-status). **Partial for the #133 amendment (B4, #62):** the state witness record, the optional frontier and the consistency guarantees are implemented and verified for committed offsets, partition offsets and the at-least-frontier guarantee (`StateWitnessContract`, against the double, the Java host and the real sidecar); the log witness is implemented for the doubles and refused by kfake; the hold events are implemented for kfake (C2, #125, #58: `RequestHoldResolved`, `ResponseWithheld`, `ResponseReleased`, each advertised with its hold cell behind `HoldContract`); mechanism and origin and the Produce `acks` field are not implemented.

> **Refined by [ADR-0015](0015-fault-model.md) (accepted, #119).** The fault model extends this ADR additively; nothing accepted here changes.

> **See the [amendment of #133](#amendment-133-accepted-g-b4-2026-11-19)** (accepted at the G-B4 review of 2026-11-19) at the end of this ADR: the state witness record, frontier and consistency guarantee are accepted as decisions (implementation: B4, #62); hold events, mechanism and origin, connection identity and the reconciliation of the evidence taxonomies are accepted as **additive design contracts only**.

## Context

Scenarios have to see what a backend did, for two reasons: assertions are evaluated over an event trace, and a step such as `WaitFor` blocks until a request occurrence has been observed. Both need an event stream that is correct, replayable and honest about what it can substantiate.

ADR-0003 fixed the identity and ordering model, and ADR-0005 fixed what a request is and how occurrences are counted. This ADR specifies the stream itself: what each event means, how it is correlated and ordered, how it is buffered and retained, how a subscriber replays it, and how it fails. It is **backend-neutral**: the same contract must hold for kfake, a Java simulator or real Kafka, and it does not mention a transport. It is the specification against which every backend's observation is tested.

Three things in the earlier model needed resolving, and this contract resolves them:

- The port said "zero replays everything still retained" and also that an aged-out position fails the stream. These conflict.
- `RequestObserved` carried one optional `matchedRule`, but ADR-0005 lets one request match several rules, and one rule match for several partitions.
- `ResponseDelivered` implied the client received the response, which a backend cannot know.

The audit of the kfake spike (#3) added two requirements: an event must mean the same thing whatever instrument produced it, and an adapter must not report an event it cannot substantiate.

## Decision

### Purpose and non-goals

The stream exists for assertions and for scenario synchronization. It is not a logging, metrics or tracing facility, and events are not persisted beyond their session.

### Events and their observation points

An event is recorded at a defined point, and **only if the backend can substantiate that point**. A backend never synthesizes an event from something weaker.

| Event | Recorded when | `causedBy` | Carries |
| --- | --- | --- | --- |
| `RuleArmed` | The backend has installed the rule and acknowledged it. | none | `ruleId` |
| `RequestObserved` | The request reached the backend's request-processing entry point and was given its identity. It says **nothing** about whether the request was processed. | none | `requestId`, API, version, receiving broker, the topic-partitions it addresses, and the `connection` it arrived on where the backend advertises it (section 6; absent, never defaulted, otherwise) |
| `RuleMatched` | A rule's count reached its Nth occurrence for a scope key (ADR-0005). The trigger fired; the action is about to execute. | the `RequestObserved` | `ruleId`, `requestId`, scope key |
| `FaultApplied` | The rule's action **actually executed** at the declared phase. A matched rule whose action could not be executed produces no `FaultApplied`. A transport adapter matching a request is not enough. | the `RuleMatched` | `ruleId`, `requestId`, phase, action kind |
| `ResponseWritten` | A **complete Kafka response frame** was successfully written to the backend's transport abstraction. A partial write, or a response that is merely queued, does not qualify. It does **not** mean the client received it. (Renames `ResponseDelivered`.) | the `RequestObserved`, or the `FaultApplied` when the fault produced the response | `requestId`; optionally error details (below) and the `connection` written to (section 6) |
| `ConnectionClosed` | A connection closed, with the reason: by a fault, by the peer, by shutdown, or because its broker was removed (`BROKER_REMOVED`, ADR-0011 "Broker lifecycle"). | the `FaultApplied` when a fault closed it | reason, `requestId` if tied to one, and the `connection` that closed (section 6) |

`RuleMatched` is new. It is how a scenario waits for "the Nth occurrence was observed" without counting again, since counting is the backend's job (ADR-0005). `RequestObserved` no longer carries a matched rule: matching is reported by `RuleMatched`, once per rule and scope key, and that can be several events for one request, each correlated to the same `RequestObserved`.

`ResponseWritten`'s error details are **optional**. A Kafka response can carry errors at several levels, including different errors for different partitions, so a single scalar code may not describe it, and not every backend can parse responses. Requiring them is not part of this contract.

**Per-request order:** `RequestObserved`, then for each rule that matches, `RuleMatched` then `FaultApplied`, then `ResponseWritten` or `ConnectionClosed`. A request held by the backend, or one that outlives its session, may have no final event; the stream does not invent one.

### Identity and order

Identity is as in ADR-0003: `eventId` (this observation), `ruleId`, `requestId` (ADR-0005: assigned in request-loop order, unique within a session) and `causedBy`.

`sequence` is assigned **by the backend, per session, at the single point where an event is recorded**. It starts at **1** (zero means "no position"), is **gap-free**, and strictly increases in the order events are delivered. It records observation order, not processing order or causality (ADR-0003). Because a cause is always recorded before its effect, a cause always has a lower sequence than its effect. Timestamps are informative and are never used for ordering.

### The recorder

Each session has a **backend-local recorder**. Every event is recorded through it, and every subscriber reads from it.

- **Recording is atomic.** Assigning a sequence and appending the event happen as one step. An event is recorded before it can be published. An implementation must never allocate a sequence number and then fail to record that event: that would leave an unexplained gap, which the contract forbids.
- **The request path does bounded work.** The event is built, including copying request metadata, **before** the recorder's lock is taken; the lock covers only sequence assignment and append. Nothing under the lock copies variable-sized data, calls a subscriber, or performs I/O. After the lock is released, recording does one constant-time, non-blocking signal, and a separate notifier wakes any waiting subscribers, so neither the lock nor the recording goroutine does work proportional to the number of subscribers. Recording never waits for a subscriber and never calls out of the process, so observation cannot stall request processing.
- **Event size is bounded, and only the optional payload is cut.** Count-bounded retention alone does not bound memory if events can be arbitrarily large, so each event has a maximum **payload** size with a documented default (4,096 bytes). The payload is the optional, diagnostic part: the list of partitions a request addressed. If it would exceed the bound, **whole trailing entries are omitted**, the number omitted is recorded, and the event is marked truncated. A value is never shortened, and an event is never dropped. The observer builds only the bounded summary (the recorder offers `Summarize` for it), so a request addressing thousands of partitions is scanned rather than copied. A consumer must treat a truncated observation as a prefix: `RequestObserved.completePartitions()` returns the list only when it is complete, so an assertion that needs full coverage (for example "the request did not touch partition 7") gets "cannot decide" from a truncated event and cannot conclude "none".
- **Structural fields are never truncated.** Identifiers and correlation fields (rule ids, request ids, scope keys, causes) and the fixed-vocabulary fields are exact: shortening one would make two rules or requests indistinguishable in the stream. They are not covered by the payload bound. Their size is bounded **where they are created**: a rule id is limited to 256 bytes and a selector topic to Kafka's 249, both refused when a rule is armed; request ids are generated; a request naming a topic longer than Kafka allows is not counted per partition. As a last guard the recorder refuses an event whose structural field exceeds 512 bytes, consuming no sequence number, and the observer treats that as a defect and fails the recorder rather than leave a silent gap.
- **Subscribers are asynchronous and bounded in number.** A subscriber reads at its own pace from its own position. A slow subscriber affects only itself. A session allows a bounded number of live subscriptions (64 by default); a subscription gives its slot back when it ends, however it ends, and closing a subscription wakes a reader blocked on it. The bound makes the worst-case cost of recording a stated number: measured with 64 active readers chasing a burst, about 3 microseconds per record (p99 about 5), against well under 100 nanoseconds with none.
- **Retention is bounded by count only.** The ring holds a fixed number of events, **16,384 per session by default, configurable**, and recording beyond capacity evicts the oldest. The default is an initial engineering choice, to be tuned from measurement. Retention is not time-based: a count bound is deterministic and simple. Eviction is normal bounded behavior, not an error by itself. It becomes a failure when a subscription still needed an evicted event, detected at read time (below).
- **Events are immutable once recorded.** A subscriber receives its own copy and cannot affect what others see (the same rule as ADR-0005's request copies).

The synchronous `Subscribe` callback in `adapter/requestmatch` is an internal hook for rule matching. It is **not** this contract and is not exposed as the observation API.

### Subscription and replay

A subscription names a start position:

| Position | Meaning |
| --- | --- |
| `from(n)` | Deliver event `n`, then `n+1`, and so on, in order. |
| start of session | `from(1)`. |
| live | The events recorded after the subscription is established. |

The live position is **established atomically relative to recording**: the backend fixes the subscription's cursor at the same instant it registers the subscription with the recorder, so no event can be recorded between reading the latest sequence and starting to deliver. Reading `latest + 1` first and subscribing afterwards would lose events.

Positions are strict. If the event at the requested position has already been evicted, the subscription **fails immediately** with `ObservationLost`. It never silently starts from the oldest retained event. This replaces the old "zero replays everything still retained".

**Delivery guarantee, per subscription:** events arrive in sequence order, each at most once, with **no gaps**, or the subscription ends with a terminal failure. A subscriber that falls so far behind that the next event it needs was evicted fails at that point with `ObservationLost`; it is never handed a later event with the missing ones skipped. A failed subscription does not resume. To recover, resubscribe from the last sequence seen plus one; if that is still retained, the consumer loses nothing, and it deduplicates by sequence.

### Arming and watching

`fault.arming` and `observation.events` are **independent** capabilities. A backend may support fault arming without implementing observation, and that stays legal.

- `arm` **always** acknowledges that the rule is installed, with or without observation.
- When replayable observation is supported **and negotiated** for the scenario, `arm` additionally returns the **sequence of the rule's `RuleArmed` event** as an atomic replay cursor. The recorder records `RuleArmed` **before** `arm` returns, and the returned cursor identifies exactly that event.

For an observation-backed scenario the cursor is mandatory. The scenario subscribes `from` it, so a rule that fires immediately cannot fire before the subscription exists, and the event is replayed rather than missed. Without it `WaitFor` would be racy.

`WaitFor` uses a **backend-side observation-only trigger**, a rule with no effect whose `RuleMatched` event is the barrier. It does not count occurrences itself.

### Failure

| Condition | Result |
| --- | --- |
| A needed event was evicted, or a requested position has aged out | The subscription fails with `ObservationLost`, naming the requested and the oldest retained sequence. |
| The session closes | Each subscription drains the events it still needs **if they are still retained**, then completes normally. If a needed event has been evicted, that subscription ends with `ObservationLost`, **not** a normal completion. Successful completion never conceals a gap. |
| Observation is not supported | `CapabilityMissing` at subscribe time. |
| The recorder cannot record (an internal fault) | The stream fails with a `TransportFailure`. |

**A loss fails the affected subscription only.** One slow observer must not poison unrelated observers, and the session does not fail merely because a subscription lost events, unless the recorder itself has become unreliable. When the failed subscription belongs to an active scenario, the scenario ends as `InfrastructureError` (ADR-0003, ADR-0004). A loss is **never** silent and **never** downgraded to `Unsupported`.

### Capabilities

`observation.events` means the session has a recorder with the replay and failure semantics above. Each event type also needs its own capability, `observation.event.<type>` in kebab case: `observation.event.rule-armed`, `observation.event.request-observed`, `observation.event.rule-matched`, `observation.event.fault-applied`, `observation.event.response-written` and `observation.event.connection-closed`. Backends differ in what they can observe: a backend with no view of the connection layer cannot honestly record `ResponseWritten` or `ConnectionClosed`.

A step or assertion requires the event types it reads, derived as in ADR-0004. A backend advertises only the types it can substantiate. A scenario that needs an unadvertised type is `Unsupported`, never run with a weaker substitute.

### Typed fields (#61)

An event can carry typed Kafka fields beyond what its type needs. They are **optional and capability-gated**, each with its own capability `observation.field.<event>.<field>` and its own contract, because backends differ in what they can read from the wire. Two rules hold for every field:

- **Read, never inferred.** A field is taken from the request as it was on the wire. A backend that cannot read it reports it absent. It never reports a default: an absent field is "not reported", which is not the value zero, the empty string or an empty list.
- **Absent and declared-as-nothing stay distinct.** A request kind that has no such field has none. A producer that is not idempotent declares no identity by sending `-1`/`-1`, and that is reported as `-1`/`-1`.

Fields exist so far for the producer identity, the fetch session, the consumer group identity, the errors of a response and the size of the frames, each described below. Every one is read from the frame for the request kind **and version** that carries it: a field a version does not have on the wire is absent, because the zero a decoder leaves in its place was never observed (the producer identity of `InitProducerId` before version 3, the top-level code of a Fetch response before version 7, the instance id of a `Heartbeat` before version 3). A value that is on the wire is reported as it is, including the ones that look like defaults: producer `-1`/`-1`, fetch session `0`/`0` and epoch `-1`, a member id of `""`, a generation of `-1`, an error code of `0`.

**`observation.field.request-observed.producer-identity`**: on `RequestObserved`, `ProducerIdentity` carries the producer id and epoch, the transactional id when the request has one, and, for a Produce, the base sequence of each record batch with its partition. This is what Kafka deduplicates on, so it is what shows that a retry after a lost acknowledgment was the same batch. A Produce carries the pair in its record batch headers. Every batch of every partition is read by its declared length, so the base sequences are per batch, in wire order, and a partition can have several; a batch whose declared length does not fit the bytes present, a message set older than v2, trailing bytes or batches from different producers have no readable identity and report none. A request that holds several transactions (`AddPartitionsToTxn` from version 4) is not one identity and reports none; `InitProducerId`, `AddPartitionsToTxn`, `AddOffsetsToTxn`, `TxnOffsetCommit` and `EndTxn` carry it as request fields. The batch list is bounded like the partition list, by its own budget, whole trailing entries omitted and counted, and `batchesTruncated` says so (`completeBatches()` is then empty). A transactional id is an identity: one beyond the structural cap fails the recorder instead of being shortened.

**`observation.field.request-observed.fetch-session`**: a Fetch from version 7 carries the KIP-227 session id and epoch and the number of partitions it forgets. The first Fetch of a consumer is `0`/`0`, a granted session keeps its id while the epoch advances by one for each incremental request, and `-1` closes the session; any other request has none.

**`observation.field.request-observed.group-member`**: `Heartbeat`, `JoinGroup`, `SyncGroup`, `OffsetCommit`, `TxnOffsetCommit` and `LeaveGroup` carry the group, member id, static instance id and generation, **each only from the version that has it** (a `JoinGroup` has no generation; the instance id arrives at version 3, 5 or 7 depending on the request; `OffsetCommit` has neither member nor generation before version 1). `LeaveGroup` from version 3 names a list of members and reports none. A static member is given its id in the response to its first `JoinGroup`, so that join carries `""`. A member of the KIP-848 consumer protocol (`ConsumerGroupHeartbeat`) carries a **member epoch**, independent of the classic generation and never interchangeable with it: such a request reports an epoch and no generation, `0` in the heartbeat that joins, positive once assigned, `-1` (or `-2` for a static member) in the one that leaves, and the joining heartbeat may carry no member id yet. The field of `OffsetCommit` and `TxnOffsetCommit` is a classic generation under the classic protocol and a member epoch under the consumer protocol, and the request does not say which protocol its group uses, so it is carried as `generationOrMemberEpoch`, the wire value, and for such a request `generation` and `memberEpoch` are both absent: an observation never classifies what the wire leaves open.

**`observation.field.response-written.errors`**: the response frame is decoded, version-aware, and `ResponseWritten` carries the top-level error code where the API and version have one and a code for every entity of a batched response (partition, topic, group, coordinator key). A Fetch whose top-level code is `NONE` can still report `OFFSET_OUT_OF_RANGE` for a partition, which a top-level-only trace would call clean. An `OffsetFetch` response from version 8 is a list of groups each with its own topics and partitions (topic ids from version 10): every group's code and every partition code under it is reported, each partition tagged with its group, so the same partition for two groups stays two entries and one group's code is never taken for another's (`errorFor(group, partition)`; the unscoped `errorFor(partition)` answers only for entities outside any group, and a filter that does not name the group is undecidable on a group-scoped partition). A response of an API without an extractor reports nothing; a known API whose body does not decode fails the recorder rather than being recorded as clean. Topic ids in a response are named from the names the request loop learned, never by calling the cluster from the write path, and an id that cannot be named stays unresolved. `ApiVersions` answers an unsupported version in version 0 and is read that way. The entity list is bounded and marked like the others.

**`observation.field.request-observed.bytes`** and **`observation.field.response-written.bytes`**: the size of the request frame, and of the response frame handed to the transport, each **without its 4-byte length prefix** (the value of the frame's own size field), read from the frame and never computed. The response size says what was written, not that the client received it: delivery is what `ResponseWritten` and `ConnectionClosed` already say, and the transport effects of a fault are the `FaultApplied` and close events; no new transport action is introduced here (those are #45 and #60). A request the transport could not attribute a frame to reports no size.

**Retention is bounded where it is built.** A Produce can carry thousands of batches and a response thousands of entities. The backend still scans the whole request, because the producer id and epoch must agree across every batch, but retains at most 1024 entries and counts the rest (`batchesTruncated`, `entitiesTruncated` follow from the count). The recorder then applies the byte bound as before. A response is decoded whole, since kmsg has no partial decode; only the retained copy is bounded.

### Reading a trace

`EventTrace` (domain) answers questions about a trace that is **intact**: it is built only from sequences that run from 1 without a gap or repeat, whose causes are earlier events *and the right ones* (a match is caused by the observation of its own request, a fault by the match of its own rule on its own request, a response by its own request or fault, a close tied to a request by that request's fault) and whose request-level events name an observed request, and refuses anything else, so a lost, gapped or inconsistent trace is an error and never an empty answer.

A request can be marked **`responseAttributionUnknown`**: the backend could not tie any response or close on the wire to it (the kfake transport tolerates two identical `ApiVersions` held by two connections at once, ADR-0013). Its response is then neither recorded nor known to be missing, so `RequestView.neverAnswered()` is undecided for it even on a completed trace, and no `ResponseWritten` is attributed to it. The marker is false for every attributed request, and a backend that never tolerates ambiguity never sets it. A trace that attributes a `ResponseWritten`, a `FaultApplied` or a request-tied `ConnectionClosed` to a request carrying the marker contradicts itself and is refused.

A `ConnectionClosed` that names a request must name the `FaultApplied` that caused it; without that the trace cannot tell that request's fault from any other reason a connection closed, so such a trace is refused. A topic id is learned from a request only when the request carried a nonzero one: a request version that names topics by name decodes an id of zeros it never declared.

**Intact is not finished.** A gap-free prefix says nothing about what follows. `EventTrace.snapshot` is a prefix of a stream that may still grow; `EventTrace.completed` is built by a caller that established the backend ended the stream (the runner closes the session and waits for the subscription to complete). `RequestView.neverAnswered()` is decided only for a completed trace or for a request whose connection a fault closed, and is empty for a request that is merely unanswered in a live prefix, so a negative assertion cannot pass on a response that is still in flight. It relates events by `requestId` and `causedBy` only (`RequestView`: the request with its matches, faults, response and the closes its fault caused) and offers no ordering question across requests, since `sequence` is observation order. `RequestFilter` and `ResponseFilter` select by what was carried (API, partition, producer id, group, member, instance, fetch session; the top-level code, the code of a partition) and answer three-valued (`Decision`): a request that does not report the field, or whose list was cut before the entity asked about, is `NOT_REPORTED` and is listed by `undecidable`, so "no request matched" is only concluded when nothing was undecidable.

**What stays out of #61.** Partition scopes for APIs beyond Produce and Fetch are shared with rule matching, so they follow the request-matching generalization (#56); response mutation (#59), holds (#58) and state inspection (#62) are theirs.

The control protocol stays at version 1: the field is an additive `optional` message, a backend that does not advertise the capability never sets it, and a client that does not know it ignores it. The adapter maps it both ways, rejects an out-of-range epoch or a batch with no partition as a protocol violation, and never turns an unset field into a zero identity.

### Unresolved topics

A request may address a topic ID the backend cannot resolve to a name. The event carries an explicit reference that is either a **resolved name** or an **unresolved ID**, never an ID formatted as if it were a name. Consumers can then distinguish "the topic called `orders`" from "a topic whose ID is unknown".

### Deferred

State-transition events (a leader moved, for example) are deferred. A standalone mutation is acknowledged by its port call, and a rule-triggered one is reported by `FaultApplied`.

## Acceptance tests

Every backend that advertises observation must pass tests proving each row. The contract suite and the first backend's own tests carry them; the Go recorder's tests also run under the race detector.

| Scenario | Expected result |
| --- | --- |
| A subscriber attaches after a rule has fired | Replays `RuleArmed` and `RuleMatched` |
| Two subscribers at different positions | Independent, correctly ordered streams |
| A slow subscriber loses retained events | Only that subscription fails |
| The session closes with the complete history retained | The stream drains and completes |
| The session closes after required events were evicted | `ObservationLost`, not normal completion |
| Events are recorded concurrently | Unique, gap-free sequence numbers |
| A subscriber mutates a received event | Other subscribers are unaffected |
| A subscriber requests an evicted position | Immediate, explicit failure |
| A live subscription starts while events are being recorded | No event is lost or duplicated at the boundary |
| `arm` with observation negotiated | Returns the cursor of the exact `RuleArmed` event |
| A backend lacks response instrumentation | Does not advertise `observation.event.response-written` |
| A request matches two independent rules | Two `RuleMatched` events, each correlated to the same `RequestObserved` |
| An event's payload exceeds the bound | The payload is cut by omitting whole trailing entries, the omission is counted and the event marked truncated; the event is not dropped and no value is shortened |
| Two rule ids share a long common prefix, or an identifier is longer than the configured size bound | Recorded exactly; identifiers are never truncated |
| A subscription is closed while a reader is blocked on it | The reader wakes and sees the end of the subscription |
| More subscriptions than the bound are requested | Refused; a slot returns when a subscription ends |

## Consequences

- Assertion and synchronization semantics no longer depend on how a backend instruments events. Two backends must record the same events at the same points, or advertise that they do not.
- Observation cannot slow the request path, and a slow consumer cannot cause unbounded memory: the cost of falling behind is an explicit, local failure.
- Retention is by count, so a long scenario on a busy cluster can outrun a slow subscriber. The failure is explicit, but the default capacity matters and needs measuring.
- The domain and ports changed with the implementation: `RuleMatched` was added, `ResponseDelivered` became `ResponseWritten`, `RequestObserved` lost `matchedRule`, events carry an explicit topic reference, `BackendError.ObservationLost` exists, `ArmedRule` carries an optional replay cursor, and `ClusterObservationPort` takes a strict `ReplayPosition` instead of "zero replays everything". `WaitFor` is realized by a rule action that observes without effect (`RuleAction.Observe`).
- Events that need a view of responses and connections depend on a transport-level layer in the kfake backend. That layer is experimental (#7), so those event types will not be advertised until it has contract tests.
- A transport maps replay positions onto its own stream resume (for example a gRPC stream resumed from a sequence). The positions and failures here are the contract; the transport is not specified.

## Implementation status

What exists:

- **Causes in the types:** `RuleMatched`, `FaultApplied` and `ResponseWritten` must name their cause, and `RuleArmed` and `RequestObserved` must not have one, so a backend cannot record a `RuleMatched` without its `RequestObserved`. `WaitFor` therefore requires `observation.event.request-observed` as well. (A constructor checks that a cause is named, not its type.)
- **Domain:** the event vocabulary above (`RuleArmed`, `RequestObserved`, `RuleMatched`, `FaultApplied`, `ResponseWritten`, `ConnectionClosed`), `TopicReference` (resolved name or unresolved ID), the per-type capabilities in `ObservationCapabilities`, and `RuleAction.Observe` with the capability `fault.observe.api-N` (an observation-only rule needs no phase, because the match is recorded as the request arrives). `WaitFor` derives `fault.arming`, `fault.observe.api-N`, `observation.events`, `observation.event.rule-armed`, `observation.event.request-observed` and `observation.event.rule-matched`. Sequences start at 1 and the event constructors reject 0.
- **Ports:** `ReplayPosition` (`from(n)`, start of session, live), `BackendError.ObservationLost` (an infrastructure error when it ends a scenario, never `Unsupported`), and `ArmedRule.replayCursor()`.
- **kfake adapter (Go):** `adapter/recorder` is the recorder (atomic sequence assignment and append, a count-bounded ring of 16,384 events by default, payload bound with an explicit truncation marker, strict replay, a loss that fails only the affected subscription, drain-or-`ObservationLost` on close, and an atomic live position). `adapter/observe` records the request engine's activity through it: `RequestObserved`, `RuleArmed` (recorded under the engine's lock, so a rule's events never precede its `RuleArmed`) and `RuleMatched`, each caused by the right `RequestObserved`. Each row of the acceptance table has a test, run under the race detector.

What is deliberately not done, and so not advertised:

- **`FaultApplied`, `ResponseWritten`, `ConnectionClosed`.** They needed fault execution and a transport-level view. The kfake backend records `FaultApplied` from its fault layer (#36) and, since #45, the other two from a wrapper over the kfake listener ([ADR-0013](0013-kfake-transport-view.md)): `ResponseWritten` after a complete frame was written (it can trail the receipt by the client, so a consumer waits for it and never infers its absence), and `ConnectionClosed` with the reason (fault, shutdown, peer). An after-apply acknowledgment loss is `RequestObserved`, `RuleMatched`, `FaultApplied`, `ConnectionClosed` and no `ResponseWritten`.
- **Typed fields not listed above (#61).** Client identity (the Kafka `client.id` and the client software name and version: not exposed, see section 6), member errors of `LeaveGroup` v3+, the member epoch of other KIP-848 requests than `ConsumerGroupHeartbeat` and the partition scopes of APIs beyond Produce and Fetch are not recorded and not advertised. Each needs its own field capability, contract and flawed-double case.
- **A second backend passing the observation contract.** The contract is written (below), the gRPC adapter passes it against a Java host of the control protocol (#35, [ADR-0010](0010-control-protocol.md)), and the kfake sidecar advertises `observation.events` and passes it end to end (#36, `KfakeBackendContractTest`). No other production backend exists, so nothing yet shows the contract is satisfiable by a backend with a different request pipeline.
- **Transport.** Decided in ADR-0010: a replay position and a loss cross the control protocol as one server stream per subscription, with an explicit `Subscribed` message, a typed terminal error carrying both sequences, and gap detection by the client. In-process, a failure at subscribe time (an evicted start) is a returned error; over a stream it is a terminal error on that stream, delivered after the subscription.

### The Java observation capability contract (#21)

`kestrel-tests/backend-contract` now carries the contract, registered in `ContractRegistry` so that the honesty check refuses a backend that advertises observation without running it.

**Observation is independent of fault injection**, as above, so the general contract does not require arming. A backend's test class supplies an `ObservationTraffic` (ordinary requests, and closing a client connection); when it supplies none the contract falls back to arming rules as the stimulus, and fails if the backend can do neither, because then nothing can show it records. Only the event types that are *about rules* (`RuleArmed`, `RuleMatched`, `FaultApplied`) require arming, and the rule used is a fixture setting (`observationFaultRule`, `observationDisconnectRule`) that a backend overrides if its supported action differs.

- **`ObservationContract`** (`observation.events`): sequences start at 1, are gap-free and strictly increasing; a late subscriber replays exactly what was recorded; a live subscription sees only later events; an evicted position fails at once with `ObservationLost` and never starts from the oldest retained event; a subscriber that falls behind fails at the evicted event and is never handed a later one; a loss fails only the affected subscription and not one that kept up; closing drains what is still retained then completes; a normal completion never conceals a gap; subscribing while events are recorded concurrently never shows a gap or a duplicate, and a live subscription misses nothing after its first event. The concurrent test opens a small fixed number of subscriptions (four), well under the session limit on subscriptions, and runs a two-way handshake per subscription (the producer records and reaches a gate, the test establishes the subscription and waits until the backend reports it established, then the producer resumes), so each subscription is established after some recording and before more however the threads are scheduled. One subscriber is kept current throughout, so continuity is really exercised, while the others may legitimately lose events. Every gate is released and the producer joined with a deadline whatever happens, so a faulty backend fails the test and never hangs it. Where arming is advertised, `arm` returns the cursor of exactly its `RuleArmed` event.
- **No assumption about delivery timing.** The tests keep a *witness* subscriber current, so an asynchronous backend is never asked to deliver faster than it can; only a subscriber a test deliberately holds back is expected to lose events. What the witness received is the reference the other subscribers are compared with. "Current" is established by a completion boundary, never by silence: every stimulus ends at the sequence of the last event it recorded (arming returns it as the cursor; for traffic the backend's test class reports it, `ObservationTraffic.lastRecordedSequence`), and the witness is waited for up to that sequence before the next stimulus. A one-event wait or a quiet interval would let a legitimate asynchronous backend lose events to a slow witness, so the contracts are also run against a double that delivers from another thread after a delay.
- **One contract per event type**, registered against `observation.event.<type>`. Request events use ordinary traffic and need no rule: `RequestObserved` has no cause; `ResponseWritten` is for its request and caused by that request or by the fault that produced it (the error it carries is optional, and one that is reported must be right); `ConnectionClosed` is proven for a client close without a fault, and for a fault, where it must name the `FaultApplied` that closed it. `RuleMatched` is caused by the `RequestObserved` of its request, and when several rules match one request each records its own match. A backend that advertises a type it cannot show fails, so one without response or connection instrumentation cannot advertise those types.
- **Ordering is per request and per rule**, not one rank over everything a request caused: a second rule's match may follow the first rule's fault. Each event must follow its own cause and have the type of cause ADR-0006 gives it (a fault is caused by the match of *its own rule* on *its own request*, a response by its request or fault, a fault-induced close by its fault); a request's observation comes first; nothing of a request follows its response or close.
- **Honesty and core rules:** an event type advertised without `observation.events` is a violation; the core contract rejects subscribing when observation is not advertised; the arming contract requires the cursor exactly when the **session** supports observation, which is what was negotiated, not what the backend advertises in general.

**The contract is itself tested.** A flawless in-memory double, run both synchronously and delivering asynchronously, passes everything; a backend with only part of observation, one with arming but no observation, and one with observation but no arming pass the contracts that apply to them; the ordering and causality checks have their own tests (including the interleaved multi-rule trace they must accept); and fourteen deliberate flaws (a missing or wrong cursor, a gap, a silent restart from the oldest event, skipping an evicted event, one loss failing every subscription, a live subscription that replays, closing that drops or conceals events, an advertised but unrecorded response, a cause out of order, a close before its request, a fault close that names no fault, a subscription refused under load) must each fail a contract test.

**What the contract cannot show.** The atomic live boundary (reading the latest sequence and registering the subscriber at one instant) cannot be observed from outside: the concurrent test establishes that a subscriber never sees a gap or duplicate and misses nothing after its first event, which a racy implementation can still pass. Subscription-limit enforcement and immutable delivery are not covered by the Java contract and are carried by the Go recorder tests until the Java side needs them.

**A live subscription is established when `onSubscribe` is called.** Nothing recorded before is promised and nothing after is missed. A backend behind a control protocol establishes it asynchronously, so a test that stimulates right after subscribing live must wait for that point: `ObservationProbe.subscribe` for a live position now waits for it. This was found by running the contract against the gRPC adapter (#35), where the round trip made the assumption visible. The same run found a reentrancy defect in the test double (a subscriber may request more from inside `onNext`, as the reactive-streams rules allow; the double updated its position after delivering and re-delivered an event), now fixed.

How a position and a loss cross the control protocol is [ADR-0010](0010-control-protocol.md) (#35).

**Consumers of a complete trace (#34).** Whoever reads a trace for a verdict, an assertion or a runtime premise (ADR-0007), must hold the run's own subscription from sequence 1 and know the backend completed it; a loss, a gap or a missing completion is an infrastructure failure, never an absent event. Events carry no client or connection identity, so what a trace says is about the session, not about one client of it; adding that identity to `RequestObserved` is an open follow-up. ADR-0012 applies this in the runner.

## Amendment (#133, accepted, G-B4 2026-11-19)

> **Accepted at the G-B4 review of 2026-11-19.** Two parts have different force.
>
> - **Decisions (implemented by B4, #62):** a state witness is a **distinct typed evidence record, not an observation event** (section 3); a frontier is **backend-supplied and optional**, and an absent frontier cannot establish an ordering between a witness and the events (section 4); consistency and ordering guarantees are **explicit, named, capability-qualified and verifiable**, and a backend **refuses** a guarantee it cannot substantiate (section 4); unsupported, unavailable or absent evidence never becomes a pass. The runner side is the amendment of [ADR-0012](0012-scenario-runner.md#amendment-133-accepted-g-b4-2026-11-19).
> - **Additive design contracts only (nothing implemented, nothing advertised):** the hold events (section 2), mechanism and origin (section 5), the reconciliation of the evidence taxonomies (section 1) and the provenance rules. Connection identity (section 6) was already implemented by #120. Each hold or field is advertised only behind its own capability and contract (ADR-0004), so nothing can be advertised before its contract exists; event names and capability ids marked illustrative or provisional stay so until their owning slice (#58, #125, #56, #63) lands.
>
> It builds on [ADR-0015](0015-fault-model.md) (Accepted, #119) and [ADR-0016](0016-resource-model.md) (Accepted as the foundation, G2 review of 2026-11-19; faults, holds, witnesses, topology and remote execution on the remote side are decided by their own reviews). The exact state query vocabulary and the named consistency guarantees are owned by #62 and are recorded in section 7 below as implemented by B4; they are to be reviewed.

### 1. Reconciling the evidence taxonomies

Two three-part lists exist and they are **not the same cut**. ADR-0016 section 7 classifies by *what kind of record supports a claim*: an acknowledged command, an observed effect, a state witness. The status refresh of #133 and workflow W20 (`docs/design/api-workflows.md`) classify by *who the evidence is about and who owns the claim*: fault evidence (events), broker-state evidence (witnesses), application evidence (reported by the customer). They overlap on two kinds and each has one the other lacks, so conflating them would let one kind be substituted for another.

| ADR-0016 section 7 kind | #133 / W20 label | Produced by | Example in W20 | Notes |
|---|---|---|---|---|
| **Observed effect** (an event in the trace) | **Fault evidence** (events) | KESTREL backend | the matched `OffsetCommit` was held and discarded (`RequestHoldResolved`) | Also covers a typed observed field, such as an `OffsetFetch` response field in the pattern of #61. Weaker than a witness and never substituted for one. |
| **State witness** (an authoritative read of broker state) | **Broker-state evidence** (witnesses) | KESTREL backend, through the state port (#62) | the group's committed offset did not advance | Carries provenance, an event frontier and a consistency guarantee. A Kafka `OffsetFetch` or `ListOffsets` response is an observed effect, **not** this. |
| **Acknowledged command** | *(no counterpart)* | KESTREL host | arming returned; a release was acknowledged | Proves a command was admitted and what result was established, not that a request occurred or that state changed. |
| *(no counterpart)* | **Application evidence** | The customer's harness or workload | the restarted service received the payment again; the provider shows one charge | Outside KESTREL's authority. Keeps the provenance `client-reported`. It is never a witness or an event, and KESTREL asserts only what it can substantiate. |

**Normative here: ADR-0016 section 7.** It defines the three kinds *KESTREL itself produces*, which stay never substituted for each other. Application evidence is added as a **provenance label on evidence the customer supplies** (the `client-reported` source), not as a fourth kind of KESTREL evidence and not as a replacement for section 7. The #133 / W20 wording ("fault", "broker-state", "application") is kept as the **claim-ownership vocabulary** for writing a claim (whose assertion it is) and maps onto section 7 through the table above. A claim names both: the kind that supports it, and its source. Where the two vocabularies disagree, section 7 decides. If ADR-0016 is revised, this table is revised with it.

### 2. Hold events

ADR-0015 proposes `ResponseWithheld` and `ResponseReleased` (a withheld response and, for hold or delay, its release; positive evidence of suppression) for the response phase (#58), and a separate record for a request held at `BEFORE_APPLY`. Accepted here as an additive design contract (ADR-0015 is Accepted; nothing is implemented):

| Event | Recorded when | `causedBy` (design) | Carries | Owner |
|---|---|---|---|---|
| `ResponseWithheld` | The backend has the genuine response and will not write it yet (hold, delay or drop). The content is fixed already; the state effect has happened. | the `FaultApplied` | hold id, `requestId`, release kind, whether the connection is to close | #58 (handle: #68) |
| `ResponseReleased` | A held or delayed response was released and is about to be written (or, for a closed connection, dropped). A `ResponseWritten` follows only if a frame was written. | the `ResponseWithheld` | hold id, `requestId`, cause (signal, bound, cleanup, connection lost) | #58 |
| `RequestHoldResolved` (name provisional, per [ADR-0015 section 3a](0015-fault-model.md)) | A request held at `BEFORE_APPLY` reached its **single terminal resolution**: *discarded* (never processed) or *released for processing*. | the `FaultApplied` | hold id, `requestId`, **connection identity**, resolution, cause (explicit release, connection lost, session close) | #125 (depends on #68, #120) |

- **Resolution of a hold whose connection was lost** (restated from [ADR-0015 section 3a](0015-fault-model.md) (formerly its open question 8), which ADR-0015 accepted, #119). First contract (ADR-0015 section 3a): **discard**. If the SUT's Kafka data-plane connection that carried a `BEFORE_APPLY` held request is definitively lost, the request is discarded without being processed and can never be released afterwards. A harness's control connection is never such a connection. Explicit release, connection loss and session-close cleanup race atomically; exactly one terminal resolution is recorded, and a later release returns the established one. *Released for processing* is not *applied*. The guarantee begins at the recorded resolution, so a scenario that relies on non-application waits for the `RequestHoldResolved` first. *Complete* (continue processing after disconnect) is **not** proposed here; it would be a separately advertised capability. A backend that cannot detect loss reliably or guarantee non-processing does not advertise the capability.
- **A response hold whose connection is lost is different** (#58): the effect on state has already happened, so connection loss resolves the *response* (dropped or released to a closed connection, recorded as `ResponseReleased` with cause "connection lost") and **never undoes the effect**.
- **Ordering and causality.** The existing rule stands: ordering is per request and per rule, not a total order. Additions: a hold's resolution follows its own `FaultApplied` (same request, same rule); `ResponseReleased` follows its `ResponseWithheld`; nothing a request caused follows a `RequestHoldResolved(discarded)` except `ConnectionClosed`; there is exactly one resolution per hold. No order across independent requests is promised, and the contracts assert none.
- **Positive evidence, not inference.** A suppressed response is shown by `ResponseWithheld`, never by an absent `ResponseWritten` alone; a discarded request is shown by `RequestHoldResolved`, never by silence.

### 3. Witness record, with provenance

A **witness record** is a new kind of record, not an event type of a request. It is evidence of the kind "state witness" (table above), produced by the session's state port (#62) and recorded by whoever asked (the scenario runner, see the amendment of [ADR-0012](0012-scenario-runner.md#amendment-133-accepted-g-b4-2026-11-19), or a handle caller). It carries:

- **what was asked**: the typed query (the vocabulary is #62's);
- **the answer**, with `present`, `unsupported` and `unavailable` distinguished, and absent stays absent;
- **provenance**: the backend and the mechanism that read the state (for example a simulator's own internal state, which is a *simulator-truth* witness and not automatically what a real broker's administrative API would answer, a difference to carry into conformance, #26);
- **an event frontier** and **a consistency and ordering guarantee** (section 4).

Distinct witness kinds stay distinct (a log-end-offset witness, a physical-log inspection, a Kafka `ListOffsets` observation); an unsupported one fails closed with `CapabilityMissing` and is never inferred from weaker observations. A witness is not an event: it has no `sequence` in the backend's trace and no `causedBy`, and is placed against events by its frontier alone. An `OperationApplied` event (ADR-0015, representation decided in #62) is likewise distinct from a witness: it is not by itself proof of a particular physical-log result, and reading state afterwards cannot always establish the causal history.

### 4. Event frontier and the consistency and ordering guarantee

- **Frontier.** The sequence number `N` in the backend's own sequence space such that the witness reflects every event the backend had recorded up to and including `N`. It is supplied by the backend, never derived by a client. A backend may be unable to supply one, so the frontier **may be absent**, and absent means *not stated*, never defaulted: **a witness without a frontier offers no ordering guarantee**, and a consumer that asked for one is refused. A witness may still be returned without a frontier when the consumer asked for no ordering guarantee.
- **Consistency and ordering guarantee**: one of a small stated set that a backend states per witness and a consumer may require, for example *atomic at frontier N* (the state read is exactly the state after event N), *taken after N, concurrent with later events* (it reflects at least N and possibly some later events), *unordered with respect to events*. A frontier alone does not prove atomic ordering between a snapshot and concurrent events, which is why the guarantee is stated separately. The exact set is #62's to settle; this amendment fixes only that it is **small, named, closed and refusable**; section 7 records the set B4 implements. A backend that cannot substantiate what was requested **refuses that witness** and does not return a weaker one.
- A witness taken during a hold is meaningful only with a stated guarantee relative to the hold events (W2, W3).
- Frontiers and witnesses do not affect trace completeness: a completed trace still supports a negative claim only within its declared observation scope.

### 5. Mechanism and origin

Per ADR-0015 section 5, `FaultApplied` additionally records the fault's **mechanism** (response injection, transport interference, request scheduling, broker-state mutation) always, and the **error origin** (synthetic or broker) only for response injection, where the backend knows it when the rule executes. For a mutation, the broker's origin is shown by the absence of a fabricating `FaultApplied` and by the `ResponseWritten` the request causes. Both are optional typed fields in the pattern of #61: read from what the backend knows, never defaulted, **absent means not reported**, each behind its own field capability (`observation.field.fault-applied.<field>`, illustrative) and contract. Owners: #56 (response injection and its synthetic origin) and #63 (genuine broker-induced errors); the field lands with the first slice that needs it.

### 6. Connection identity

**Implemented (#120), as decided here.** A session-scoped, **opaque connection identity** (`ConnectionId`), stable for the life of a connection and never reused within a session, is carried on `RequestObserved`, `ResponseWritten` and `ConnectionClosed`, each behind its own field capability (`observation.field.request-observed.connection`, `observation.field.response-written.connection`, `observation.field.connection-closed.connection`) and one contract (`ConnectionIdentityContract`, with flawed-double cases and an absence test for a backend that does not advertise). `RequestHoldResolved` and other rule events carry it when #125 and the fault-model slices need it. **Absent stays absent**: an event that cannot name its connection says so, never a default.

The guarantees. The id is minted by the backend when the connection is accepted, before any frame is read. A request has a connection **binding** if and only if exactly one candidate held its byte-identical oldest frame; the binding is immutable, and a request marked `responseAttributionUnknown` has none (the model refuses a request that is both). A response and a fault close are on the connection of their request (`EventTrace` refuses a trace that says otherwise). A backend that names connections reports exactly one `ConnectionClosed` per connection, whatever the cause, with its reason (`EventTrace` refuses a second).

**Connection identity is not client identity.** The Kafka `client.id` and the client software name and version are **not** exposed by this change; if a scenario needs them they are separate optional typed fields with their own capabilities, in the pattern of #61. **Fingerprint attribution (ADR-0013) is not replaced**: the tolerated ambiguous `ApiVersions` and `Metadata` cases remain, because telling byte-identical requests on several connections apart needs a request-lifecycle id from kfake (#121, #7), which the transport wrapper cannot supply. `RequestFilter.connection` and `ResponseFilter.connection` are three-valued (an absent connection is not reported, never a mismatch) and `EventTrace.closesOf` answers the close of a connection. The control protocol carries it as an optional `connection_id` (additive to version 1). Hold resolution and frame retirement (ADR-0015 section 3a) are not part of it; they belong to #125.

### 7. The vocabulary B4 implements (#62, for review)

The owner decisions the amendment left to #62, designed conservatively. They are the first slice, not the whole state model: every kind below is one witness kind behind its own capability and contract, and the vocabulary grows one kind at a time.

- **Witness kinds** (`StateQuery`, capability `state.read.<kind>`): `committed-offsets` (the offsets a group committed, for named partitions or every one it has), `partition-offsets` (log start, high watermark and last stable offset per partition) and `log` (the records of one partition from its log start, bounded, with an isolation; the answer says whether the read reached the end). `group-state` (Milestone D, S3, D4-02 and D4-16: the state of one consumer group, its state, its generation or epoch, its members with their static instance ids and assignments; a group the backend never heard of is a different answer from a group with no members; additive in protocol version 2, advertised by kfake as `state.read.group-state` and proven by `GroupStateContract` with unmodified Java consumers; the remote projection of it is not built). `topology` (D1-11, D5b-12: the brokers, the named topics with their identity and partition leaders and the named group coordinators, with an optional leader epoch; a topic the backend does not have is not a topic with no partitions; additive in protocol version 2, advertised by kfake as `state.read.topology` and `state.field.topology.leader-epoch` and proven by `TopologyContract`; the remote projection of it is not built). Transaction state is not in the vocabulary yet.
- **Answers** (`StateAnswer`): `present`, `unsupported` (the kind is advertised but this input cannot be answered, for example a group type that is not modelled) and `unavailable` (it could be answered but cannot be now). Absent stays absent inside a present value: a group that never committed has **no** committed offset (never 0), a record without a key has a null key (never empty bytes), a frontier that was not stated is absent (never 0). A partition that does not exist is a typed `NotFound` refusal, never zero offsets.
- **Consistency guarantees** (`ConsistencyGuarantee`, a closed, ordered set; capability `state.guarantee.<name>` for each above unordered): `UNORDERED` (no ordering against any event; needs nothing and is all a witness without a frontier can give), `AT_LEAST_FRONTIER` (the state reflects every event recorded up to and including the frontier, and perhaps later effects; enough for "had already happened", never for "had not") and `ATOMIC_AT_FRONTIER` (exactly the state after the event at the frontier). A consumer states the weakest it accepts; a backend gives at least that or refuses with `CapabilityMissing` naming the guarantee. **`ATOMIC_AT_FRONTIER` has no contract yet, so it is registered nowhere and no backend may advertise it.**
- **How kfake gives the frontier.** The frontier is the recorder's last sequence read **before** the state is read. kfake applies a request's effect within one turn of its request loop and answers a state read between turns, so every event recorded by that moment is either about a request already applied or about nothing that changes state; the state read afterwards reflects each of them, and may reflect later effects. That is `AT_LEAST_FRONTIER`. It is not atomic, because requests keep being processed between the two reads.
- **Provenance.** Every witness states a mechanism. The kfake witnesses read kfake's own state: a simulator-truth witness, not what a real broker's administrative API would answer (carried into conformance, #26).
- **The log on kfake.** kfake exposes no record contents. Reading the log means a Fetch through the request engine, which would be observed, counted against rules and exposed to faults like the system under test's own, breaking the premise that the trace holds only what the SUT did. The sidecar therefore **does not advertise `state.read.log`**: it is refused, and a scenario or oracle that needs it is `Unsupported` at preflight. Reading it needs either a witness-tagged connection excluded from the engine and the transport (designed, not built) or an upstream kfake API.
- **Produce `acks` (#118): not needed by B4.** No oracle or witness reads it, so no typed observation field is added now; it remains a field in the pattern of #61 for the slice that needs it.
- **An `OffsetFetch` response observation** stays a separate, weaker evidence kind (a typed observed field in the pattern of #61, never a witness). B4 adds none; the witness record being a type of its own is what keeps the two from being substituted for each other.

### Owner issues and the contract that would prove each part

| Part | Owner | Contract that would prove it |
|---|---|---|
| `ResponseWithheld`, `ResponseReleased` | #58 (with #68) | `observation.event.<type>` contracts in `ObservationContract` with ordering and causality checks, run against the real sidecar; new flawed-double cases (released before withheld, a withheld response with a later `ResponseWritten` that nothing released, two resolutions). |
| `RequestHoldResolved`, discard on connection loss | #125 (depends on #68, #120; binding only with ADR-0015) | An event contract plus a fault contract: disconnect, release and session close race with exactly one terminal resolution, a repeated release returns the established one, a discarded request is never processed (shown by a witness, not by silence). |
| Witness record, frontier, guarantee | #62 | `state.inspection` capability contracts per query kind; a contract that a witness stating a guarantee it cannot meet fails; unsupported witnesses fail with `CapabilityMissing`; the flawed doubles include a witness with a wrong frontier. |
| Mechanism and origin | #56, #63 | Field contracts in the pattern of #61, with flawed doubles that default the field. |
| Connection identity | #120 | The acceptance list of #120: two connections of one client and connections of two clients told apart; identity absent, not defaulted, where unsupported; survives the protocol and gRPC adapter; filterable. |

### What this amendment does NOT decide

- Whether the hold events are exactly these types and names, whether processing completed and `OperationApplied` are separate events or one record with a field (#62), or any capability id spelling (all names and ids here are illustrative or provisional).
- Whether a held request is discarded or completed when its connection is lost: that is [ADR-0015 section 3a](0015-fault-model.md) (formerly open question 8), Accepted (#119). This amendment only says how the resolution is recorded.
- Hold events without upstream support (#62, #121). The witness query vocabulary, the exact set of consistency guarantees and how kfake supplies a frontier were left to #62 and are recorded in section 7 for review. The control-protocol bump is ADR-0010's (version 2).
- Whether application evidence is ever a trace record. It is not proposed to be; it stays a provenance-labelled input to assertions (see the ADR-0012 amendment). Its transport and the remote workload path are #144.
- Any change to existing events, their causes, the ring and replay rules, or what is advertised today. A new event or field is additive and is refused by every backend until it has its capability and contract.

### Implementation notes (C2, #125, #58): the hold events

The three events of amendment section 2 are implemented with the names and causes given there. `RequestHoldResolved` carries the hold id, the rule, the request, the **connection** (a hold exists only for a request bound to one, so it is required, not optional), the terminal state (`RELEASED` or `DISCARDED`) and the cause (`RELEASE_REQUESTED`, `CONNECTION_LOST`, `SESSION_CLOSED`). `ResponseWithheld` carries the hold, rule and request. `ResponseReleased` carries the hold, request, state and cause (a `DISCARDED` one is a drop). A release is only ever requested and a discard is only ever a lost connection or a closed session (`HoldOutcome` checks it). Capabilities: `observation.event.request-hold-resolved`, `observation.event.response-withheld`, `observation.event.response-released`, advertised only with the hold cell that records them and with `observation.event.fault-applied` and `observation.field.request-observed.connection` (`HonestyCheck` fails the build otherwise; ADR-0015 section 6). The trace refuses a double resolution, a response after a discard, and a resolution caused by another rule, request or connection. `FaultApplied.actionKind` is `hold-request` or `withhold-response`. Mechanism and origin on `FaultApplied` remain unimplemented.

## Amendment (#56, accepted with this change): error identity for SaslHandshake, PushTelemetry, DescribeConfigs and OffsetForLeaderEpoch

> **Accepted with the change that implements it.** Additive: nothing accepted above changes, and no capability id is added.

`observation.field.response-written.errors` is defined above as the decoded, version-aware errors of a response, "a response of an API without an extractor reports nothing". Four APIs had no extractor, so a scenario could not prove from the event stream that **the backend itself answered** them (ORKA scenarios need, for example, `UNSUPPORTED_SASL_MECHANISM` to a SaslHandshake, `UNKNOWN_TOPIC_OR_PARTITION` for one resource of a DescribeConfigs, `UNKNOWN_SUBSCRIPTION_ID` or `TELEMETRY_TOO_LARGE` to a PushTelemetry). They now have one, in the same `ResponseErrors` record and under the same capability:

| API | Reported | Shape |
|---|---|---|
| SaslHandshake (17), v0 and v1 | the top-level `error_code` | `topLevel`, no entities |
| PushTelemetry (72), v0 | the top-level `error_code` | `topLevel`, no entities |
| DescribeConfigs (32), v0 to v4 | `error_code` of **each resource**, with its identity | no `topLevel`; one entity per resource, `Entity.ConfigResource(resourceType, name)` |
| OffsetForLeaderEpoch (23), v0 to v4 | `error_code` of **each partition** | no `topLevel`; one `Entity.Partition` per topic and partition |

- **New entity kind.** `ResponseErrors.Entity.ConfigResource(int resourceType, String name)` carries the resource type exactly as the wire has it (2 topic, 4 broker, 16 client metrics, 32 group; never reinterpreted) and the resource name, so a topic and a broker of the same name stay two entries. It is a new member of the `entity` oneof of `ResponseErrors.EntityError` (field 5, message `ConfigResource {resource_type, name}`) in the control protocol and in `kestrel.remote.v1`: additive, a reader that does not know it sees an entity that names nothing and must not guess. The remote generated bindings are regenerated.
- **What is reported is the frame written.** The response is decoded from the bytes handed to the transport. For a SaslHandshake that matters: for a mechanism the cluster does not offer, kfake would accept it at the handshake and the **transport substitutes** `UNSUPPORTED_SASL_MECHANISM` (33) with the offered mechanisms and then closes the connection (owner decision of 2026-11-25); the event reports 33, attributed to that handshake, not the 0 kfake produced. A mechanism the cluster offers reports a carried `NONE`.
- **Version awareness, never defaulted.** Each API is decoded at the response's own version; DescribeConfigs and OffsetForLeaderEpoch have no top-level code, so none is reported (absent is not 0). A frame that does not decode is a defect of the session, as for every other API.
- **Reading it.** `ResponseWritten.errors().topLevel()` for 17 and 72; `entities()` for 32 (`Entity.ConfigResource`) and 23 (`Entity.Partition`). `ResponseFilter` is unchanged: its `topLevel` criterion serves 17 and 72 and its `partitionError` criterion serves 23; it has **no resource criterion**, so a reader selects a DescribeConfigs response by scanning `entities()` for the resource, which the typed form supports; a filter criterion would be a separate additive API change and is not proposed here.
- **Not built.** `SaslAuthenticate` (36) is not extracted: its authentication-failure answer, written by the transport before the close, still carries no errors. Other APIs without an extractor stay unreported.
- **Proof.** `ResponseErrorsContract`, five rows driven by a hand-written request per API and checked against an independent reader of the wire frame (the Apache Kafka client's own message classes), with exactly one request of the API, exactly one response attributed to that request, and the event's errors equal to what the frame carried, entry for entry; the double has six deliberate flaws for them (`ObservationContractBitesTest`). Go: extractor tests for each version (`responseerrors_test.go`), and `response_error_identity_test.go` runs the control server and reads the events, including the transport-substituted answer and its close. The capability is not qualified per API (it never was); what the contract proves per API is stated here and in the traceability document.

## Amendment (#56, accepted with this change): typed request details (G01 to G04)

> **Accepted with the change that implements it.** Additive: no capability id, wire number or behaviour changes; the control protocol stays at version 1 and `kestrel.remote.v1` gains one optional member.

**Design (the whole surface, before the slices).** `RequestObserved` gets one typed, versioned, per-API record, `RequestDetails` (domain), carried as `details` (control field 13, remote field 13). It has six optional members, each its own capability `observation.field.request-observed.<name>` proven by its own contract (`HonestyCheck` refuses a capability without one). A member is read from the frame of the request kind and version that carries it, is never defaulted, and is absent for every other request (absent means not reported, not zero, false, empty or complete). Java: `ScenarioEvent.RequestObserved.details()` (`RequestDetails.NONE` when nothing is reported; the earlier constructors are kept). Remote: `ObservedEvent.RequestObserved.details` with `RequestDetails`. `RequestSelector` and rule matching are **not** changed: no ORKA test of these gaps needs matching on these fields (they read the trace), reported as an observation.

| Capability (suffix) | Member | API and versions | What is reported |
|---|---|---|---|
| `coordinator-keys` | `CoordinatorKeys{keyType?, keys, truncated}` | FindCoordinator v0 to v4+ | every key in wire order (one key before v4, a list from it); `keyType` is the wire byte from v1 (0 group, 1 transactional id, 2 share group), absent for v0 (never 0), unknown values kept as numbers |
| `groups` | `RequestGroups{groups, truncated}` | OffsetFetch (one group before v8, the list from it), LeaveGroup (every version) | group ids in wire order; the members of a LeaveGroup v3+ are not reported |
| `topics` | `RequestTopics{allTopics, targets, truncated}` | Metadata, ListOffsets | Metadata: topics, or `allTopics` (null list from v1, empty list in v0; an empty list from v1 is none). ListOffsets: each topic and partition. A topic id (Metadata v10+) is resolved to a name only through the cluster's own state (the resolution Produce already uses), otherwise reported as the id (`TopicReference.Unresolved`); a topic carried by both is reported by its name |
| `produce-acks` | `int` (int16) | Produce, every version | required acks as the wire holds them (0, 1, -1); 0 is a value |
| `produce-compression` | `ProduceCompression{batches[partition, codec], truncated}` | Produce | the low three bits of each record batch's attributes, in wire order with its partition; absent when a batch cannot be read (old message set, bad length, no batch), never "uncompressed" |
| `end-txn-commit` | `bool` | EndTxn, every version | true commit, false abort (a reported value) |

The wire numbers are the member numbers of `RequestDetails` (1 to 6 in the order above, in both protocols). Resource identity is kept: a key has its type, Produce reports partitions where it addresses them, a topic is reported as the name or the id the wire carries.

**Bound.** Each list keeps at most `RequestDetails.MAX_LIST_ENTRIES` = 1024 entries (the whole request is scanned, only the first are kept, and ids are resolved only for those kept), and the recorder then applies the event payload byte bound to each list by omitting whole trailing entries. A cut list is marked `truncated`, is a prefix, `complete...()` is empty, and it is never presented as complete. Nothing is shortened.

**Reconciliation of `group-member`.** `observation.field.request-observed.group-member` is unchanged and still means exactly the member identity (group, member id, instance id, generation or member epoch) of Heartbeat, JoinGroup, SyncGroup, OffsetCommit, TxnOffsetCommit, LeaveGroup before v3 and ConsumerGroupHeartbeat. It never covered FindCoordinator keys (a key is not a member) nor a LeaveGroup v3+ (a list of members), and this amendment does not widen it: those are `coordinator-keys` and `groups`. A LeaveGroup v3+ still reports no `groupMember`.

**Proof.** Six contracts (`CoordinatorKeysContract`, `RequestGroupsContract`, `RequestTopicsContract`, `ProduceAcksContract`, `ProduceCompressionContract`, `EndTxnCommitContract`) driven by hand-written requests built with the Apache Kafka client's message classes (the independent evidence is the request's own `DetailRequest.carries()`), plus unmodified consumers and producers where they exist; negative rows (an API or version without the field reports none; different details are distinguishable; commit versus abort; acks 0, 1, -1; gzip versus none, mixed codecs; thousands of entries bounded and marked); 16 deliberate flaws of the double in `ObservationContractBitesTest`; Go unit tests per version and the bound; remote rows C169 and C170 in Java and Go.

**Not provided.** Fetch topic ids by name (the partitions of Fetch are unchanged), Metadata v10+ ids that the client sent without a name are resolved only if the cluster knows them, and nothing about the response.
