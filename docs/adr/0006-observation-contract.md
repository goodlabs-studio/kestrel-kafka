# ADR-0006: Observation contract

**Status:** Accepted

**Implementation:** Verified for the kfake backend: six event types and six typed fields (#61), each advertised behind a contract that runs against the real sidecar. The typed fields and event types not yet recorded are listed under [Implementation status](#implementation-status).

> **Refined by [ADR-0015](0015-fault-model.md) (proposed, #119).** The fault model extends this ADR additively; nothing accepted here changes.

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
| `RequestObserved` | The request reached the backend's request-processing entry point and was given its identity. It says **nothing** about whether the request was processed. | none | `requestId`, API, version, receiving broker, the topic-partitions it addresses |
| `RuleMatched` | A rule's count reached its Nth occurrence for a scope key (ADR-0005). The trigger fired; the action is about to execute. | the `RequestObserved` | `ruleId`, `requestId`, scope key |
| `FaultApplied` | The rule's action **actually executed** at the declared phase. A matched rule whose action could not be executed produces no `FaultApplied`. A transport adapter matching a request is not enough. | the `RuleMatched` | `ruleId`, `requestId`, phase, action kind |
| `ResponseWritten` | A **complete Kafka response frame** was successfully written to the backend's transport abstraction. A partial write, or a response that is merely queued, does not qualify. It does **not** mean the client received it. (Renames `ResponseDelivered`.) | the `RequestObserved`, or the `FaultApplied` when the fault produced the response | `requestId`; optionally error details (below) |
| `ConnectionClosed` | A connection closed, with the reason: by a fault, by the peer, by shutdown, or because its broker was removed (`BROKER_REMOVED`, ADR-0011 "Broker lifecycle"). | the `FaultApplied` when a fault closed it | reason, `requestId` if tied to one |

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
- **Typed fields not listed above (#61).** Client or connection identity, member errors of `LeaveGroup` v3+, the member epoch of other KIP-848 requests than `ConsumerGroupHeartbeat` and the partition scopes of APIs beyond Produce and Fetch are not recorded and not advertised. Each needs its own field capability, contract and flawed-double case.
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
