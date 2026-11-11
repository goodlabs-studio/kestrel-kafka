# ADR-0006: Observation contract

**Status:** Proposed. For review before any observation code is written.

## Context

Scenarios have to see what a backend did, for two reasons: assertions are evaluated over an event trace, and a step such as `WaitFor` blocks until a request occurrence has been observed. Both need an event stream that is correct, replayable and honest about what it can substantiate.

ADR-0003 fixed the identity and ordering model, and ADR-0005 fixed what a request is and how occurrences are counted. This ADR specifies the stream itself: what each event means, how it is correlated and ordered, how it is buffered and retained, how a subscriber replays it, and how it fails. It is **backend-neutral**: the same contract must hold for kfake, a Java simulator or real Kafka, and it does not mention a transport.

Three things in the current model need resolving, and this contract resolves them:

- The port says "zero replays everything still retained" and also that an aged-out position fails the stream. These conflict.
- `RequestObserved` carries one optional `matchedRule`, but ADR-0005 lets one request match several rules, and one rule match for several partitions.
- `ResponseDelivered` implies the client received the response, which a backend cannot know.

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
| `ResponseWritten` | The backend wrote the response for a request to its connection. It does **not** mean the client received it. (Renames `ResponseDelivered`.) | the `RequestObserved`, or the `FaultApplied` when the fault produced the response | `requestId`, error code if the backend knows it |
| `ConnectionClosed` | A connection closed, with the reason: by a fault, by the peer, or by shutdown. | the `FaultApplied` when a fault closed it | reason, `requestId` if tied to one |

`RuleMatched` is new. It is how a scenario waits for "the Nth occurrence was observed" without counting again, since counting is the backend's job (ADR-0005). `RequestObserved` no longer carries a matched rule: matching is reported by `RuleMatched`, once per rule and scope key, and that can be several events for one request.

**Per-request order:** `RequestObserved`, then for each rule that matches, `RuleMatched` then `FaultApplied`, then `ResponseWritten` or `ConnectionClosed`. A request held by the backend, or one that outlives its session, may have no final event; the stream does not invent one.

### Identity and order

Identity is as in ADR-0003: `eventId` (this observation), `ruleId`, `requestId` (ADR-0005: assigned in request-loop order, unique within a session) and `causedBy`.

`sequence` is assigned **by the backend, per session, at the single point where an event is recorded**. It starts at **1**, is **gap-free**, and strictly increases in the order events are delivered. It records observation order, not processing order or causality (ADR-0003). Because a cause is always recorded before its effect, a cause always has a lower sequence than its effect. Timestamps are informative and are never used for ordering.

### The recorder

Each session has a **backend-local recorder**. Every event is recorded through it, and every subscriber reads from it.

- **The request path does the minimum.** Recording assigns the sequence and id, copies the event's values, appends to a fixed-size ring buffer and signals readers: constant work under one short lock. It never waits for a subscriber, never performs I/O and never calls out of the process. Observation therefore cannot stall request processing.
- **Subscribers are asynchronous.** A subscriber reads at its own pace from its own position. A slow subscriber affects only itself.
- **Retention is bounded by count.** The ring holds a fixed number of events; recording a new event beyond capacity evicts the oldest. The capacity is configured per session and must have a documented default. Eviction is normal bounded behavior, not an error by itself. It becomes a failure when a subscriber still needed an evicted event, which is detected at read time (below).
- **Events are immutable once recorded.** A subscriber receives its own copy and cannot affect what others see (the same rule as ADR-0005's request copies).

The synchronous `Subscribe` callback in `adapter/requestmatch` is an internal hook for rule matching. It is **not** this contract and is not exposed as the observation API.

### Subscription and replay

A subscription names a start position:

| Position | Meaning |
| --- | --- |
| `from(n)` | Deliver event `n`, then `n+1`, and so on, in order. |
| start of session | `from(1)`. |
| live | `from(latest + 1)`: only events recorded after subscribing. |

Positions are strict. If the event at the requested position has already been evicted, the subscription **fails immediately** with `ObservationLost`. It never silently starts from the oldest retained event. This replaces the old "zero replays everything still retained".

**Delivery guarantee, per subscription:** events arrive in sequence order, each at most once, with **no gaps**, or the subscription ends with a terminal failure. A subscriber that falls so far behind that the next event it needs was evicted fails at that point with `ObservationLost`; it is never handed a later event with the missing ones skipped. A failed subscription does not resume. To recover, resubscribe from the last sequence seen plus one; if that is still retained, the consumer loses nothing, and it deduplicates by sequence.

**No race between arming and watching.** `arm` returns the **sequence of the rule's `RuleArmed` event**. A scenario subscribes `from` that sequence, so a rule that fires immediately cannot fire before the subscription exists, and the event is replayed rather than missed. Without this, `WaitFor` would be racy.

### Failure

| Condition | Result |
| --- | --- |
| A needed event was evicted, or a requested position has aged out | The subscription fails with `ObservationLost`, naming the requested and the oldest retained sequence. The scenario ends as `InfrastructureError` (ADR-0003, ADR-0004). |
| The session closes | The stream delivers every recorded event, then completes normally. |
| Observation is not supported | `CapabilityMissing` at subscribe time. |
| The recorder cannot record (an internal fault) | The stream fails with a `TransportFailure`; the scenario ends as `InfrastructureError`. |

A loss is **never** silent and **never** downgraded to `Unsupported`.

### Capabilities

`observation.events` means the session has a recorder with the replay and failure semantics above. Each event type also needs its own capability, `observation.event.<type>` in kebab case (`observation.event.request-observed`, `observation.event.rule-matched`, `observation.event.fault-applied`, `observation.event.response-written`, `observation.event.connection-closed`), because backends differ in what they can observe: a backend with no view of the connection layer cannot honestly record `ResponseWritten` or `ConnectionClosed`.

A step or assertion requires the event types it reads, derived as in ADR-0004. A backend advertises only the types it can substantiate. A scenario that needs an unadvertised type is `Unsupported`, never run with a weaker substitute.

### Unresolved topics

A request may address a topic ID the backend cannot resolve to a name. The event carries an explicit reference that is either a **resolved name** or an **unresolved ID**, never an ID formatted as if it were a name. Consumers can then distinguish "the topic called `orders`" from "a topic whose ID is unknown".

## Consequences

- Assertion and synchronization semantics no longer depend on how a backend instruments events. Two backends must record the same events at the same points, or advertise that they do not.
- Observation cannot slow the request path, and a slow consumer cannot cause unbounded memory: the cost of falling behind is an explicit, local failure.
- Retention is by count, so a long scenario with a busy cluster can outrun a slow subscriber. The failure is explicit, but the default capacity matters and needs measuring.
- The domain and ports change when this is implemented: add `RuleMatched`, rename `ResponseDelivered` to `ResponseWritten`, remove `matchedRule` from `RequestObserved`, give events an explicit topic reference, add `ObservationLost` to `BackendError`, return the `RuleArmed` sequence from `arm`, and replace the "zero replays everything" wording on `ClusterObservationPort`. `WaitFor` also needs a rule action that observes without effect. These land with the implementation, not with this ADR.
- Events that need a view of responses and connections depend on a transport-level layer in the kfake backend. That layer is experimental (#7), so those event types will not be advertised until it has contract tests.
- A transport maps replay positions onto its own stream resume (for example a gRPC stream resumed from a sequence). The positions and failures here are the contract; the transport is not specified.

## Questions for review

1. **Capacity and retention:** what default ring capacity, and should retention also be bounded by time? Proposed: count only, sized from measurement.
2. **Scope of a loss:** fail only the lagging subscription (proposed), or the whole session?
3. **Capability granularity:** one capability per event type (proposed), or a single flag?
4. **`ResponseWritten` error code:** worth requiring? It means the transport layer parses responses.
5. **Event set:** are state-transition events (a leader moved) needed now? Proposed: no. A standalone mutation is acknowledged by its port call, and a rule-triggered one is reported by `FaultApplied`.
6. **Sequence base:** start at 1, reserving 0 for "none" (proposed), or at 0?
