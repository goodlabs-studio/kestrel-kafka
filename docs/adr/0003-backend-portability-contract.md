# ADR-0003: Backend portability contract

**Status:** Accepted.

**Implementation:** Partial. Sessions, rules, event identity and ordering, and the request phases are implemented and exercised by the in-memory double, the kfake backend and, for the capabilities it advertises, the real Apache Kafka backend behind an interposer (ADR-0021), and the shared contract suite runs against all three. The portability claim is established in part: two request-processing backends exist (kfake, and real Kafka with a narrower advertised set), while the in-memory double tests orchestration, not Kafka request processing. Further backends, and the capabilities the real backend does not advertise, are not covered.

> **Refined by [ADR-0015](0015-fault-model.md) (accepted, #119).** The fault model extends this ADR additively; nothing accepted here changes.

## Context

Scenarios must describe *what must happen*, not how kfake achieves it. A Java-native simulator or real Kafka must be able to replace kfake without changes to scenarios or the engine. Portability is only real if it can be checked.

## Decision

### Three invariants

1. **No backend-specific types in the core, scenarios or engine.** `kmsg`, franz-go and kfake types, and kfake's own controls (`ControlKey`, `Fault`, `SleepControl`), exist only inside the kfake backend.
2. **No synchronous remote orchestration in the Kafka request path.** The engine installs complete rules before traffic arrives. The backend matches and executes them locally and atomically. Observing a request and then sending a separate command is a race and is not an acceptable way to inject a fault.
3. **Every backend advertises capabilities and passes the shared contract suite** (ADR-0004).

### Session scoping

Every backend operation belongs to a `ClusterSession`. `ClusterBackend` is a stateless handle that creates sessions; the session owns the cluster, its fault rules, its mutations, its event stream and its state inspection. Concurrent independent tests are isolated by construction, and isolation is a tested contract requirement.

### Fault rules

A `FaultRule` is self-describing: selector (API, optional topic and partition, and an occurrence with an explicit counting scope), a `RequestPhase`, and an action. `arm` returns only after the backend has acknowledged the rule is active. The action executes **atomically at its phase within the one matching request**. Multi-phase or multi-request behavior is expressed as separate rules or as a composite defined later with its own explicit atomicity scope; composites are not assumed atomic.

Request phases (`BEFORE_APPLY`, `AFTER_APPLY_BEFORE_RESPONSE`, `BEFORE_SEND`) are separate from connection events (`OPENED`, `CLOSED`). Cluster mutations are modelled once; a rule triggers one through `ApplyMutation`.

### Event identity and ordering

Events carry distinct ids because they answer different questions:

| Field | Meaning |
| --- | --- |
| `eventId` | This observation |
| `ruleId` | The installed rule the event concerns, when there is one. One rule may match many requests. |
| `requestId` | One Kafka request, when the event is tied to one. Absent on `RuleArmed`, which happens before any request exists. |
| `causedBy` | The `eventId` of the observation that caused this one, when there is one |

`sequence` is assigned by the backend per session and records the **observation order**: the order in which observations were recorded. It is *not* processing order and implies no causality. Two independent requests can execute concurrently while their observations receive consecutive sequence numbers. Sequence numbers exist for replay from a position and for gap detection.

We do **not** promise a total order of independent events, because that would require centralised serialisation that real clusters do not have. We promise:

- **Per-request order:** `RequestObserved`, then `FaultApplied`, then `ResponseWritten` (originally `ResponseDelivered`; see ADR-0006) or `ConnectionClosed`.
- **Causal order:** an event is delivered after its `causedBy`.
- **Deterministic rule execution:** a matched rule executes at its declared phase, once per occurrence scope.

Stream policy: bounded retention, replay from a sequence number, no silent loss of assertion-critical events. If reliable observation cannot be maintained (a gap, an overrun, an aged-out position), the stream fails explicitly and the scenario ends as an infrastructure error.

> **Refined by [ADR-0006](0006-observation-contract.md).** It specifies the event vocabulary and the exact point each event is recorded (adding `RuleMatched` and renaming `ResponseDelivered` to `ResponseWritten`, since a backend cannot know a client received a response), the recorder, strict replay positions, and failure on loss, including when a session closes. Arming stays independent of observation: `arm` always acknowledges installation, and returns the `RuleArmed` replay cursor only when replayable observation is negotiated. The guarantees above stand; the event names and the replay wording are superseded where the two differ.

### Transport

Protobuf and gRPC are an **infrastructure contract** behind the gRPC adapter, not the domain model. Generated types never cross into the core, and a Java backend implements the ports directly without them. The schema was authored (#35, [ADR-0010](0010-control-protocol.md)) only after the Java ports had been exercised and kfake's interception hooks validated, so as not to freeze a premature second copy of the domain model. Kafka request traffic never passes through the control plane.

### Proof of portability

An in-memory stub validates Java orchestration but is **not** evidence of portability: it processes no requests. The portability proof is partial. A second backend that does process requests now exists, the real Kafka backend (ADR-0021), and it passes the contracts for the capabilities it advertises; one workload, written once and armed and observed through the ports, runs against it and against kfake with the same observations (`produce.lost-ack-retry`, ADR-0009). Running arbitrary scenarios against both with no change to the scenario or application code is not proven: the real backend advertises a small subset.

## Consequences

Backends are replaceable, scenarios are stable, and unsupported behavior is visible. Cost: contracts that must be specified carefully (acknowledgment, ordering, replay), and some kfake behavior may need upstream hooks or backend-local wrappers.
