# ADR-0010: The control protocol and the gRPC adapter

**Status:** Accepted, for protocol version 1 (#35, refined in #36). Amended at the G2 review of 2026-11-19 (#54, #134): the error kinds of section "Failures" gain the additive kinds listed there; the protocol stays version 1.

**Implementation:** Verified. The Go sidecar implements the schema (ADR-0011), and the Java adapter passes the backend contract suite against it (`KfakeBackendContractTest`) as well as against a Java host of the protocol. The typed refusal kinds of "Failures" (#160) are implemented in the sidecar, the adapter and the Java host, and the backend contract suite requires them of every backend.

([ADR-0008](0008-consumer-api-distribution-release.md) is the consumer API and distribution strategy and ADR-0009 is the conformance contract; this ADR took the next number.)

## Context

ADR-0002 chose a Java core with a Go sidecar and gRPC for the control plane between them. ADR-0003 deferred the schema on purpose: writing messages before the Java ports had been exercised and kfake's interception hooks validated would have frozen a second, premature copy of the domain model. Both conditions are met. The ports have a contract suite (ADR-0004, ADR-0006), and the feasibility spike (`docs/spikes/kfake-feasibility.md`) listed what the protocol must carry: start and stop a cluster, arm a rule and receive an acknowledgment, disarm, apply a mutation, a replayable event stream with per-session sequence numbers, granular capability declaration and state queries. Records are read over the ordinary Kafka protocol and never over this one.

## Decision

The schema is `kestrel-protocol/src/main/proto/kestrel/control/v1/control.proto`, one service, `KestrelControl`. It is an infrastructure contract. It is not the domain model: ids (capabilities, features, rules, events, requests) are opaque strings, Kafka API keys and error codes are plain numbers, so the Kafka and KESTREL vocabularies can grow without a schema change and unknown values stay representable.

### What the messages carry, and why

| RPC | Port it serves | Derived from |
|---|---|---|
| `Negotiate` | none: the first call on a connection | #30 (explicit, checked version negotiation) |
| `GetCapabilities` | `ClusterBackend.capabilities` | ADR-0004: static capabilities, independent of the protocol version |
| `Preflight` | `ClusterBackend.preflight` | ADR-0004: asked before provisioning, provisions nothing |
| `ResolveCompatibility` | `ClusterBackend.resolveCompatibility` | ADR-0007 stage 2; only broker-side requirements are sent |
| `StartSession` | `ClusterBackend.start` | spike: one session per cluster, a sidecar hosts many; the client names the session (see Session ownership); the response carries the runtime capabilities and the effective compatibility the core checks against the promise |
| `CloseSession` | `ClusterSession.close` | idempotent by contract; valid for an id in any state; spike verified cleanup and isolation |
| `ArmRule`, `DisarmRule` | `FaultInjectionPort` | ADR-0003/0005: the response is the acknowledgment (a rule is active before the call returns); `replay_cursor` is present exactly when observation is negotiated (ADR-0006) |
| `ExecuteMutation` | `ClusterMutationPort` | spike: leader moves; the response means the mutation is applied |
| `Observe` (bidirectional stream: start, then credit; the server streams events) | `ClusterObservationPort` | ADR-0006: strict replay, gap detection, per-subscription loss |

Rules and mutations are self-describing messages (selector with occurrence and scope, phase, action as a `oneof`): the engine arms them ahead of time and is never in the request path (ADR-0003).

### Version negotiation (#30)

`Negotiate` is the first call. The client states the inclusive range of control-protocol versions it speaks, the backend picks the highest common one, or answers `compatible = false` with both ranges, its name and version, and a reason. The adapter performs it in `GrpcClusterBackend.connect`, before anything else, so an incompatible backend is rejected before a scenario runs with a message that names both ranges. A server that does not know `Negotiate` (`UNIMPLEMENTED`) is reported as not speaking this control protocol. A backend that chooses a version the adapter does not speak is a protocol violation.

Four versions stay distinct ([ADR-0008](0008-consumer-api-distribution-release.md)): the control-protocol version here, the capabilities (ADR-0004), the Kafka compatibility (ADR-0007), and the KESTREL and client library versions. Negotiation involves only the first. The KESTREL and backend versions travel in the handshake; the adapter takes no decision on them in version 1. ADR-0008 has the launcher, not the adapter, require that, for the bundled kfake backend, `backend_version` (which for that backend is the coordinated KESTREL release; no schema change) equals the framework release, and an external kfake executable of another release is refused unless explicitly allowed. Other backends keep their own versions: their compatibility is the negotiated protocol, their capabilities and an adapter policy, not a version comparison. An incompatible backend is still rejected before a scenario runs. Version 1 is the only version. Typed observation fields (#61, ADR-0006) are additive `optional` messages inside it: a backend that does not advertise a field capability never sets it, a client that does not know a field ignores it, and an unset field is "not reported", never a default. The endpoint specification (#83) is likewise additive: `ClusterSpec.endpoints` is a new field, an absent one is loopback on ports the backend picks, and a backend that predates it never advertises `cluster.endpoints`, so a client that needs it is refused at preflight. Topic administration (#84) is additive in the same way: `TopicSpec.configs`, `ClusterSpec.topic_auto_creation` and three new `ClusterMutation` kinds (`create_topic`, `delete_topic`, `expand_partitions`); an absent auto-creation is off, and a backend that predates them never advertises the capabilities they derive. Broker lifecycle (#85) adds two more `ClusterMutation` kinds (`add_broker`, with an optional id, and `remove_broker`) and the close reason `CONNECTION_CLOSE_REASON_BROKER_REMOVED`; a client that does not know the value fails the event loudly rather than reading it as another reason.

### Session ownership

A session belongs to the client from the moment it asks for one, not from the moment the backend answers. If the backend assigned the id, a start whose response is lost, late or corrupted would leave a running cluster that nobody can name, and with several sessions per sidecar that is a leak the client cannot repair. So:

- **The client chooses the session id** (`StartSessionRequest.session_id`: opaque, non-empty, unique; the adapter uses a random UUID). The backend uses it as the session's id and echoes it; any other value is a protocol violation.
- **`StartSession` is idempotent per id.** Repeating it with the same id and specification returns the same session (waiting for a start in progress) and provisions nothing more; the same id with another specification is `ALREADY_EXISTS`.
- **`CloseSession` is valid in any state and always succeeds idempotently.** A running session is released; a start in progress is awaited or cancelled and then released; an id the backend has never seen is remembered as abandoned. After a close, a `StartSession` for that id is rejected (`ABORTED`) and provisions nothing, so a late or duplicated start cannot recreate a session the client abandoned. A backend keeps abandoned ids as long as its own process, or, to bound that memory, up to a limit past which it refuses every id it is not already running (`RESOURCE_EXHAUSTED`): a closed id is then refused with `ABORTED` or `RESOURCE_EXHAUSTED`, and is never started either way. The contract is order-independent: a close that overtakes its start and a start that overtakes its close both end with no session left.
- **The adapter closes the id it chose whenever a start does not end in a usable session**: a timeout, a broken connection, a malformed or contradictory response, or a refusal. If that close fails too, the failure is attached to the one reported as a suppressed exception. A `close()` that fails leaves the session open, so closing again retries it; only a close the backend confirmed makes later closes no-ops.

What a client cannot repair is a backend it can no longer reach at all; a sidecar therefore also releases sessions whose control connection is gone (implemented: a session belongs to the control connection that started it, ADR-0011 "Sessions". This is backend-wire ownership of a session's lifetime only: it is not an authorisation model, since only starting a session checks the connection, and it is not a reconnectable consumer-side ownership model; abandoned ids stay bounded by failing closed, #36).

### Failures

A failed call is a gRPC status with a typed `ControlError` in the trailing metadata under the binary key `kestrel-error-bin`. The key is part of the protocol and is spelled out in code: gRPC-Java's `ProtoUtils.keyForProto` would derive `kestrel.control.v1.ControlError-bin` from the message name, which another implementation could not guess. A test sends the literal key from outside the adapter's own constants. The status code alone is too coarse: the core maps each `BackendError` kind to a different outcome and must not collapse them. So the kind travels explicitly (`CAPABILITY_MISSING` with the exact missing ids, `TIMEOUT`, `CANCELLED`, `OBSERVATION_LOST` with both sequences, `INTERNAL`, and, added within version 1 (#160), `CLOSED`, `NOT_FOUND`, `ALREADY_EXISTS`, `INVALID_ARGUMENT`, `RESOURCE_EXHAUSTED` and `UNRESOLVED`), and a status without it is read conservatively from its code: never as a capability, never as a pass (a bare `NOT_FOUND`, `ALREADY_EXISTS`, `INVALID_ARGUMENT` or `RESOURCE_EXHAUSTED` is read as its kind, anything else as a failure of the transport). Detail that cannot be decoded (invalid protobuf, ids the domain refuses) is itself a `TransportFailure`, for unary calls and streams alike: it is handled in the one decoder, so no other exception type escapes the transport boundary. An untyped `CANCELLED` is a cancellation only if the calling thread was interrupted; otherwise the connection or backend went away, which is a `TransportFailure`. A deadline on any unary call is a `Timeout` (an observation stream has no deadline) (an infrastructure problem, not a scenario deadline); an unreachable or broken backend is a `TransportFailure`. A successful response never encodes a failure, except where a negative answer is the answer (`Negotiate`, `Preflight`, `ResolveCompatibility`).

**Additive error kinds (decided at G2, 2026-11-19; protocol stays version 1).** `ControlError.Kind` gains `KIND_CLOSED`, `KIND_NOT_FOUND`, `KIND_ALREADY_EXISTS`, `KIND_INVALID_ARGUMENT`, `KIND_RESOURCE_EXHAUSTED` and `KIND_UNRESOLVED`, each with a `BackendError` subtype of the same meaning (`Closed` exists and gains its wire kind; the others are new, additive, pre-1.0 subtypes), so that distinct failures reach Java instead of collapsing to `TransportFailure` (today `ALREADY_EXISTS`, `INVALID_ARGUMENT` and `RESOURCE_EXHAUSTED` travel as a bare status, which `fromStatus` reads as `TransportFailure`). `KIND_UNRESOLVED` says that a mutating call was sent and the backend could not say whether it took effect; it is never a pass and never a failure of the scenario (`docs/design/java-remote-mapping.md`, section 2.2). The values and the Java and remote mapping are those of that document, section 2.1. Because both ends negotiate before anything else and the additions are new enum values, no version bump is needed; a reader that does not know a kind keeps the rule above (a failure, never a success, never a default) and, on a mutating call, treats the effect as unknown. The sender side fails closed too: a test enumerates the permitted `BackendError` subtypes and fails if one has no explicit mapping in `ControlErrors.toStatus` and `typed`, and an unmapped kind is marked as such in its detail, never silently sent as `KIND_INTERNAL`.

Unknown enum values, unset `oneof`s, absent messages the domain needs (a release, a version range, a profile, a selector) and numbers the domain refuses are protocol violations (`TransportFailure`), never defaults. Enum zero values are `UNSPECIFIED` for this reason. A scalar that is zero is a legal zero: proto3 cannot tell it from unset, so a field where zero would be a plausible mistake must be `optional` or wrapped (none is in version 1).

**The typed refusals (#160).** `INTERNAL` is reserved for what the backend could not do for its own reasons; a refusal the caller can act on has a kind of its own, each a `BackendError` subtype that is never a `TransportFailure`: `NOT_FOUND` (a session, rule, topic, broker or partition that does not exist, including disarming a rule that is not armed), `ALREADY_EXISTS` (a rule id that is armed, a topic, a broker id, a session of another connection), `INVALID_ARGUMENT` (a rule or mutation that cannot be admitted, including removing the last broker), `RESOURCE_EXHAUSTED` (a bound of the backend), `CLOSED` (the session or its owner is closed). All of them mean nothing changed. They are additive within version 1, which is safe because both sides negotiate the version first and an old receiver fails closed (below). The gRPC status code stays what it was.

**Unresolved effect.** A mutating call (`ArmRule`, `DisarmRule`, `ExecuteMutation`) can fail without saying whether it took effect: a deadline, a broken connection or malformed detail after the request may have been sent, a backend's own `INTERNAL`, an error kind this side cannot read, or a backend that says so with `UNRESOLVED`. The Java adapter reports every such failure of a mutating call as `BackendError.Unresolved` (with the cause `TIMEOUT`, `TRANSPORT`, `BACKEND_REPORTED` or `UNRECOGNISED_ERROR_KIND`), never as a `Timeout` or `TransportFailure`, and never as "did not happen": the caller reconciles by the trace. A read never is `Unresolved`; a backend that reports `UNRESOLVED` for one broke the protocol. A backend that does not speak the protocol at all (`UNIMPLEMENTED`) applied nothing and stays a transport failure.

**Unknown kinds fail closed.** An error kind this side does not know, a number outside the enum or `KIND_UNSPECIFIED`, is `BackendError.Unrecognised` (a failure of unknown cause carrying the number), never `INTERNAL` and never a success; on a mutating call it is `Unresolved(UNRECOGNISED_ERROR_KIND)`. On the sending side every `BackendError` kind is mapped explicitly, a kind that is not mapped is sent marked with its class name instead of as a plain internal error, and a test over `BackendError`'s permitted subclasses fails the build when a kind has no mapping. The taxonomy table is in [java-remote-mapping.md](../design/java-remote-mapping.md).

### Observation

`Observe` is one call per subscription. The client opens it with a single `start` and then grants `credit` as its subscriber asks for events; it never half-closes and ends the stream by cancelling it. The first message from the backend is always `Subscribed`, sent once the subscription is registered with the backend's recorder and its position is fixed; the adapter calls `onSubscribe` only then, so an established live subscription has a fixed position (ADR-0006). Events follow in sequence order.

- **Gap detection is end to end.** `Subscribed.next_sequence` says where delivery starts (required for a replay from a position, and it must equal the position; optional for a live position, where the first event received is the baseline). The adapter checks every event against the sequence it expects. A skipped or repeated event breaks the protocol and fails the subscription with a `TransportFailure`; the event is never delivered.
- **Strict replay and loss.** An evicted position, or a subscriber that falls behind past retention, ends the stream with `OBSERVATION_LOST` and its two sequences. It fails that subscription only. A subscriber is always given its subscription before a failure.
- **Flow control is credit, per event and end to end.** Reactive-streams demand is accounted in the adapter and granted to the backend as credit, at most a window ahead of what has arrived (gRPC sums demand in an int, so it is never forwarded blindly). A backend takes an event from its recorder only against credit, so a subscriber that is slow, or has not asked for more, makes its own backend subscription lag (and, past retention, fail) instead of being buffered by the transport. Byte-based transport windows cannot give this guarantee for small events, and the in-process transport, which credits per message, hides that: this was found by running the contract suite against the real sidecar (ADR-0011). Credit is cumulative and saturates; a credit before the start, a second start, or a credit of zero is a protocol violation (`INVALID_ARGUMENT`). `Subscribed` needs no credit.
- **Close drains.** Closing a session lets each stream drain what it still needs and then complete. A normal completion after `Subscribed` is the backend's drain finishing. A connection that breaks is never a completion, and a stream that ends before `Subscribed` is a protocol violation.
- **Cancellation** of the Java subscription cancels the call, and the backend cancels its subscription.

### What version 1 does not carry

- **State inspection.** `StateQuery` and `StateSnapshot` are marker types with no content, so there is nothing to serialize. The adapter therefore never advertises `state.inspection`, whatever the backend says, answers a preflight that requires it as unsupported, and rejects the port with `CapabilityMissing`: a capability that cannot be exercised through the adapter is not advertised through it. State queries need their own types in the domain first, and then a protocol version.
- **Starting or stopping the backend process, port allocation, health checking and binary distribution.** Decided in [ADR-0008](0008-consumer-api-distribution-release.md) (#30), implemented under #31 (and the process side of #36). The adapter is given a connected `Channel` and owns neither.
- **Authentication and TLS.** The control plane is for a local sidecar on the loopback interface. A remote backend would need both before use.
- **Backend-initiated calls.** Everything is client-initiated.

### The adapter

`kestrel-adapters/grpc` (`studio.goodlabs.kafka.kestrel.adapters.grpc`) implements `ClusterBackend` and `ClusterSession` and their ports. Its public surface is `GrpcClusterBackend` and `GrpcBackendOptions` (call and start timeouts; clients introduce themselves for diagnostics); it exposes only application and JDK types and `io.grpc.Channel`. Everything else is in `.internal`, and the generated classes are in `.wire`. All domain-to-wire mapping lives in one class, `WireMapper`, in both directions, so a Java host of the protocol (the test server) and the adapter agree by construction and a round-trip test proves it. `close()` is idempotent: once the backend has confirmed a close, later calls do nothing; a close that failed is reported and can be retried (see Session ownership). `observations()` rejects a session without observation when subscribing, not later on the stream, as its contract requires.

### Build

The schema lives in `kestrel-protocol` as the single source of truth for Java and Go. Java classes are generated by Gradle in `kestrel-adapters:grpc` with `protoc` and `protoc-gen-grpc-java` fetched as pinned Maven artifacts (platform classifier chosen from the build machine, so the same build runs on a Windows workstation and on Linux CI); Go bindings are generated by Gradle into the git-ignored `internal/wire` of the sidecar with the same `protoc` and the Go plugins pinned in `go.mod` (ADR-0011). Nothing is installed locally, no generated source is checked in, and a clean checkout generates it. Versions (gRPC, protobuf, the Gradle plugin) are pinned in `gradle/libs.versions.toml`. Consumers of a published adapter need no `protoc`.

`go_package` in the schema is a proposal for #36 and is verified there.

### Enforcement

- ArchUnit: only `adapters.grpc..` may depend on `io.grpc`, protobuf or the generated types; the public classes in the adapter's root package (`GrpcClusterBackend`, `GrpcBackendOptions`) expose no generated type in a signature; `.internal` is public for the package split only and is not API.
- A dependency check resolves the runtime classpath of domain, application and scenarios on its own and fails if a transport library appears on it.
- The backend contract suite runs against the adapter talking to a hosted double: every guarantee of the ports has to survive the trip, with synchronous and asynchronous delivery, and the stub runs the mandatory contracts through it too.

## Alternatives considered

- **One bidirectional stream per session.** Fewer connections, but it couples every operation's failure and ordering to one stream, makes per-subscription loss ambiguous, and cancellation per operation awkward. Unary calls and one stream per subscription map one to one onto the ports.
- **JSON over HTTP or WebSocket.** No code generation, but no schema evolution, no flow control and a weaker contract for the Go side. ADR-0002 settled on gRPC.
- **Generated types in a `kestrel-protocol` Gradle module.** Separates the schema from the adapter, but the generated classes would then sit outside `adapters.grpc`, and the transport-isolation rule would need an exception. Compiling the schema inside the adapter keeps every transport type in one package tree.
- **Closed enums for Kafka API keys, error codes and capability ids.** Unknown values would be unrepresentable. Numbers and strings pass through.
- **The adapter trusting the backend's capability claims for ports it cannot exercise.** Rejected for state inspection above.

## Consequences

- A backend can run out of process, and the same contract suite applies to it as to an in-process one.
- The wire is a second place a vocabulary change must be reflected, but only in `WireMapper`, and unknown ids pass through it unchanged.
- Observation continuity is verified by the client as well as promised by the backend.
- The schema is verified against a Java host and against the Go sidecar, which the same contract suite runs against through the adapter (#36).

## Open questions

- Health checking and readiness of a launched sidecar (#30, #31, #36).
- Security of a non-loopback control plane.
- Whether `Subscribed.next_sequence` should be required for live subscriptions once the Go recorder is wired (it can always say it).
- Maximum message sizes for large partition lists in `RequestObserved`.
- A `BackendProvider` for the adapter (configuration of the target address) belongs with the process lifecycle in #30 and #31.
