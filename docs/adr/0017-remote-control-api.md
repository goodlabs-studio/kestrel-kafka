# ADR-0017: The remote control API

**Status:** Proposed (#130, #131). It builds on ADR-0002 (Java core, Go sidecar), ADR-0008 (public surface and distribution), ADR-0010 (the backend control protocol, which this ADR does **not** reuse), ADR-0011 and ADR-0014 (session ownership, the registry, orphan prevention) and the proposed ADR-0016 (the resource model), which supplies the semantics it relies on and is itself not accepted. It changes no accepted contract; the amendments it needs are listed under "Changes it needs" and are not applied here.

**Implementation:** Planned. Nothing in this ADR is implemented. The design record and its reasoning are in `docs/design/remote-control-foundation.md`; this ADR keeps the decisions and states which of them are settled in principle and which still await adversarial validation.

## Context

The out-of-process consumer API (#54) lets a test written in another language, first ORKA's Go harness, use the Java scenario engine and cluster handle. The backend wire (ADR-0010) is an infrastructure contract between the Java gRPC adapter and the Go sidecar; #54 forbids freezing it as the consumer contract. A consumer surface needs hosting, a transport, an authorisation model and a way to retry a mutation after a lost acknowledgment without applying it twice.

## Decisions settled in principle (reviewed)

### 1. Hosting

A Java host process, `kestrel-host`, owns a `BackendRegistry` (ADR-0014) and serves the remote API. Two modes: **child mode** (default), where the consumer launches the host and the host exits when its owner's standard input ends, within a bounded grace, as the sidecar already does (ADR-0011); and **shared mode**, a host run by an operator, to which clients attach by address and credential. Each start has a `hostInstanceId`. A JRE is a stated prerequisite. Descriptor inheritance and shutdown are verified on every supported platform.

### 2. Transport

**gRPC**, with a new protocol in its own versioned namespace, **separate from `kestrel.control.v1`**. The protobuf schema is the authoritative wire specification. Commands are unary, events and execution progress are server streams, failures use the standard error model with typed details. No HTTP gateway is built; resources and errors are kept gateway-ready so one could be added without changing domain semantics.

A successful handshake establishes a **negotiated context that every later RPC presents and the host enforces**; an RPC outside a valid context is refused.

### 3. Client

A thin **Go client in the KESTREL repository** (`kestrel-clients/go`), a transport adapter for authentication, operation sequences, retries, reconciliation and event resumption. The Go module is consumable with no Gradle, Java or protobuf generation in a normal Go build, so its generated stubs are committed (a documented exception to the rule for the sidecar's `internal/wire`) with a check that they are current. A KESTREL release defines how host artifact, protocol version and Go module version are coordinated; a nested Go module uses subdirectory-prefixed tags and the release automation needs explicit support for it. **Protocol conformance is verified independently of the client**: against the Java host through a raw or generated stub, and separately for the Go client.

### 4. Authorisation

**Attachment-based** rights (ADR-0016): authority belongs to an attachment with an explicit permission set, expiry, revocation with a linearisation point, and owner-only delegation, never to knowledge of an identifier. The credential mechanism is a **client-generated high-entropy secret** whose **verifier** is stored by the host; every authenticated call presents the secret (or a MAC keyed with it), and a registration is pending until a call proves possession, so knowing the verifier alone is never sufficient. Recovery authority for terminal records is registered **before** closure and permits no mutation. The control listener binds loopback by default and **refuses a non-loopback address unless TLS is configured**; a loopback listener is not private from other local processes, so the credential still applies. Bearer credentials are the initial mechanism; authenticated principals with grants may implement the same semantic model later.

## Proposed contract, pending adversarial validation

### 5. Operation admission and retry safety

Upholds the ADR-0016 invariant: a remote mutation is never re-executed as a retry when the host cannot establish that re-execution is safe. **This contract is not normative until the adversarial contracts AC-01 to AC-21 in the design record pass against the host.** In outline:

- A mutation carries `{streamId, epoch, sequence, operationId, hostInstanceId}` and an intent fingerprint. A client owns one or more **streams**; each stream has **one mutation in flight** (stop-and-wait, no pipelining initially), and concurrency uses more streams.
- The host holds O(1) state per stream: the epoch, the highest sequence and the last operation record.
- Admission is one **atomic** step. A new sequence is **reserved as pending before the backend is called**; duplicates observe the pending operation; a client deadline or RPC cancellation never resets it.
- Sequence *n+1* implicitly acknowledges *n*. A retry of the unacknowledged operation returns its recorded result; a conflicting intent, an acknowledged sequence, a gap, a stale epoch and an ended stream are each **refused**, never re-executed.
- **Fencing protects admission, not running effects.** Re-registration preserves a pending operation; the new epoch may not admit another mutation on that stream until its disposition is established.
- Streams have an explicit expiry and a terminal state; later submissions on their identity are refused without re-executing history.
- A command for a previous `hostInstanceId` is refused. The host distinguishes **loss of KESTREL-owned state** from **unknown external effects** and never infers that an earlier operation did not happen.
- Ordering is linearised at the relevant resource or conflict boundary; no global total order is promised. Responses name the **ordering domain** of any position they carry (host command revision, backend observation frontier, witness frontier); they never claim an unnamed "position of effect".
- No durable exactly-once guarantee is made; durable operation storage is a non-goal.

## Not decided here

Scenario definition, workload coordination and the portable assertion vocabulary (remote scenario execution); witness, topology and fault resource shapes (stages 2 and 3 of the plan); timing parameters (lease, grace, retention); TLS certificate management beyond "required for non-loopback"; authenticated principals with grants; HTTP gateway; durable logs.

## Changes it needs

None are made by this ADR.

- **ADR-0008:** the host as a published artifact (a verification entry in `kestrel-dist`), the Go module and its coordinated release and tags.
- **Architecture rules:** a second slice permitted to use gRPC and protobuf (the remote adapter) besides `adapters.grpc`, and the remote adapter's public package in `PublicApiBoundary`; protobuf stays out of the domain, application and scenarios.
- **ADR-0016:** accepted, or at least stable, before this ADR is accepted.
- **ADR-0011 and ADR-0014:** none to their contracts; the host reuses the registry and the orphan-prevention contract.

## Consequences

- Java and Go consumers share one semantic contract, tested once against the host, with a client that does not reimplement retry and reconciliation logic.
- The admission contract is simple enough to verify exhaustively (O(1) per stream, no eviction of unacknowledged results) and is judged by tests that can falsify it.
- Concurrency across clients needs no coordination; concurrency within a client uses more streams.
- A host crash loses all KESTREL-owned state by design; the API says so and does not pretend otherwise.
- The ADR stays Proposed: acceptance of the settled decisions can precede acceptance of section 5.
