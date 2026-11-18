# ADR-0017: The remote control API

**Status:** Proposed (#130, #131). It builds on ADR-0002 (Java core, Go sidecar), ADR-0008 (public surface and distribution), ADR-0010 (the backend control protocol, which this ADR does **not** reuse), ADR-0011 and ADR-0014 (session ownership, the registry, orphan prevention) and the proposed ADR-0016 (the resource model), which supplies the semantics it relies on and is itself not accepted. It changes no accepted contract; the amendments it needs are listed under "Changes it needs" and are not applied here.

**Implementation:** Planned. Nothing in this ADR is implemented. The design record and its reasoning are in `docs/design/remote-control-foundation.md`; this ADR keeps the decisions and states which of them are settled in principle and which still await design review.

**Acceptance versus verification.** The decision status and the implementation status are kept apart, as for every ADR here. Accepting the **design** (its invariants, state transitions and concurrency semantics) is a review decision and does not wait for an implementation; **verification** is the later point at which a host satisfies the accepted contract and AC-01 to AC-26 and the direct-usability contracts AC-DU1 to AC-DU3 pass against it. An ADR may be Accepted / Planned before any implementation exists; requiring the implementation to pass first would make the contract and its implementation depend on each other.

## Context

The out-of-process consumer API (#54) lets a test written in another language, first ORKA's Go harness, use the Java scenario engine and cluster handle. ORKA is the first consumer, not the shape of the API: the aim is **one Java-owned semantic engine, one versioned remote API and many independent consumers**. The backend wire (ADR-0010) is an infrastructure contract between the Java gRPC adapter and the Go sidecar; #54 forbids freezing it as the consumer contract. A consumer surface needs hosting, a transport, an authorisation model and a way to retry a mutation after a lost acknowledgment without applying it twice.

A first revision of this ADR made every consumer implement the host's admission machinery (streams, sequence numbers, epochs, stop-and-wait, reconciliation) and relied on a KESTREL-maintained Go client to hide it. That was a design error: if a Python, Rust or C# application needs a custom SDK to use KESTREL safely, the control API exposes too much internal machinery. The machinery is now **server-side**.

## Decisions settled in principle (reviewed)

### 1. Direct usability is a first-class criterion

**KESTREL's external control API must be safe and practical to consume directly through standard generated gRPC bindings, independently of the consumer's programming language. Client libraries may improve ergonomics but must not be required to implement correctness-critical protocol machinery.** The criterion is tested, not asserted: a consumer using only generated bindings, in **Go** and in **Python**, creates a session, arms a rule, awaits an event, reconciles a lost acknowledgment and closes its resources without writing a miniature transaction manager (AC-DU1 to AC-DU3). The Go and Python suites are **conformance tests, not architectural layers**: Java remains the only implementation language of KESTREL's domain, orchestration, scenario execution and remote host (Go remains the language of the kfake backend), and neither suite needs a KESTREL-specific SDK, scenario engine or business-logic layer. KESTREL has **two public API surfaces**: the direct Java API is tested in-process with JUnit 5 as the primary programming API, and the remote gRPC API by the Go and Python suites; **all three derive their expectations from the same behavioural contracts**, so Java and remote consumers cannot silently diverge.

### 2. Hosting

A Java host process, `kestrel-host`, owns a `BackendRegistry` (ADR-0014) and serves the remote API. Two modes: **child mode** (default), where the consumer launches the host and the host exits when its owner's standard input ends, within a bounded grace, as the sidecar already does (ADR-0011); and **shared mode**, run by an operator, to which clients attach by address and credential. Each start has a `hostInstanceId`. A JRE is a stated prerequisite. Descriptor inheritance and shutdown are verified on every supported platform.

### 3. Transport

**gRPC**, a new protocol in its own versioned namespace, **separate from `kestrel.control.v1`**. The protobuf schema is the authoritative wire specification, with standard protobuf evolution (additions are optional fields, new oneof members and enum values; numbers are never reused). Commands are unary, events and execution progress are server streams, failures use the standard error model with typed details, and credentials travel in the standard `authorization` metadata. An unsupported *requested* action is refused before any change; an unknown *received* event is ignorable. No HTTP gateway is built; resources and errors are kept gateway-ready.

### 4. Bindings, not a required client

KESTREL publishes **generated bindings** from the authoritative schema. For Go, the module carries **committed generated stubs** so a normal Go build needs no Gradle, Java or protobuf generation (a documented exception to the rule for the sidecar's `internal/wire`), with a check that they are current; a KESTREL release defines how host artifact, protocol version and bindings are coordinated, and a nested Go module uses subdirectory-prefixed tags that the release automation must support explicitly. Convenience libraries may follow but **none may carry correctness-critical machinery**. Conformance is tested against the Java host with plain generated bindings, independent of any helper, in Go and Python.

### 5. Authorisation

**Attachment-based** rights (ADR-0016): authority belongs to an attachment with an explicit permission set, expiry, revocation with a linearisation point and owner-only delegation, never to knowledge of an identifier. The v1 credential is an **opaque bearer secret presented in standard gRPC metadata**. The client chooses a high-entropy secret and sends only its **verifier** when it creates a session or attachment, so a lost response loses nothing; the host stores verifiers, hashes the presented secret and compares, and the verifier alone is never sufficient. A secret-keyed MAC is not used (it cannot be verified from a hash-only store); a verifier-based proof protocol is a possible later mechanism, not v1. A **read-only recovery secret** registered at creation lets a client read the terminal record after closure, independent of the close acknowledgment. The listener binds loopback by default and **refuses a non-loopback address unless TLS is configured**; a loopback listener is not private from other local users, so the credential still applies. **Principals are provisioned, never self-registered**: in child mode the launcher is the single implicit principal and supplies its credential verifier on the host's standard input at start; in shared mode the operator provisions principals (identity, verifier, quotas) in the host's configuration. Creating a session requires a provisioned principal's credential, and attachment secrets are session-scoped, conferring rights only within their session and never creating a principal or a session, so self-chosen secrets cannot evade quotas. Authenticated principals with grants may implement the same semantic model later.

## Retry-safety contract (validated against reference models; design review pending)

### 6. The public contract: an idempotency key and an operation status

Upholds the ADR-0016 invariant: a remote mutation is never re-executed as a retry when the host cannot establish that re-execution is safe.

- A mutation is `(session, idempotencyKey, request)`. The key identifies the **logical operation**; the client reuses the **same key and request** to retry. There are no streams, sequence numbers, epochs or negotiated contexts for a consumer to manage.
- The **same key and request** returns the recorded operation (its state if `pending` or `unresolved`, its result once settled) and **never executes twice**. The **same key with a different request** is refused. **`Operation.Get(key)`** returns the record at any time: a client reconciles a lost acknowledgment by asking.
- Outcomes are explicit: `succeeded`, `failed`, `pending` and **`unresolved`** (the backend could not say whether the effect happened). `unresolved` is never reported as success, and the consumer's obligation for it is documented rather than hidden.
- A command on a resource an unsettled operation holds is refused **`busy`** (a refusal creates no record; retry with the same key); one blocked by an `unresolved` operation is refused until it resolves.
- **Records are never evicted.** One record per key is kept for the life of the session and read-only afterwards (the terminal record), up to an advertised **per-session cap**; at the cap a **new** key is refused `resource-exhausted` while existing keys are still answered. This is what makes an unknown key genuinely new. Time-bounded retention is rejected: a retry of an evicted key would look new. **The numeric cap is not normative**: 4,096 per active session is a provisional benchmark, to be replaced by a value chosen from measurement (memory per record, expected mutation counts, concurrent sessions, behaviour at the cap); a smaller configured limit lets the acceptance suite run with caps of 1 and 2.
- **Termination is available at the cap.** A resource-creating operation reserves, at creation, the slot its own termination needs (a session its close, an execution its cancel), counted against the host's budget; termination does not consume a regular record and is not exempted from accounting. A termination whose target is already terminated returns the established state. **Lifecycle commands take part in request-identity validation**: a close or cancel reusing the key of an ordinary mutation is refused and terminates nothing. Previously admitted operations stay reconcilable. **Session creation** has a host-scoped contract: it requires a provisioned principal's credential and carries an idempotency key per principal, never evicted, under a per-principal cap that refuses rather than evicts. Because creation records are never evicted, that cap bounds the **total sessions a principal creates over the host's lifetime**; this lifetime limit is **accepted for v1**, advertised with the number consumed and refused explicitly (`resource-exhausted`, with the hint that it is per host lifetime), with host-issued creation epochs as the designed extension should real use hit it (an old request naming a retired epoch is refused, never executed). The numeric value (a provisional 10,000 per principal) is not normative.
- A client must retry with the **identical key and request**; resubmitting the same logical operation under a new key is a new command, and the host does not enforce cross-key uniqueness.
- **Request equality is semantic**: the host compares a canonical, versioned fingerprint it computes from the decoded request (fixed field order, normalised defaults, sorted maps), never serialised bytes, which differ across languages and library versions. **`Operation.Get` is scoped and authorised**: within its session by an attachment holding the permission to observe operations, through the retained recovery authority after the session ends, and by the principal for a creation key; any other caller gets the same refusal as for an unknown key.
- Recovery after a lost close acknowledgment uses the read-only recovery authority, not the revoked owner credential. After a host restart the session and its KESTREL-owned effects are gone; requests naming the previous instance are refused `host-restarted`, and the host never infers that an earlier operation did not happen (effects outside its ownership are unknown and the client's to inspect). No durable exactly-once guarantee is made; durable operation storage is a non-goal.

### 7. Server-side admission (internal, not part of the public contract)

- Deciding that a key is new and reserving it as `pending`, with its conflict-boundary locks, is **one atomic step before the backend is called**; a client deadline or cancellation never resets it.
- **Operation key, request and conflict boundary are distinct.** Different commands with different keys can conflict on one resource; a command touching several resources takes all its boundary locks atomically, or none (or a coarser boundary).
- An operation is **settled** only when its effect is definitively known. A timeout, a pending status query and an `unresolved` outcome are not settlement; an uncertain backend outcome keeps the boundary locked until authoritative inspection resolves it or the session ends.
- A refusal changes nothing. Ordering is linearised per conflict boundary; no global total order is promised.
- The earlier stream, sequence and epoch protocol (host-issued never-recycled streams, a settled-predecessor rule, fencing, retiring streams) was validated and remains an **internal alternative** should pipelined per-client ordering ever be needed. It is not the public API.

## Not decided here

Scenario definition, workload coordination and the portable assertion vocabulary (remote scenario execution); witness, topology and fault resource shapes (stages 2 and 3 of the plan); timing and cap parameters (lease, grace, retention, record cap); the numeric record cap and lifetime creation cap; the provisioning format for shared-mode principals; TLS certificate management beyond "required for non-loopback"; authenticated principals with grants; an HTTP gateway; durable logs.

## Changes it needs

None are made by this ADR.

- **ADR-0008:** the host as a published artifact (a verification entry in `kestrel-dist`), the generated bindings and their coordinated release and tags.
- **Architecture rules:** a second slice permitted to use gRPC and protobuf (the remote adapter) besides `adapters.grpc`, and the remote adapter's public package in `PublicApiBoundary`; protobuf stays out of the domain, application and scenarios.
- **ADR-0016:** accepted, or at least stable, before this ADR is accepted.
- **ADR-0011 and ADR-0014:** none to their contracts; the host reuses the registry and the orphan-prevention contract.

## Consequences

- Any language with gRPC support can use the control API correctly through generated bindings; there is one semantic engine and one wire contract, not a set of language-specific implementations of the protocol.
- The consumer's burden is an idempotency key and, for `unresolved`, a documented next step; the host carries the concurrency control.
- The retry-safety contract rests on one rule that is simple to verify, that a record is never evicted, and it is checked exhaustively over a bounded model, with deliberately flawed hosts caught (`kestrel-spikes/admission-model`, design record section 8A). It is then judged by host-level tests and the direct-usability suite. The models are experimental design spikes, not a second implementation of the protocol: their invariants and adversarial scenarios are to be translated into Java contract tests against the real admission implementation, and they create no ongoing Go dependency for the Java control plane.
- The cap on records per session is a real, advertised bound; hitting it refuses rather than weakens the guarantee.
- A host crash loses all KESTREL-owned state by design; the API says so.
- The ADR stays Proposed: acceptance of the settled decisions can precede acceptance of the retry-safety contract, and neither waits for an implementation.
