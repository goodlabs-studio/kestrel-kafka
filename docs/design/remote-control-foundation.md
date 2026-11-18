# KESTREL remote-control foundation: a design proposal (#130, #131)

**Status:** design proposal, **revised after two architectural reviews and validated against an executable reference model** (section 8A) (#130 operation admission, #131 transport, hosting and authorisation, taken together as one objective). Reviewed decisions: gRPC, a Go client owned by KESTREL, and per-stream stop-and-wait (approved in principle, with the admission and recovery contracts below tightened). **Design only: no code, no accepted contract.** It builds on the provisional design baseline (`api-audit-and-principles.md`, `api-workflows.md`, `api-resource-model.md`, `api-journeys.md`, `api-validation.md`, draft PR #128) and on the proposed ADR-0016 (draft PR #129), neither of which is accepted. Every recommendation below is a recommendation, with the alternatives it beats and what would change it. Interface shapes are illustrative.

**Objective.** Resolve admission and retry safety, hosting, authorisation and transport **together**, evaluate the alternatives against W1-W19, define adversarial BDD acceptance contracts, and recommend one coherent architecture.

## 1. Recommendation in one page

| Question | Recommendation | Confidence | What would change it |
|---|---|---|---|
| **Hosting** | A **Java host process** (`kestrel-host`) that owns a `BackendRegistry` and serves the remote API. The consumer **launches it as a child** (default, with owner-death detection by stdin EOF, as the sidecar already does) or connects to a **shared, externally run** host | High | A requirement for a non-JVM host (none exists: ADR-0002) |
| **Transport** | **gRPC** (HTTP/2) with a **new, versioned remote protocol** (`kestrel.remote.v1`), separate from the backend wire. Unary calls for commands; server streams for events and execution progress; the standard rich error model with typed details | Medium-high | A mandatory browser or curl-only consumer; a Go-client cost that proves unacceptable |
| **Authorisation** | **Attachment-based** rights with **client-generated high-entropy secrets**; the host stores only a verifier (hash). Rights are permission sets; owner delegates and revokes. Loopback-only listener by default; non-loopback requires TLS | Medium-high | A need for centralised identity (shared CI host used by many teams) |
| **Admission and retry safety** | **Per-stream stop-and-wait with host-issued, never-recycled stream identities, implicit acknowledgment, fencing epochs and a settled-predecessor rule.** A mutation carries `(stream, epoch, sequence, operationId)`; one mutation is in flight per stream and the successor is admitted only after the predecessor has **definitively settled**; an uncertain effect keeps its conflict boundary locked until resolved; a retry of an acknowledged operation is **refused**, never re-executed | Medium-high; **checked against a reference model** (8A) | A counterexample from the model or from the host-level contracts; a need for pipelined mutations |
| **Recovery after loss** | Client-chosen recovery verifier at registration; bounded terminal records; reconcile queries by stream | High | n/a |
| **Placement** | New driving adapter module for the remote protocol (gRPC permitted there by an amended architecture rule), a `kestrel-host` launcher, the proto published for client generation, and a **small Go client library** in the KESTREL repository with a conformance suite | Medium | ORKA prefers to own its client |

**Reviewed.** gRPC versus HTTP/JSON and the location of the Go client are decided in principle (gRPC; the client lives in KESTREL). Stop-and-wait with multiple streams and no pipelining is approved in principle; its **admission and fencing contract is not yet normative** and is judged by the adversarial contracts (section 8), strengthened by the review (atomic reservation, fencing versus already-running effects, stream expiry, restart and external effects, ordering domain).

## 2. Constraints the architecture must satisfy

Derived from W1-W19, R1-R19 and the ADR-0016 invariants. Each is checkable.

| # | Constraint | Source |
|---|---|---|
| C1 | Stable resource identities; session id never confers authority | ADR-0016 s3, s6; W10 |
| C2 | Concurrent clients with different rights on one session | W10 |
| C3 | Commands are asynchronous-capable and cancellable; racing commands are linearised **at the relevant resource or conflict boundary** (a global total order is not promised) and give already-established results | W2, W8; R3, R16 |
| C4 | Observation replay and resume from a position; loss is reported, never repaired | W4, W5; ADR-0006 |
| C5 | **Retry safety:** a mutation is never re-executed as a retry when re-execution cannot be shown safe; guarantees are bounded and explicit | ADR-0016 s8; W11 |
| C6 | Connection, attachment and session have independent lifetimes; a recoverable disconnect does not destroy a session | ADR-0016 s4; W11, W14 |
| C7 | Recovery authority independent of the close acknowledgment; bounded terminal records | W11; J3 |
| C8 | Typed, distinguishable failures survive the projection; `indeterminate` exists only on the client | ADR-0016 s5; R8, R15 |
| C9 | Version handshake before commands; unknown *action requested* refused before any change; unknown *event received* handled by an explicit client policy | W13 |
| C10 | Local owner death is detected; no orphan processes | W8, W10; ADR-0014 |
| C11 | Bounded resources: clients, streams, subscriptions, message sizes, retention | principle 9 |
| C12 | Secrets are not recoverable from host state or logs | security |
| C13 | The host is infrastructure for tests: simple to launch from a Go test, no external services | ORKA integration (#118) |
| C14 | Evidence and outcomes are identical to those of the in-process surface; the host owns scenario semantics | principle 1; R15, R18 |

## 3. Hosting

**Recommended: `kestrel-host`, a Java process serving the remote API over a `BackendRegistry`.**

- **One process, many sessions.** The host owns the registry (ADR-0014): it launches and owns kfake sidecars, shares them across sessions, and closes everything last-in first on shutdown.
- **Launch modes.**
  1. **Child mode (default).** The consumer starts `java -jar kestrel-host.jar --listen 127.0.0.1:0 --exit-on-stdin-eof`, reads a `listening <addr> <hostInstanceId>` ready line and connects. The host exits when its owner's stdin ends, within a bounded grace. This is exactly the sidecar's proven lifecycle contract (ADR-0014, ADR-0011), applied one level up; a killed owner leaves no orphan host, and the host's own shutdown stops its sidecars.
     *Verification note:* an accidentally inherited stdin handle can prevent EOF detection; descriptor inheritance and shutdown must be tested on every supported platform (the spike ran on Windows/amd64, which CI does not exercise).
  2. **Shared mode.** A long-lived host started by an operator (for example a CI job); clients attach by address and credential. Process lifetime is the operator's; session lifetimes follow the attachment and lease rules.
- **Why not embed in the consumer?** The consumer is Go; the orchestration engine is Java (ADR-0002). **Why not a sidecar for the host?** It is the host.
- **Host instance identity.** Each start generates a `hostInstanceId`, reported in the ready line and in the handshake. Commands carry it; a command for a previous instance is refused (`host-restarted`), which closes the restart ambiguity (section 6).
- **Prerequisite.** A JRE (stated in #122); the host is a published artifact consumed pinned by checksum, like the sidecar. Nothing is published by this design.

## 4. Transport

### 4.1 Options evaluated

| Criterion | gRPC (new `kestrel.remote.v1`) | HTTP/JSON + SSE | stdio line protocol (as the #118 spike) | Reuse backend wire v1 |
|---|---|---|---|---|
| Concurrent operations (C2, C3) | native (HTTP/2 multiplexing) | native (HTTP/1.1 limits; HTTP/2 possible) | **no** (one stream, ad hoc framing) | native |
| Server-streamed events with positions and flow control (C4) | native streams with flow control; resume by position field | SSE: no flow control, resume by `Last-Event-ID`, chunk limits | ad hoc | native, but credit protocol is Java-shaped |
| Typed errors surviving the projection (C8) | rich error model with typed details; status codes | HTTP status + problem JSON by convention | ad hoc | `ControlError` kinds mirror `BackendError`, too coarse (#134) |
| Typed schema and versioning (C9) | protobuf, additive evolution, unknown-field preservation | JSON Schema by convention | none | protobuf |
| Go client cost (C13) | **generated**, idiomatic | hand-written or OpenAPI-generated | trivial | generated |
| Browser/curl access | needs gRPC-web or a tool (`grpcurl`) | native | n/a | n/a |
| Java host cost | existing gRPC toolchain and pins in the repository | new HTTP server stack | trivial | existing |
| Leaks backend internals | no (new protocol) | no | no | **yes**: freezes the backend wire as the consumer contract, which #54 forbids |
| Security options | TLS and mTLS standard | TLS standard | none | n/a |

**Recommendation: gRPC with a new protocol.** It meets C2-C4, C8-C9 and C13 without invention, reuses the toolchain already pinned for the backend wire (gRPC 1.68.1 and protoc from Maven Central), and keeps the consumer protocol free of backend internals. The backend wire stays an infrastructure contract.

**Flip conditions:** a requirement that consumers be reachable from a browser or plain `curl` (HTTP/JSON with SSE then wins), or evidence that the Go client generated from protobuf is a poor fit for ORKA.

### 4.2 Protocol shape (illustrative, not signatures)

- **Services:** `Session` (register, open/close, attach, revoke, mutate, rule and hold commands), `Events` (server stream, position-based), `Execution` (submit, status, cancel, progress stream, workload signals; slice 4b), `Recovery` (read terminal records and reconcile).
- **Every mutation** carries `{streamId, epoch, sequence, operationId, hostInstanceId}` and the resource ids it affects. Every response carries the **established result** and, **named by ordering domain**, any of: a **host command revision** (the order in which the host admitted and settled commands on the affected resource), a **backend observation frontier** (a trace position, where observation is negotiated) and, only when a witness was taken, its **witness frontier and consistency guarantee**. These are different things and are never conflated (ADR-0016 evidence layering); a response never claims "the position at which the effect occurred" without naming the domain.
- **Reads** (events, status, topology, witnesses) carry no sequence and are naturally repeatable.
- **Errors:** the standard status model with a typed detail: `{kind, resource, retryable?, safeToRetry?, reconcileHint}` where `kind` is one of `unsupported, inapplicable, invalid-argument, not-found, already-exists, conflict, forbidden, unauthenticated, revoked, expired, fenced, gap, stale-sequence, retry-unsafe, host-restarted, closed, timeout, cancelled, observation-lost, resource-exhausted, infrastructure`. The set preserves the kinds of ADR-0016 s5 and answers the error collapse of #134 for this surface.
- **Versioning and negotiated context:** the proto package is the major version, separate from `kestrel.control.v1`; additions are optional fields, new oneof members and new enum values (never reused numbers). A `Hello` exchange negotiates a protocol integer range and the capability vocabulary and establishes a **negotiated context** that **every later RPC must present and the host enforces**: an RPC outside a valid negotiated context is refused `unnegotiated`. Documenting "call `Hello` first" is not enough when RPCs arrive independently. The protobuf schema is the authoritative wire specification; resources and errors are designed so that an HTTP gateway could be added later **without changing the domain semantics** (none is built now).
- **Unknown values (C9).** *Received:* every event carries a typed payload plus a `type` string; a client library surfaces an unrecognised payload as `Unknown{type, raw}` and **does not fail the subscription**. *Requested:* a newer client asking for an action or phase the host lacks gets `unsupported` naming it, **before any state change**.
- **Limits (C11):** maximum message size, maximum events per stream response, maximum concurrent subscriptions per attachment, maximum registered clients, maximum streams per client; all reported in the `Hello` response so clients can adapt.

## 5. Authorisation

### 5.1 Options

| Option | How | Strengths | Weaknesses |
|---|---|---|---|
| **A. Bearer attachment credentials** | A secret authorises one attachment (a revocable principal-session association) with a permission set | Simple, no identity infrastructure, matches the loopback test-host reality, easy from Go | A leaked secret is usable until revoked; needs careful storage and transport |
| **B. Authenticated principals with grants** | Identity (for example mTLS certificates) holds grants on sessions | Stronger identity, central management | Needs certificate issuance and rotation: heavy for a test host; the shared-CI case may need it later |
| **C. Connection-bound ownership** | The backend wire's model | Trivial | **Rejected:** conflicts with C6 and W11 (reconnect must resume) |

**Recommendation: A, designed so that B can implement the same semantic model later.** The permission model is independent of the mechanism: a principal (A's secret holder, B's certificate) holds an attachment with rights.

### 5.2 Design

- **Client-generated secrets; bearer presentation in v1.** The client generates a high-entropy secret (at least 128 bits) and sends only a **verifier** (a cryptographic hash of it) at registration, session creation or attachment creation. The host stores the verifier, never the secret. **In v1 every authenticated call presents the secret itself as a bearer credential**, and the host hashes it and compares with the stored verifier; the verifier alone is never sufficient to act as the credential holder, and a registration stays **pending until a call presents the secret**. A secret-keyed MAC is **not** used: a MAC keyed by the secret cannot be verified from a hash-only store. A true verifier-based proof protocol (for example a challenge-response scheme designed for hash-only storage) is a possible later mechanism and is **not part of v1**. Bearer presentation relies on the transport: loopback is not private from other local processes, so the secret must be treated as sensitive, and a non-loopback listener requires TLS (replay and interception are otherwise possible). A lost creation response loses nothing, because the client holds its own secret: retrying the idempotent creation yields the same resource. The same mechanism supplies **recovery authority independent of the close acknowledgment**: a **recovery** secret registered *before* closure lets the client read the terminal record afterwards (C7), with no mutation rights.
- **Permissions** (explicit matrix; roles are conveniences): observe events; read witnesses; change topology; manage rules; release holds; coordinate workloads; cancel executions; manage attachments. Reporting workload observations is an **execution-scoped** permission. **Only the owner delegates and revokes**; delegation never exceeds the delegator's rights.
- **Revocation** has a linearisation point in the host's order (AC-12). Commands committed before it stay effective; later commands are refused; active subscriptions end with a typed `revoked` event.
- **Lease and expiry.** An attachment has an expiry that any authenticated call renews (plus an explicit keepalive). **Owner-attachment expiry closes the session** (ownership loss); observer or operator expiry removes only that attachment. A recoverable disconnect never expires an attachment before its lease runs out (C6).
- **No existence oracle.** A caller without authority receives the same refusal for an unknown session and a forbidden one.
- **Listener security.** The control listener binds loopback by default; **non-loopback is refused unless TLS is configured**, consistent with ADR-0010 and ADR-0014. **A loopback listener is not private from other local processes or users**: the bearer credential still matters in loopback mode. The Kafka data plane is separate and unaffected (container reachability of the broker is the endpoint model, W12).
- **Secrets hygiene (C12).** Verifiers only; secrets never logged; request logging redacts credentials; metadata header for presentation.

## 6. Admission and retry safety (the heart of #130)

### 6.1 The invariant (ADR-0016 s8)

*A remote mutation is never re-executed as a retry when the host cannot establish that re-execution is safe; deduplication guarantees are bounded and explicit; once unavailable, the host refuses the retry or reports an indeterminate result.* No durable exactly-once claim.

### 6.2 Mechanisms compared

| Mechanism | Idea | Concurrent clients | Out-of-order | Eviction | Reconnect and epochs | Complexity |
|---|---|---|---|---|---|---|
| **A. Per-principal sequence + low-water mark** (the earlier candidate) | One monotonic sequence per principal; a watermark says what may have been evicted | **Hard:** clients sharing a principal must coordinate sequences | needs gap handling | watermark invariant is delicate under quotas | needs an epoch anyway | high |
| **B. Server-issued admission tokens** | Client asks for a token per mutation, then submits it | solved (tokens are unique) | n/a | tokens expire; "consumed but record lost" is again unsafe | token state is per host | extra round trip on every mutation |
| **C. Per-stream stop-and-wait, implicit ack, fencing epoch** (recommended) | Each stream has one mutation in flight; sequence *n+1* acknowledges *n*; host keeps the last result per stream; epochs fence stale writers | solved: each client has its own stream; no coordination | **cannot occur** within a stream except by retry (gap is refused) | **O(1) per stream, never evicts an unacknowledged result** | epoch bump on declared state loss; zombies are fenced | **low** |
| **D. Client-declared validity window** | Each command declares "valid until T" | solved | n/a | tied to clock agreement | unsafe on skew | low but clock-dependent |
| **E. Durable operation log** | Persist records | solved | solved | solved | survives restart | highest; not needed: sessions die with the host (see 6.4) |

### 6.3 Recommended mechanism (C), precisely

- **Identities.** A *client* registers with a `clientId` and a verifier (host scope, per host instance). **Streams are issued by the host** at an explicit registration step: a stream identity is `(hostInstanceId, counter)` with a **monotonically increasing counter that is never recycled**. An identifier the host did not issue is **never turned into a stream because a client names it**; the host classifies a stream identity by arithmetic alone: a counter at or above the next counter is `unknown-stream`; one below it that is not live is `stream-ended`. **No tombstone storage is needed** and expiring bookkeeping cannot resurrect a retired identity. A client may own several streams (independent mutation lanes: a second stream gives W8's concurrency). A stream has an **epoch**, starting at 1.
- **A mutation** is `{streamId, epoch, sequence, operationId, intent}`, where `intent` is a fingerprint of the command's arguments, and `sequence` is the next integer for the stream.
- **Host state per stream (O(1)):** current epoch; a `retiring` flag; the **last operation record** `{sequence, operationId, intent fingerprint, state, result}`, where *state* is `pending`, `settled-ok`, `settled-error` or `unresolved`. Plus, per host: the next stream counter and one **conflict-boundary lock** per resource boundary that has an unsettled operation. **Settled** means the operation's effect is **definitively known**. **An RPC timeout is not settlement, a reconciliation answer that merely reports the operation pending is not settlement, and `unresolved` is not settlement.**
- **Admission rules**, in order, for a command at epoch *e*, sequence *s*, intent *i*, carrying a `hostInstanceId`:
  0. **`hostInstanceId` is not the current instance:** refuse `host-restarted`.
  1. **Unknown or ended stream:** refuse `unknown-stream` or `stream-ended` (by counter arithmetic, never creating a stream).
  2. **`e` below the stream's epoch:** refuse `fenced`; **`e` above it:** refuse `bad-epoch`.
  3. **`s` = last, same `operationId` and intent:** a retry of the **unacknowledged** operation: return the recorded state (`in-progress` while `pending` or `unresolved`, the result once settled); never re-execute. **Different intent or operation id:** refuse `sequence-conflict`.
  4. **`s` < last:** the operation was acknowledged by a later one: refuse `stale-sequence` (the host cannot establish whether it ran; **never re-executed**). **`s` > last+1:** refuse `gap`; nothing is executed.
  5. **`s` = last+1, and the stream is `retiring`:** refuse `stream-ended`.
  6. **`s` = last+1, and the stream's last operation is not settled** (`pending` or `unresolved`, **in any epoch**): refuse `predecessor-unsettled`; nothing is executed. This is the rule the first design lacked: admitting *n+1* whenever it was `last+1` allowed two in-flight mutations on one stream.
  7. **`s` = last+1, and any conflict boundary the command touches is locked by another stream's unsettled operation:** refuse `busy` (nothing executes and **no state changes**; the client retries later). **Operation identity, intent fingerprint and conflict boundary are three different things:** two commands with different arguments and different operation identities can act on the same resource (deleting a topic and expanding its partitions) and must conflict; a command can touch several resources, in which case it takes **all of its boundary locks atomically, or none**, in the step that reserves it (a coarser session-level boundary is an acceptable implementation of the same rule).
  8. **Otherwise:** first execution. In the **same atomic step** reserve sequence *s* as `pending` and take the boundary lock, **before** the backend is called; the previous (settled) record is thereby acknowledged and discarded.
- **Backend outcomes.** The backend ends an operation as *applied*, *definitively not applied*, or **uncertain** (it may or may not have taken effect, or may still take effect). Applied and definitively-not-applied **settle** the operation and release the boundary lock. **Uncertain does not settle it and does not release the lock**: the operation becomes `unresolved` and the boundary stays locked until it is resolved by **authoritative inspection of the resource**, or the owning session ends (which destroys the KESTREL-owned effects). The host never reports an `unresolved` operation as success, and never releases a boundary on an uncertain error.
- **Client obligation.** A client advances to sequence *n+1* only after it holds a **definitive** result of *n*, either from the response or from a `reconcile` read of the stream's last record. A `reconcile` answer of `pending` or `unresolved` is **not** a result: the client waits, or resolves the effect by inspecting the resource, and the host refuses *n+1* meanwhile. A client that wants to abandon an unanswered *n* therefore reconciles first; the record is never lost to the act of reading it. **Retry safety depends on preserving the original stream and sequence.** The host deduplicates by `(stream, sequence)` and checks the operation identity and intent for a retry of that sequence; it does **not** enforce global uniqueness of operation identities. Resubmitting the same logical operation through a new stream, a new sequence or a new operation identity is a **new command** to the host and is the client's responsibility to avoid: a client must retry an operation with the identical stream, sequence, operation identity and intent, never through a new identity.
- **Atomic admission.** The decision across rules 0 to 8 and the reservation of a new sequence are **one atomic step**. When a command is first seen (rule 8), the host **reserves sequence *s* as `pending` before it calls the backend**; two concurrent copies of *s* cannot both observe `last = s-1`, because the second finds the pending record and takes rule 3 (a retry of the recorded operation). The pending record is created before, and survives, any RPC cancellation or client deadline while the host is alive: **a client deadline never resets or discards an operation's admission state**; the operation continues to a recorded result.
- **Why the invariant holds.** A command is executed only in rule 8 (first sight of a new sequence number, after atomic reservation). Every other path returns the recorded result or a refusal. Eviction only ever discards a record the client has implicitly acknowledged by sending the next sequence, so **no retry of an unacknowledged operation can find its record gone**. A client that retries an acknowledged operation is violating the protocol and is refused, which is the safe answer.
- **Epoch and reconnect.** After a client loses its sequence state (crash, restart), it **re-registers the stream with a new epoch**; the host bumps the epoch and returns the **prior epoch's last record** via a `reconcile` read, so the client learns whether its last command executed. **Fencing protects *admission*, not an operation already admitted or running.** Re-registration **preserves any pending operation** of the stream: the new epoch may not admit a further mutation on that stream until the pending operation has **definitively settled** (a `reconcile` answer of `pending` or `unresolved` does not count), so an old operation cannot change backend state after a newer one has been admitted. Late submissions of the old epoch are fenced.
- **Stream retirement.** A stream ends on deregistration, expiry of its registration or host shutdown. **A stream with an unsettled operation does not end:** it becomes `retiring`, keeps its record and its boundary lock, admits nothing further, and ends when the operation settles. An expired attachment therefore **cannot erase** the record of a mutation that may still affect the backend. Once ended, the identity is classified by counter arithmetic (`stream-ended`) and **no historical command is ever re-executed**; whether the last command ran is established by `reconcile` before the end or by inspecting cluster state afterwards.
- **Host restart.** The **KESTREL-owned** state (sessions, streams, records) dies with the host (6.4). Commands carry the `hostInstanceId`; one for a previous instance is refused `host-restarted`, and the client re-establishes the world explicitly. The refusal says what is known (*KESTREL-owned effects ended with the previous instance*) and what is **not** (effects on anything outside KESTREL's ownership are unknown); the host **never infers that an earlier operation did not happen**.
- **Session and execution creation** are mutations on the client's streams (host scope), so they have the same protection; their *resources* are additionally idempotent by caller-chosen id and fingerprint.
- **Reads** are not mutations: no sequence, repeatable at will.
- **Pipelining.** One mutation in flight per stream is deliberate: mutations are infrequent and heavy. A client needing concurrency opens more streams.

### 6.4 Why durability is not needed (and what it does not cover)

A launched backend's sessions die with the host (ADR-0011, ADR-0014). After a host restart, the effects of a lost-acknowledgment mutation **on KESTREL-owned state** are gone with the session it acted on, and the client is told so (`host-restarted`, `session-ended`). The ambiguity that remains **while the host is alive and the connection fails** is resolved completely by the O(1) per-stream records.

Two things are **not** claimed. (1) A new host **cannot prove** that effects outside what it owned disappeared: a persistent or external backend (the `address` option), a topic or data on an external cluster, or the consumer's own state may still carry the effect. The host therefore distinguishes *loss of KESTREL-owned state* from *unknown external effects*, never infers that an earlier operation did not happen, and leaves reconciliation to the client through state inspection. (2) Durable operation storage remains an explicit non-goal.

### 6.5 Terminal and recovery records

- A closed or reclaimed session leaves a **terminal record** keyed by session id, with the **close operation's result**, the stream records that were current, and the final state.
- Reading it needs the **recovery verifier** registered before closure. The record's retention and the verifier's expiry are one parameter (default bounded, reported in `Hello`).
- After expiry: `history-unavailable`, distinct from a confirmed failure.
- **Close is recovered through this path, not by retrying with the revoked owner attachment.** A successful close revokes the owner attachment, so a lost close acknowledgment is resolved by the **read-only recovery authority registered before closure** (AC-09).

## 7. Resource lifecycle and bounds

- **Lifetimes.** Connection: transient. Client registration: lives until it ends, expires or the host stops. Attachment: lease-based. Session: owned by its owner attachment; ends on explicit close, owner expiry or authoritative owner death (child mode stdin EOF).
- **Bounds** (C11), all reported in `Hello` and refused with `resource-exhausted` when reached, never by evicting unacknowledged state: registered clients; streams per client; attachments per session; subscriptions per attachment; message sizes; event batch sizes; terminal-record count and retention.
- **Cancellation.** A command is cancelled by a separate cancel command on another stream (or a gRPC deadline for reads); it never aborts a mutation mid-flight silently.
- **Backpressure.** An event subscription that falls behind retention ends with `observation-lost` carrying both positions (ADR-0006); a slow consumer never blocks mutations.

## 8. Adversarial BDD acceptance contracts

These are the executable contracts #130 asks for. Each is a Given/When/Then to be written as a test against the host before the mechanism is implemented. They exercise the recommendation and would also *falsify* it; a contract that cannot be satisfied is a reason to change the design, not the contract.

| ID | Given / When / Then |
|---|---|
| AC-01 | Given a stream, when a mutation (add a broker) executes and its acknowledgment is lost, then retrying the same `(stream, epoch, sequence, operationId)` returns the recorded result and **exactly one broker was added**. **Also:** (a) two concurrent copies of the same sequence yield exactly one execution (atomic reservation); (b) the client cancels the RPC or its deadline expires mid-execution, and the pending operation still completes to a recorded result that a retry returns; (c) **while sequence *n* is pending, sequence *n+1* is refused `predecessor-unsettled` and nothing executes, in any epoch**; (d) when the backend returns an **uncertain** error, the operation is `unresolved`, its boundary stays locked, a conflicting command on that boundary is refused `busy`, and *n+1* is refused until the effect is established by inspection |
| AC-02 | when the same `(stream, sequence)` arrives with a different intent, then it is refused `sequence-conflict` and nothing executes |
| AC-03 | when a client sends sequence *n+1* and then retries *n*, then *n* is refused `stale-sequence` and is **never re-executed**, even if its effect is unknown to the client |
| AC-04 | Given two clients mutating on separate streams concurrently, then mutations touching the **same resource or conflict boundary** are linearised and each caller receives its established result, while independent operations need **no global total order** and neither client coordinates with the other |
| AC-05 | Given a client that reconnects with a new epoch, when a delayed command of the old epoch arrives, then it is **fenced** and changes nothing. **Also:** if an old-epoch operation was already admitted and is still running, the new epoch is **refused further mutations on that stream until that operation's disposition is established**, so the old operation cannot change backend state after a newer one |
| AC-06 | Given a client that crashed and lost its sequence state, when it re-registers the stream, then `reconcile` returns the prior epoch's last record (including a still-pending operation) so it can tell whether its last command ran; a removed stream refuses its identity as `stream-ended` or `unknown-stream` and **re-executes nothing** |
| AC-07 | when sequence *n+2* arrives and *n+1* was never seen, then it is refused `gap` and nothing executes |
| AC-08 | Given the registered-client and stream quotas are reached, then a new registration is refused `resource-exhausted`, **no unacknowledged or unsettled record is evicted**, and a stream with an unsettled operation is **never retired or displaced to make room** (it becomes `retiring`) |
| AC-09 | Given a session close whose acknowledgment is lost, then the owner attachment is revoked by the close, the client **does not** retry with it, and the outcome is recovered through the **read-only recovery authority registered before closure**, which returns the close operation's recorded result and the terminal record; after the recovery authority expires, `history-unavailable` is returned, never a guess |
| AC-10 | Given a session creation whose response is lost, then retrying returns the same session and the client's own secret still authorises it |
| AC-11 | Given a host restart between attempts, then a command bearing the previous `hostInstanceId` is refused `host-restarted`, no resource from the previous instance is reported live, and the refusal distinguishes *KESTREL-owned effects ended* from *effects outside KESTREL's ownership unknown* (against an external backend the host **never infers** the earlier operation did not happen) |
| AC-12 | Given a revocation at host position *L*, then a command committed before *L* remains effective, a command after is refused `revoked`, and the revoked client's subscription ends with a typed `revoked` event at *L* |
| AC-13 | Given a caller that only knows a session id, then every command and read is refused identically for unknown and forbidden sessions, with no state change and no existence signal |
| AC-14 | Given an owner whose connection drops, then its session survives until the lease expires; reconnecting before expiry resumes; after expiry the session is closed and a reconnect gets `expired` |
| AC-15 | Given child mode, when the owning Go process is killed, then the host exits within the grace period and **no host, sidecar or listener remains** |
| AC-16 | Given incompatible protocol ranges, then `Hello` refuses before any command; given an unknown event, the client surfaces `Unknown` and the subscription continues; given an unknown requested action, the host refuses `unsupported` before any change |
| AC-17 | Given an event stream that drops, then resuming from the last position delivers each event once (the client dedupes by sequence) and reports a lost range explicitly, never as intact |
| AC-18 | Given a slow subscriber, then mutations on other streams are not delayed and the slow subscription fails with `observation-lost`, not unbounded host memory |
| AC-19 | Given a hold release on one stream racing a cancel on another, then the host's order decides, both callers receive the **established** result, and the trace names the cause |
| AC-20 | Given a non-loopback listener without TLS configured, then the host refuses to start |
| AC-21 | Given an RPC that carries no valid negotiated context (no `Hello`, a stale context or an incompatible range), then it is refused `unnegotiated` and changes nothing; given credentials where **only the verifier is known**, then no call succeeds; a registration stays pending until a call **presents the secret**; and a request bearing a MAC or any value other than the secret is not accepted as a credential in v1 |

## 8A. Validation against an executable reference model

`kestrel-spikes/admission-model` (a standalone Go module, outside the Gradle build; `cd kestrel-spikes/admission-model && go test ./...`, about two minutes) models the host's admission state machine, an adversarial network and a backend whose operations can end applied, not applied or uncertain. It is design validation, not production code, and it knows nothing of gRPC or the real host.

**Operation identity, intent fingerprint and conflict boundary are modelled independently.** A command carries an `OpID` (the attempt), an `Intent` (its arguments) and touches a **set of boundaries** derived from the intent: two intents act on one resource (different commands that must conflict), one on another resource, one on both (a multi-resource command, which takes all its locks atomically). The oracle checks exclusion against the **true** boundaries, not against whatever lock keys the host chose.

**What it explores.** Every reachable state within the bounds (breadth first, deduplicated):

| Space | Bounds | States | Result |
|---|---|---|---|
| Admission | 2 streams, 2 sequence numbers, 2 epochs, 2 operation identities, 4 intents, 2 boundaries, no crash | 49,951 (exhaustive) | no violation |
| Crash | 1 stream, 3 sequence numbers, 2 epochs, 2 operation identities, 2 intents, up to 2 host crashes | 6,169 (exhaustive) | no violation |
| Random | 3 streams, 6 sequence numbers, 4 epochs, 3 operation identities, 4 intents, up to 3 crashes; 1,000 seeded schedules of 120 steps | not exhaustive | no violation |

The exhaustive admission bound is **smaller in sequence numbers and epochs** than an earlier run (which had three of each but fewer intents and no operation identities), because the independent identity, intent and boundary dimensions multiply the space; deeper sequences are covered only by the random runs. The adversary may deliver **any command at any time, any number of times**: duplicates, stale and future epochs, successors sent while the predecessor is pending, retries under another operation identity or other arguments, commands for a previous host instance, commands for unknown or retired streams. An RPC cancellation or deadline needs no separate model: it changes nothing on the host, which is exactly the property under test.

**Safety properties, checked after every step.**

| ID | Property |
|---|---|
| I1 | no operation executes twice, through retry, epochs or interleaving |
| I2 | no pending command is silently displaced: at most one unsettled operation per stream, and mutual exclusion per **true** conflict boundary |
| I3 | a command is admitted only at the stream's current epoch (a fenced command cannot execute) |
| I4 | a retired, lost or never-issued stream identity is never admitted (no resurrection) |
| I5 | an uncertain or unapplied outcome is never reported as success |
| I6 | an unsettled operation holds every lock its command needs, and every true boundary it touches |
| I7 | host state stays O(streams): one record per stream, a bounded number of locks |
| I8 | a **refused** command changes nothing: no state, no execution |
| I9 | a command bearing a previous host instance is never admitted |
| I10 | a retry is answered only with the record of the **same operation identity and the same intent** |

**The properties have teeth.** Thirteen deliberately flawed hosts are each caught, in schedules of one to four steps. Original set: admitting *n+1* while *n* is pending (I2; **the first design's rule**), non-atomic admission, retiring a stream with a pending record, resurrecting a stream from a named identifier, releasing a boundary on an uncertain error, reporting an unresolved outcome as success, ignoring the host instance, ignoring the epoch fence. Added after the model review: the same operation identity with different arguments treated as a retry (I10), the same arguments under another operation identity treated as a retry (I10), locks keyed by intent instead of by resource (I2: different commands on one resource run together), a multi-resource command that locks only one of its resources (I6), and a refusal that still changes state (I8). **Disclosure:** the non-atomic variant is caught as an epoch violation (I3), not as the duplicate execution (I1) it also permits, so the model has **not directly demonstrated** that duplicate-execution counterexample.

**Scripted cases** (also tests): the successor-while-pending race across an epoch bump and an uncertain outcome; different intents on one boundary conflict while independent ones proceed and a multi-resource command waits for both; mismatched retry identities are refused.

**Limits, stated plainly.** The space is bounded and small; it models admission and conflict boundaries only. It does **not** model gRPC, timeouts as clocks, quotas, lease expiry timers, credential proof, multiple clients per stream, event streams, session-owned effects beyond the crash rule or real backend behaviour. Passing shows the rule set is consistent under every interleaving it can express; it does not show the real host implements the rules, which is the job of the host-level contracts. The model sits outside CI as an experimental spike; **which bounded checks become mandatory before the implementation is accepted** is a decision for the implementation's acceptance, not this design.

## 9. W1-W19 mapping and the forks that need a human

### 9.1 Which foundation feature carries each workflow

| Feature | Workflows |
|---|---|
| Hello, versioning, unknown-value policy | W13 |
| Registration, streams, epochs, admission | W2, W8, W11, W17 (mutations), W14 (submission) |
| Attachments, permissions, revocation, lease | W10 |
| Terminal and recovery records | W11, W14 |
| Event stream with positions, resume | W1, W4, W5, W6, W19 |
| Typed errors with `safeToRetry` and `reconcileHint` | W7, W11 |
| Endpoint reporting per vantage point in the open result | W12 |
| Child mode and owner-death detection | W8, W10 |
| Host-owned scenario execution (slice 4b, not designed here) | W7, W9, W14, W15 |
| Rule, hold, witness and topology resources (stages 2-3, not designed here) | W1-W3, W16-W18 |

Nothing in W1-W19 needed a special-purpose foundation operation.

### 9.2 Decisions (reviewed)

1. **gRPC** with a separate versioned namespace and an authoritative protobuf schema: **approved.** No HTTP gateway is built now; resources and errors are kept gateway-ready.
2. **Go client in the KESTREL repository** (`kestrel-clients/go`): **approved.** It is a transport adapter (authentication, operation sequences, retries, reconciliation, event resumption). Requirements: (a) the Go module is **consumable by ORKA with no Gradle, Java or protobuf generation in a normal Go build**, so its generated stubs are **committed to the module** (an explicit, documented exception to the "generated code is not checked in" rule that governs the backend sidecar's `internal/wire`), with a check that they are current; (b) a KESTREL release defines how the **host artifact, protocol version and Go module version are coordinated**; (c) a nested Go module uses **subdirectory-prefixed version tags**, so the Java-oriented release automation needs explicit support and verification for it (this design creates no tag and publishes nothing); (d) **protocol conformance is independent of the client**: the AC contracts run against the Java host through a raw or generated stub, and a **separate** suite verifies that the Go client honours them, so mutually consistent client and server defects cannot pass a client-driven suite alone.
3. **Per-stream stop-and-wait, multiple streams, no pipelined mutations initially:** **approved in principle**; the admission and fencing contract is normative only after the adversarial contracts (section 8) pass.

### 9.3 Not decided here

Scenario definition and workload coordination (slice 4b: the declarative language, assertion vocabulary and observation format); witness and topology query shapes (stage 3); fault resources (stage 2); the exact timing parameters (lease, grace, retention); a durable operation log; TLS certificate management beyond "required for non-loopback".

## 10. Placement, artifacts and architecture rules

- **Modules (proposed):** `kestrel-adapters/remote` (the driving adapter implementing the remote protocol over `ExecuteScenario`, `OpenCluster` and the handle ports; the only module besides `adapters.grpc` allowed to touch gRPC and protobuf types), `kestrel-host` (the launcher and main class), `kestrel-protocol/.../remote/v1` (the schema, authoritative for the wire), `kestrel-clients/go` (client with **committed generated stubs**; its own conformance suite).
- **Architecture rules to amend:** the ArchUnit rules and `CoreDependenciesTest` that confine gRPC to `adapters.grpc` need an explicit second slice for the remote adapter, and `PublicApiBoundary` gains the remote adapter's public package. Protobuf types stay out of the domain, application and scenarios (AGENTS.md).
- **Artifacts:** `kestrel-host` becomes a published artifact needing a verification entry in `kestrel-dist/build.gradle.kts`; nothing is published by this design, and no release or tag is made.
- **ADRs:** a new **ADR-0017 (remote control API)** records the transport, authorisation, admission and versioning decisions after review; ADR-0016 supplies the semantics it relies on; ADR-0008 gains the host artifact. This document is the evidence for ADR-0017, not a substitute.

## 11. Staged slices for 4a (design only)

| Slice | Delivers | Acceptance contracts |
|---|---|---|
| 4a.1 | Host skeleton, child mode, ready line, owner-death detection, `Hello` and versioning | AC-15, AC-16, AC-20, AC-21 |
| 4a.2 | Registration, streams, epochs, admission, typed errors | AC-01 to AC-08, AC-11 |
| 4a.3 | Sessions over the registry, attachments, permissions, revocation, lease, terminal and recovery records | AC-09, AC-10, AC-12 to AC-14 |
| 4a.4 | Event stream, resume and loss, backpressure, cancel and hold-release race plumbing | AC-17 to AC-19 |
| 4a.5 | Go client packaging, release coordination and the complete Go-client conformance suite (a minimal Go client exists from 4a.2) | all AC against the Go client, as a suite separate from the host's own |

A slice is an **independently verifiable acceptance boundary**, not necessarily a separate assignment or pull request: slices may be delivered together when they are semantically cohesive (agent-work policy, `docs/development/ai-workflow.md`). Their contracts are written first. They depend on stage 1 (the Java handle and error alignment) only for the semantics they expose. **A minimal Go client exercises the protocol from the first slice that implements registration, authentication and retry recovery**, with cross-language acceptance tests from then on, so Go-consumer usability problems surface early; full packaging and the complete conformance suite come later.

## 12. Risks and open items

- **The admission mechanism is a recommendation, not an accepted contract.** It has been validated against an executable reference model (section 8A), which falsified the first rule set (a successor could be admitted while its predecessor was pending) and now finds no violation in the bounded space; it is judged next by host-level contracts (AC-01 to AC-21) against the real host. Implementing 4a.2 starts with AC-01 to AC-08 as failing tests.
- **Per-stream stop-and-wait** assumes mutations are infrequent. If W17-style administration under load needs concurrency, more streams are the answer; pipelining would need a stronger design.
- **Single-host assumption.** A host crash loses all state by design (C6 limits this to a recoverable connection, not a dead host). That is acceptable for a test host and is stated, not hidden.
- **Security** is sized for a local or CI test host: loopback by default, TLS required beyond it. A multi-tenant shared host would need B (principals with grants), which the semantic model already admits.
- **Windows.** The spike ran on Windows/amd64, which CI does not exercise; the host's child mode (stdin EOF, ready line) must be verified on every supported platform.
