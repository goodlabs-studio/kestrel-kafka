# KESTREL remote-control foundation: a design proposal (#130, #131)

**Status:** design proposal for review (#130 operation admission, #131 transport, hosting and authorisation, taken together as one objective). **Design only: no code, no accepted contract.** It builds on the provisional design baseline (`api-audit-and-principles.md`, `api-workflows.md`, `api-resource-model.md`, `api-journeys.md`, `api-validation.md`, draft PR #128) and on the proposed ADR-0016 (draft PR #129), neither of which is accepted. Every recommendation below is a recommendation, with the alternatives it beats and what would change it. Interface shapes are illustrative.

**Objective.** Resolve admission and retry safety, hosting, authorisation and transport **together**, evaluate the alternatives against W1-W19, define adversarial BDD acceptance contracts, and recommend one coherent architecture.

## 1. Recommendation in one page

| Question | Recommendation | Confidence | What would change it |
|---|---|---|---|
| **Hosting** | A **Java host process** (`kestrel-host`) that owns a `BackendRegistry` and serves the remote API. The consumer **launches it as a child** (default, with owner-death detection by stdin EOF, as the sidecar already does) or connects to a **shared, externally run** host | High | A requirement for a non-JVM host (none exists: ADR-0002) |
| **Transport** | **gRPC** (HTTP/2) with a **new, versioned remote protocol** (`kestrel.remote.v1`), separate from the backend wire. Unary calls for commands; server streams for events and execution progress; the standard rich error model with typed details | Medium-high | A mandatory browser or curl-only consumer; a Go-client cost that proves unacceptable |
| **Authorisation** | **Attachment-based** rights with **client-generated high-entropy secrets**; the host stores only a verifier (hash). Rights are permission sets; owner delegates and revokes. Loopback-only listener by default; non-loopback requires TLS | Medium-high | A need for centralised identity (shared CI host used by many teams) |
| **Admission and retry safety** | **Per-stream stop-and-wait with implicit acknowledgment and fencing epochs.** A mutation carries `(stream, epoch, sequence, operationId)`; one mutation is in flight per stream; sequence *n+1* acknowledges *n*; the host retains only the last result per stream; a retry of an acknowledged operation is **refused**, never re-executed | Medium-high | Adversarial contracts (section 8) falsify it; a need for pipelined mutations |
| **Recovery after loss** | Client-chosen recovery verifier at registration; bounded terminal records; reconcile queries by stream | High | n/a |
| **Placement** | New driving adapter module for the remote protocol (gRPC permitted there by an amended architecture rule), a `kestrel-host` launcher, the proto published for client generation, and a **small Go client library** in the KESTREL repository with a conformance suite | Medium | ORKA prefers to own its client |

Two points are genuine forks that a human should confirm (section 9): **gRPC versus HTTP/JSON**, and **where the Go client lives**. The rest follows from the constraints.

## 2. Constraints the architecture must satisfy

Derived from W1-W19, R1-R19 and the ADR-0016 invariants. Each is checkable.

| # | Constraint | Source |
|---|---|---|
| C1 | Stable resource identities; session id never confers authority | ADR-0016 s3, s6; W10 |
| C2 | Concurrent clients with different rights on one session | W10 |
| C3 | Commands are asynchronous-capable and cancellable; racing commands have a linearisation point and give already-established results | W2, W8; R3, R16 |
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
- **Every mutation** carries `{streamId, epoch, sequence, operationId, hostInstanceId}` and the resource ids it affects; every response carries the established result and the position it took effect at.
- **Reads** (events, status, topology, witnesses) carry no sequence and are naturally repeatable.
- **Errors:** the standard status model with a typed detail: `{kind, resource, retryable?, safeToRetry?, reconcileHint}` where `kind` is one of `unsupported, inapplicable, invalid-argument, not-found, already-exists, conflict, forbidden, unauthenticated, revoked, expired, fenced, gap, stale-sequence, retry-unsafe, host-restarted, closed, timeout, cancelled, observation-lost, resource-exhausted, infrastructure`. The set preserves the kinds of ADR-0016 s5 and answers the error collapse of #134 for this surface.
- **Versioning:** the proto package is the major version; additions are optional fields, new oneof members and new enum values (never reused numbers). A `Hello` exchange negotiates a protocol integer range and the capability vocabulary **before any command**.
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

- **Client-generated secrets.** The client generates a high-entropy secret (at least 128 bits) and sends only a **verifier** (a cryptographic hash) at registration, session creation or attachment creation. The host stores the verifier, never the secret. **This removes a failure mode: if the response to a creation is lost, the client still holds its own secret**, so retrying the (idempotent) creation yields the same resource and a usable credential. The same mechanism supplies **recovery authority independent of the close acknowledgment**: a recovery verifier registered *before* closure lets the client read the terminal record afterwards (C7), with no mutation rights.
- **Permissions** (explicit matrix; roles are conveniences): observe events; read witnesses; change topology; manage rules; release holds; coordinate workloads; cancel executions; manage attachments. Reporting workload observations is an **execution-scoped** permission. **Only the owner delegates and revokes**; delegation never exceeds the delegator's rights.
- **Revocation** has a linearisation point in the host's order (AC-12). Commands committed before it stay effective; later commands are refused; active subscriptions end with a typed `revoked` event.
- **Lease and expiry.** An attachment has an expiry that any authenticated call renews (plus an explicit keepalive). **Owner-attachment expiry closes the session** (ownership loss); observer or operator expiry removes only that attachment. A recoverable disconnect never expires an attachment before its lease runs out (C6).
- **No existence oracle.** A caller without authority receives the same refusal for an unknown session and a forbidden one.
- **Listener security.** The control listener binds loopback by default; **non-loopback is refused unless TLS is configured**, consistent with ADR-0010 and ADR-0014. The Kafka data plane is separate and unaffected (container reachability of the broker is the endpoint model, W12).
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

- **Identities.** A *client* registers with `clientId` and a verifier (host scope, per host instance). A client owns one or more **streams** (`streamId`), each an independent mutation lane (a second stream gives W8's concurrency: cancel versus release). A stream has an **epoch**, starting at 1.
- **A mutation** is `{streamId, epoch, sequence, operationId, intent}`, where `intent` is a fingerprint of the command's arguments, and `sequence` is the next integer for the stream.
- **Host state per stream (O(1)):** current epoch; highest sequence seen; the **last operation record** `{sequence, operationId, intent fingerprint, state, result}`.
- **Admission rules**, in order, for a command at epoch *e*, sequence *s*:
  1. **`e` below the stream's epoch:** refuse `fenced` (a zombie after reconnect).
  2. **`s` = last+1:** first execution. Accept; the previous record is now acknowledged and may be discarded; execute; record the result.
  3. **`s` = last, same `operationId` and intent:** a retry of the **unacknowledged** operation: return the recorded result (or `in-progress` with the established state if still running); never re-execute.
  4. **`s` = last, different intent or operation id:** refuse `sequence-conflict`.
  5. **`s` < last:** the operation was acknowledged by a later one: refuse `stale-sequence` (the host cannot establish whether it ran; **never re-executed**).
  6. **`s` > last+1:** refuse `gap`; nothing is executed.
- **Client obligation.** A client advances to sequence *n+1* only after it holds the result of *n*, either from the response or from a `reconcile` read of the stream's last record. A client that wants to abandon an unanswered *n* therefore reconciles first; the record is never lost to the act of reading it.
- **Why the invariant holds.** A command is executed only in rule 2 (first sight of a new sequence number). Every other path returns the recorded result or a refusal. Eviction only ever discards a record the client has implicitly acknowledged by sending the next sequence, so **no retry of an unacknowledged operation can find its record gone**. A client that retries an acknowledged operation is violating the protocol and is refused, which is the safe answer.
- **Epoch and reconnect.** After a client loses its sequence state (crash, restart), it **re-registers the stream with a new epoch**; the host bumps and returns the **prior epoch's last record** via a `reconcile` query, so the client learns whether its last in-flight command executed. Late packets of the old epoch are fenced.
- **Host restart.** Everything (sessions, streams, records) dies with the host (6.4). Commands carry the `hostInstanceId`; one for a previous instance is refused `host-restarted`, and the client re-establishes the world explicitly.
- **Session and execution creation** are mutations on the client's streams (host scope), so they have the same protection; their *resources* are additionally idempotent by caller-chosen id and fingerprint.
- **Reads** are not mutations: no sequence, repeatable at will.
- **Pipelining.** One mutation in flight per stream is deliberate: mutations are infrequent and heavy. A client needing concurrency opens more streams.

### 6.4 Why durability is not needed

A launched backend's sessions die with the host (ADR-0011, ADR-0014): after a host restart, a lost-acknowledgment mutation's effects are gone with the session it acted on, and the client is told so (`host-restarted`, `session-ended`). The ambiguity that remains is **while the host is alive and the connection fails**, which O(1) per-stream records resolve completely. The one case where cluster state could outlive the host is a **persistent or external backend** (the `address` option); the host does not hold such sessions across restart, so the same refusal applies, and durable storage remains an explicit non-goal.

### 6.5 Terminal and recovery records

- A closed or reclaimed session leaves a **terminal record** keyed by session id, with the **close operation's result**, the stream records that were current, and the final state.
- Reading it needs the **recovery verifier** registered before closure. The record's retention and the verifier's expiry are one parameter (default bounded, reported in `Hello`).
- After expiry: `history-unavailable`, distinct from a confirmed failure.

## 7. Resource lifecycle and bounds

- **Lifetimes.** Connection: transient. Client registration: lives until it ends, expires or the host stops. Attachment: lease-based. Session: owned by its owner attachment; ends on explicit close, owner expiry or authoritative owner death (child mode stdin EOF).
- **Bounds** (C11), all reported in `Hello` and refused with `resource-exhausted` when reached, never by evicting unacknowledged state: registered clients; streams per client; attachments per session; subscriptions per attachment; message sizes; event batch sizes; terminal-record count and retention.
- **Cancellation.** A command is cancelled by a separate cancel command on another stream (or a gRPC deadline for reads); it never aborts a mutation mid-flight silently.
- **Backpressure.** An event subscription that falls behind retention ends with `observation-lost` carrying both positions (ADR-0006); a slow consumer never blocks mutations.

## 8. Adversarial BDD acceptance contracts

These are the executable contracts #130 asks for. Each is a Given/When/Then to be written as a test against the host before the mechanism is implemented. They exercise the recommendation and would also *falsify* it; a contract that cannot be satisfied is a reason to change the design, not the contract.

| ID | Given / When / Then |
|---|---|
| AC-01 | Given a stream, when a mutation (add a broker) executes and its acknowledgment is lost, then retrying the same `(stream, epoch, sequence, operationId)` returns the recorded result and **exactly one broker was added** |
| AC-02 | when the same `(stream, sequence)` arrives with a different intent, then it is refused `sequence-conflict` and nothing executes |
| AC-03 | when a client sends sequence *n+1* and then retries *n*, then *n* is refused `stale-sequence` and is **never re-executed**, even if its effect is unknown to the client |
| AC-04 | Given two clients mutating on separate streams concurrently, then both are linearised by the host's order, neither coordinates with the other, and results are independent |
| AC-05 | Given a client that reconnects with a new epoch, when a delayed command of the old epoch arrives, then it is **fenced** and changes nothing |
| AC-06 | Given a client that crashed and lost its sequence state, when it re-registers the stream, then `reconcile` returns the prior epoch's last record so it can tell whether its last command ran |
| AC-07 | when sequence *n+2* arrives and *n+1* was never seen, then it is refused `gap` and nothing executes |
| AC-08 | Given the registered-client and stream quotas are reached, then a new registration is refused `resource-exhausted` and **no unacknowledged record is evicted** |
| AC-09 | Given a session close whose acknowledgment is lost, then the retry returns the recorded close result, and the terminal record is readable through the recovery verifier registered **before** closure |
| AC-10 | Given a session creation whose response is lost, then retrying returns the same session and the client's own secret still authorises it |
| AC-11 | Given a host restart between attempts, then a command bearing the previous `hostInstanceId` is refused `host-restarted`, and no resource from the previous instance is reported live |
| AC-12 | Given a revocation at host position *L*, then a command committed before *L* remains effective, a command after is refused `revoked`, and the revoked client's subscription ends with a typed `revoked` event at *L* |
| AC-13 | Given a caller that only knows a session id, then every command and read is refused identically for unknown and forbidden sessions, with no state change and no existence signal |
| AC-14 | Given an owner whose connection drops, then its session survives until the lease expires; reconnecting before expiry resumes; after expiry the session is closed and a reconnect gets `expired` |
| AC-15 | Given child mode, when the owning Go process is killed, then the host exits within the grace period and **no host, sidecar or listener remains** |
| AC-16 | Given incompatible protocol ranges, then `Hello` refuses before any command; given an unknown event, the client surfaces `Unknown` and the subscription continues; given an unknown requested action, the host refuses `unsupported` before any change |
| AC-17 | Given an event stream that drops, then resuming from the last position delivers each event once (the client dedupes by sequence) and reports a lost range explicitly, never as intact |
| AC-18 | Given a slow subscriber, then mutations on other streams are not delayed and the slow subscription fails with `observation-lost`, not unbounded host memory |
| AC-19 | Given a hold release on one stream racing a cancel on another, then the host's order decides, both callers receive the **established** result, and the trace names the cause |
| AC-20 | Given a non-loopback listener without TLS configured, then the host refuses to start |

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

### 9.2 Genuine forks (please confirm; each recommendation stands unless you object)

1. **gRPC versus HTTP/JSON with SSE.** Recommended: gRPC (generated Go client, native streaming and typed errors, existing toolchain). It becomes wrong only if browser or `curl` consumers are a requirement.
2. **Where the Go client lives.** Recommended: **in the KESTREL repository** (`kestrel-clients/go`, its own module) with a conformance suite that runs AC-01 to AC-20, so the semantics are tested once, against the host, and ORKA consumes a versioned client. The alternative, ORKA generating its own, risks semantic drift (the very thing principle 1 forbids).
3. **Stop-and-wait with extra streams, rather than pipelined mutations.** Recommended: yes; it is what makes the invariant simple. Revisit only if a measured need for pipelining appears.

### 9.3 Not decided here

Scenario definition and workload coordination (slice 4b: the declarative language, assertion vocabulary and observation format); witness and topology query shapes (stage 3); fault resources (stage 2); the exact timing parameters (lease, grace, retention); a durable operation log; TLS certificate management beyond "required for non-loopback".

## 10. Placement, artifacts and architecture rules

- **Modules (proposed):** `kestrel-adapters/remote` (the driving adapter implementing the remote protocol over `ExecuteScenario`, `OpenCluster` and the handle ports; the only module besides `adapters.grpc` allowed to touch gRPC and protobuf types), `kestrel-host` (the launcher and main class), `kestrel-protocol/.../remote/v1` (the schema), `kestrel-clients/go` (client and conformance tests).
- **Architecture rules to amend:** the ArchUnit rules and `CoreDependenciesTest` that confine gRPC to `adapters.grpc` need an explicit second slice for the remote adapter, and `PublicApiBoundary` gains the remote adapter's public package. Protobuf types stay out of the domain, application and scenarios (AGENTS.md).
- **Artifacts:** `kestrel-host` becomes a published artifact needing a verification entry in `kestrel-dist/build.gradle.kts`; nothing is published by this design, and no release or tag is made.
- **ADRs:** a new **ADR-0017 (remote control API)** records the transport, authorisation, admission and versioning decisions after review; ADR-0016 supplies the semantics it relies on; ADR-0008 gains the host artifact. This document is the evidence for ADR-0017, not a substitute.

## 11. Staged slices for 4a (design only)

| Slice | Delivers | Acceptance contracts |
|---|---|---|
| 4a.1 | Host skeleton, child mode, ready line, owner-death detection, `Hello` and versioning | AC-15, AC-16, AC-20 |
| 4a.2 | Registration, streams, epochs, admission, typed errors | AC-01 to AC-08, AC-11 |
| 4a.3 | Sessions over the registry, attachments, permissions, revocation, lease, terminal and recovery records | AC-09, AC-10, AC-12 to AC-14 |
| 4a.4 | Event stream, resume and loss, backpressure, cancel and hold-release race plumbing | AC-17 to AC-19 |
| 4a.5 | Go client and the shared conformance suite | all AC against the Go client |

Each slice is one coherent, independently verifiable PR with its contracts written first. They depend on stage 1 (the Java handle and error alignment) only for the semantics they expose.

## 12. Risks and open items

- **The admission mechanism is a recommendation, not a decision.** It is judged by the adversarial contracts; implementing 4a.2 starts with AC-01 to AC-08 as failing tests.
- **Per-stream stop-and-wait** assumes mutations are infrequent. If W17-style administration under load needs concurrency, more streams are the answer; pipelining would need a stronger design.
- **Single-host assumption.** A host crash loses all state by design (C6 limits this to a recoverable connection, not a dead host). That is acceptable for a test host and is stated, not hidden.
- **Security** is sized for a local or CI test host: loopback by default, TLS required beyond it. A multi-tenant shared host would need B (principals with grants), which the semantic model already admits.
- **Windows.** The spike ran on Windows/amd64, which CI does not exercise; the host's child mode (stdin EOF, ready line) must be verified on every supported platform.
