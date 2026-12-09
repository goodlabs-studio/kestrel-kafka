# KESTREL remote-control foundation: a design proposal (#130, #131)

**Status:** design proposal, **revised after a direct-usability review**: the public remote API must be safe and practical to consume **directly through standard generated gRPC bindings**, in any language, with no required client library. The first revision exposed the host's admission machinery (streams, sequences, epochs, reconciliation) to every consumer; that machinery is now **server-side**, and the public contract is an **idempotency key plus a queryable operation status**. **Design only: no code.** *This is the design record of ADR-0017 (accepted foundation 2026-11-19, the remote surface 2026-11-23) and of ADR-0016. The ADRs decide where they differ from this record; the interface shapes below are illustrative, and the schema is `remote.proto`.* It builds on the consumer workflows (`api-workflows.md`) and the validation analysis (`api-validation.md`); the audit and resource-model drafts it once cited were folded into ADR-0016.

**Objective.** Resolve admission and retry safety, hosting, authorisation and transport together; evaluate alternatives against W1-W19; define adversarial BDD acceptance contracts; recommend one coherent architecture.

**Governing principle.** *KESTREL's external control API must be safe and practical to consume directly through standard generated gRPC bindings, independently of the consumer's programming language. Client libraries may improve ergonomics but must not be required to implement correctness-critical protocol machinery.* The first consumer is a proxy test suite, not the shape of the API: one Java-owned semantic engine, one versioned remote API, many independent consumers.

## 1. Recommendation in one page

| Question | Recommendation | What would change it |
|---|---|---|
| **Hosting** | A **Java host** (`kestrel-host`) owning a `BackendRegistry`, launched by the consumer as a **child** (owner-death detection by stdin EOF, as the sidecar does) or run **shared** by an operator | A requirement for a non-JVM host (none: ADR-0002) |
| **Transport** | **gRPC** with a **new versioned protocol** (`kestrel.remote.v1`), separate from the backend wire; unary commands, server-streamed events, standard error model with typed details, standard `authorization` metadata, standard protobuf evolution | A mandatory browser or `curl`-only consumer |
| **Consumer model** | **Direct use of generated bindings**, no required client library. Generated bindings are published (for Go, a module with committed stubs); convenience libraries are optional and may improve ergonomics only | Evidence that the protocol cannot be used safely without helpers (which would be a protocol defect) |
| **Retry safety (public)** | A mutation carries a **client-supplied idempotency key**; the host answers from its **record** of that key, and a client that loses an acknowledgment simply **asks for the operation's status by the same key** or repeats the call. No sequences, epochs or streams | A counterexample from the keyed model or the host-level contracts |
| **Admission (server-side)** | The host **atomically reserves** a key before the backend is called, holds **conflict-boundary locks** until the effect is **definitively settled**, keeps **uncertain** effects locked until resolved, and **never evicts a record**: at its per-session cap it **refuses** new mutations | same |
| **Authorisation** | Attachment-based rights; an **opaque bearer credential** in standard gRPC metadata; client-chosen secrets with a stored verifier; read-only recovery authority registered before closure; loopback by default, TLS required beyond it | A need for centralised identity |
| **Events** | A standard server stream with an explicit **resume cursor** the client echoes; loss is reported explicitly | none |

The earlier stream/sequence/epoch protocol is **retained as a validated internal alternative** (it remains consistent in its model, section 8A) should pipelined per-client ordering ever be needed; it is **not** part of the public API.

## 2. Constraints

| # | Constraint | Source |
|---|---|---|
| C1 | Stable resource identities; a session id never confers authority | ADR-0016; W10 |
| C2 | Concurrent clients with different rights on one session | W10 |
| C3 | Racing commands are linearised **at the resource or conflict boundary** (no global total order promised) and give explicit, already-established outcomes | W2, W8; R3, R16 |
| C4 | Observation replay and resume from a cursor; loss is reported, never repaired | W4, W5; ADR-0006 |
| C5 | **Retry safety:** a mutation is never re-executed as a retry when re-execution cannot be shown safe; guarantees bounded and explicit | ADR-0016 s8; W11 |
| C6 | Connection, attachment and session have independent lifetimes; a recoverable disconnect does not destroy a session | ADR-0016 s4; W11, W14 |
| C7 | Recovery authority independent of the close acknowledgment; bounded terminal records | W11 |
| C8 | Typed, distinguishable failures survive the projection; `indeterminate` exists only on the client | ADR-0016 s5; R8, R15 |
| C9 | Versioned, evolvable schema; an unsupported *requested* action is refused **before any change**; an unknown *received* event is ignorable *[superseded at the G2 review of 2026-11-19 by the tiered rule of ADR-0017 section 3: only informational events are ignorable, and they are counted and preserved]* | W13 |
| C10 | Local owner death is detected; no orphans | W8, W10; ADR-0014 |
| C11 | Bounded resources, reported to clients | principle 9 |
| C12 | Secrets are not recoverable from host state or logs | security |
| C13 | The host is infrastructure for tests: simple to launch from any test process, no external services | #118 |
| C14 | Evidence and outcomes identical to the in-process surface; the host owns scenario semantics | principle 1; R15, R18 |
| **C15** | **Direct usability: a consumer can create a session, arm a rule, await an event, reconcile a lost acknowledgment and close resources using only generated gRPC bindings, in at least two languages, without writing a miniature transaction manager** | the governing principle |

## 3. Hosting

**Recommended: `kestrel-host`, a Java process serving the remote API over a `BackendRegistry`.**

- **One process, many sessions.** The host owns the registry (ADR-0014): it launches and shares kfake sidecars and closes everything last-in first.
- **Child mode (default).** The consumer starts `java -jar kestrel-host.jar --listen 127.0.0.1:0 --exit-on-stdin-eof`, reads a `listening <addr> <hostInstanceId>` line and connects. The host exits when its owner's stdin ends, within a bounded grace: the sidecar's proven contract (ADR-0011, ADR-0014) one level up. *Verification note:* an inherited stdin handle can prevent EOF detection; descriptor inheritance and shutdown must be tested on every supported platform (the spike ran on Windows/amd64, which CI does not exercise).
- **Shared mode.** A long-lived host started by an operator; clients attach by address and credential.
- **Host instance identity.** Each start has a `hostInstanceId`, reported at startup and in the handshake; a request that names a previous instance is refused `host-restarted`.
- **Prerequisite.** A JRE (#122); the host is a published artifact consumed pinned by checksum, like the sidecar. Nothing is published by this design.

## 4. Transport

### 4.1 Options

| Criterion | gRPC (new `kestrel.remote.v1`) | HTTP/JSON + SSE | stdio lines (the #118 spike) | Reuse backend wire v1 |
|---|---|---|---|---|
| Concurrent operations | native | native | **no** | native |
| Streamed events with resume and flow control | native streams | SSE: no flow control | ad hoc | native, Java-shaped credit protocol |
| Typed errors | rich error model with typed details | convention | ad hoc | too coarse (#134) |
| Typed schema, evolution | protobuf | convention | none | protobuf |
| **Direct use from any language** | **generated bindings for every major language** | any HTTP client, hand-written | trivial | generated, but exposes backend internals |
| Leaks backend internals | no | no | no | **yes** (forbidden by #54) |

**Recommendation: gRPC with a new protocol.** Direct use through generated bindings is the point: the protocol must be correct *without* a helper. **Flip condition:** a browser or plain-`curl` consumer requirement (HTTP/JSON with SSE then wins). No HTTP gateway is built now; resources and errors are kept gateway-ready.

### 4.2 Protocol shape (illustrative, not signatures)

- **Services:** `Session` (create, attach, revoke, close; rule, hold and mutation commands), `Events` (server stream), `Operation` (status by key), `Execution` (slice 4b), `Recovery` (terminal records). Each is ordinary request-response or server-stream RPC.
- **Every mutation** carries `{idempotencyKey, request}`; the response is the **operation**: `{key, state, result}`, where `state` is `pending`, `succeeded`, `failed` or `unresolved` (the effect is not definitively known). Commands that target a session name it; session creation carries its own key (host-scoped per principal).
- **Authentication** is the standard `authorization` metadata carrying an opaque credential. There is no application-level proof protocol and no negotiated context to track.
- **Errors:** the standard status model with a typed detail `{kind, resource, retryable, safeToRetryWithSameKey, hint}`. Kinds: `unsupported`, `inapplicable`, `invalid-argument`, `not-found`, `already-exists`, `key-reused-with-different-request`, `busy`, `unresolved-conflict`, `resource-exhausted`, `forbidden`, `unauthenticated`, `revoked`, `expired`, `session-ended`, `host-restarted`, `timeout`, `cancelled`, `observation-lost`, `infrastructure`.
- **Events:** `Events.Subscribe(session, resumeCursor?)` streams events, each carrying an **opaque cursor**; the client echoes the last cursor it processed to resume. Loss is reported with the oldest retained cursor. Event types are a typed oneof plus a `type` string; a consumer ignores what it does not recognise (standard protobuf behaviour).
- **Versioning:** the proto package is the major version (separate from `kestrel.control.v1`), additions are optional fields, new oneof members and new enum values, numbers never reused; a unary `GetCapabilities` is informational. A request for an unsupported action or phase is refused `unsupported` **before any change**.
- **Responses name their ordering domain** when they carry a position (host command revision, backend observation frontier, witness frontier); they never claim an unnamed "position of effect".
- **Limits** (message size, events per batch, subscriptions, records per session, sessions per principal) are returned by `GetCapabilities` so clients can adapt.

## 5. Authorisation

| Option | Strengths | Weaknesses |
|---|---|---|
| **A. Bearer attachment credentials** | Simple, no identity infrastructure, matches a local test host, works from any gRPC client via metadata | A leaked secret is usable until revoked |
| **B. Authenticated principals with grants (for example mTLS)** | Stronger identity | Heavy for a test host; may be needed for a shared CI host later |
| **C. Connection-bound ownership (the backend wire)** | Trivial | **Rejected:** conflicts with C6 (reconnect must resume) |

**Recommendation: A, with the permission model independent of the mechanism** so B can implement it later.

- **Client-chosen secrets.** The client generates a high-entropy secret (at least 128 bits) and sends only a **verifier** (hash) when it creates a session or an attachment; the host stores the verifier, never the secret. **In v1 every call presents the secret as the `authorization` bearer value**, and the host hashes and compares; the verifier alone is never sufficient. A lost creation response loses nothing because the client holds its secret. A secret-keyed MAC is not used (it cannot be verified from a hash-only store); a verifier-based proof protocol is a possible later mechanism, not v1.
- **Principals and session-creation authority.** Quotas are per **principal**, and a principal is **provisioned, never self-registered**: a caller cannot create a principal by presenting a new secret. *Child mode:* the host serves exactly one implicit principal, the **launcher**; the launcher supplies its credential verifier on the host's standard input at start (before the ready line), so the process that started the host, and only it, can create sessions. *Shared mode:* the operator **provisions principals** in the host's configuration (a principal id, a credential verifier and its quotas); a call that creates a session must present a provisioned principal's credential, and an unprovisioned or unauthenticated caller can create nothing. **Attachment secrets are session-scoped:** an authenticated principal creates a session (and, within it, attachments whose verifiers the client chose); attachment secrets confer rights **within** that session only and never create a principal or a session, so registering arbitrary secrets cannot evade quotas or mint principals.
- **Recovery authority.** A **read-only recovery secret** registered at creation (before closure) lets a client read the terminal record afterwards, independent of the close acknowledgment; it permits no mutation. The terminal record's retention and the recovery authority's expiry are one parameter.
- **Permissions** (explicit; roles are conveniences): observe events; read witnesses; change topology; manage rules; release holds; coordinate workloads; cancel executions; manage attachments. Workload-observation reporting is execution-scoped. **Only the owner delegates and revokes**, never beyond its own rights.
- **Revocation** has a linearisation point in the host's order: commands committed before it stay effective, later ones are refused, active subscriptions end with a typed `revoked` event.
- **Lease.** An attachment's expiry is renewed by any authenticated call. **Owner expiry closes the session**; other attachments expire alone. A recoverable disconnect never expires an attachment before its lease runs out.
- **No existence oracle:** an unauthorised caller gets the same refusal for an unknown and a forbidden session.
- **Listener.** Loopback by default; **a non-loopback listener is refused unless TLS is configured**. A loopback listener is not private from other local users, so the bearer secret still matters.
- **Hygiene.** Verifiers only; secrets never logged; credentials redacted.

## 6. Retry safety: the public contract and the server-side admission

### 6.1 The invariant (ADR-0016 s8)

*A remote mutation is never re-executed as a retry when the host cannot establish that re-execution is safe; deduplication guarantees are bounded and explicit; once unavailable, the host refuses the retry or reports an indeterminate result.* No durable exactly-once claim.

### 6.2 Options compared

| Option | Public burden | Safety | Notes |
|---|---|---|---|
| **A. Client streams, sequences, epochs, stop-and-wait** (the first design; validated, section 8A) | **High:** the client keeps sequence state, epochs and reconciles | strong, simple server state | Rejected as the public API: every consumer would implement correctness-critical machinery. Kept as an internal alternative |
| **B. Idempotency key + retained records + refusal at the cap** (**recommended**) | **Low:** a key per mutation and a status query | strong **provided a record is never evicted** | Mutations are infrequent and sessions short-lived, so retaining one small record per key for the life of the session is cheap; at the cap the host **refuses**, it does not evict |
| **C. Idempotency key with time-bounded retention** | low | **unsafe after expiry** (a retry of an evicted key looks new) | Rejected: it cannot satisfy the invariant without a clock-based validity window |
| **D. Host-issued operation handles** (reserve, then execute) | medium: an extra round trip per mutation | strong (arithmetic classification of issued ids) | A fallback if retained-record caps prove too tight |
| **E. Durable operation log** | low | strongest, survives restart | Not needed: sessions die with the host; a non-goal |

### 6.3 The public contract (B)

- **A mutation is `(session, idempotencyKey, request)`.** The key identifies the **logical operation**; the client chooses it (a UUID suffices) and **reuses the same key, with the same request, to retry**.
- **Request equality is semantic, not byte-for-byte.** The host decides whether two requests with the same key are the same request by comparing a **canonical fingerprint it computes from the decoded request** (fields in a fixed order, default values normalised, map entries sorted, repeated fields in order, under a versioned fingerprint function), **never by comparing serialised bytes**, because protobuf serialisation is not deterministic across languages or library versions. Two semantically equal requests from different bindings are the same request; any semantic difference is a different request.
- **The same key with the same request** returns the recorded operation: its current state if it is still `pending` or `unresolved`, its result once settled. **It never executes twice.**
- **The same key with a different request** is refused `key-reused-with-different-request`; nothing changes.
- **Status by key.** `Operation.Get(key)` returns the same record at any time: this is how a client **reconciles a lost acknowledgment**: it asks, it does not guess.
- **`Operation.Get` is scoped and authorised.** A key is read within its session by an attachment holding the permission to observe operations, or through the **retained recovery authority** after the session ends; a session-creation key is read by the **principal** that made it. A caller with none of these gets the same refusal as for an unknown key (no existence signal).
- **Explicit outcomes.** `succeeded`, `failed`, `pending`, and **`unresolved`** (the backend could not say whether the effect happened). `unresolved` is never reported as success. The consumer's obligation for `unresolved` is documented, not hidden: wait for the host's resolution or inspect the resource.
- **Conflicts.** A command on a resource an unsettled operation holds is refused **`busy`** (retry with the **same** key: a refusal creates no record); a command blocked by an **`unresolved`** operation is refused `unresolved-conflict` until it resolves.
- **Bounds, explicit.** Records are kept **for the life of the session** and read-only afterwards (the terminal record), up to a **per-session cap** advertised by `GetCapabilities`. At the cap a **new** mutation key is refused `resource-exhausted`; **existing keys are still answered**. After the terminal record expires a key is `session-ended`/unknown, which is stated, not guessed. **The numeric default is not part of this contract.** 4,096 operation records per active session is a **provisional benchmark** for testing, to be replaced by a value chosen from measurement of: memory per retained record (request fingerprint and result), expected mutation counts for short and long-lived sessions, maximum concurrent sessions and aggregate host memory, and behaviour at the cap. A **smaller configured limit** is available so the acceptance suite can run with caps of 1 and 2.
- **Termination is available at the cap.** A session at its cap must still be closable and an execution cancellable, with its earlier operations still reconcilable. Termination is **not** exempted from accounting (that would undermine the memory bound) and does **not** consume a regular record: **a resource-creating operation reserves, at creation, the slot its own termination will need**, counted against the host's budget (a session reserves its close slot, an execution its cancel slot). A termination command whose target is already terminating or terminated returns the **established state** and needs no record, so a repeated or racing close or cancel with a new key still gets the established answer (status of a termination is then read from the target's state, not by key). Disarming a rule or revoking an attachment needs no reserved slot: closing the session reaches them.
- **Session creation precedes any session**, so it has an explicit **host-scoped** contract: it requires a **provisioned principal's credential** (see section 5); it carries an idempotency key **scoped to that principal**, retained for the host's life and **never evicted**, under a **per-principal cap** that refuses (`resource-exhausted`) rather than evicts; and an unknown key after a host restart is a genuinely new request against a new world (the previous instance is refused `host-restarted`).
- **Lifetime limit, accepted and quantified.** Because creation records are never evicted, the per-principal cap bounds the **total sessions that principal creates over the host's lifetime**, not merely the concurrent ones: a long-lived shared host can eventually refuse a healthy principal even after all its sessions closed. This is **accepted for v1**: a creation record is small (a key, a session identity and a request fingerprint, on the order of a few hundred bytes), a test host serves a modest number of sessions in one lifetime, the cap and the number consumed are **advertised**, and exhaustion is explicit (`resource-exhausted`, with the hint that the limit is per host lifetime) and never weakens retry safety: earlier creation keys keep returning their sessions. A **provisional benchmark of 10,000 lifetime creations per principal** is recorded for testing and is **not normative**; the value will be chosen from measurement, and an operator of a long-lived shared host restarts it or provisions a larger quota. **If real use hits the limit**, the designed extension is **host-issued creation epochs**: a principal obtains a host-issued epoch identity (classified live or expired by counter arithmetic, never by a client clock); creation keys are scoped to an epoch; the records of a closed epoch may be retired once its sessions' terminal records have expired; and a creation request naming a retired epoch is **refused `epoch-expired` and never executed**, so an old request cannot create a second session. That extension is not part of v1 and is not yet modelled.
- **Host restart.** The session and its KESTREL-owned effects die with the host; requests naming the old instance are refused `host-restarted`, and the host never infers that an earlier operation did not happen (effects outside KESTREL's ownership are unknown and are the client's to inspect).
- **A client obligation that remains:** retry with the **identical key and request**; do not resubmit the same logical operation under a new key. The host does not enforce cross-key uniqueness, and says so.

### 6.4 Server-side admission (internal)

- **Atomic reservation.** Deciding a key is new and reserving it as `pending` (record plus conflict-boundary locks) is **one atomic step, before the backend is called**; two concurrent copies of a key cannot both execute. A client deadline or RPC cancellation never resets the pending operation.
- **Conflict boundaries are distinct from the key and the request.** Different commands with different keys can act on the same resource (deleting a topic and expanding its partitions) and must conflict; a command touching several resources takes **all its boundary locks atomically, or none** (or a coarser session boundary).
- **Settlement.** An operation is **settled** only when its effect is definitively known. A timeout, a pending status query and an `unresolved` outcome are not settlement. An **uncertain** backend outcome keeps the boundary locked until **authoritative inspection** resolves it or the session ends.
- **Never evict.** Records are never removed to make room (this is what makes an unknown key genuinely new).
- **Session end.** Nothing new executes; records remain readable (terminal record).
- **A refusal changes nothing.**
- **Ordering** is linearised per conflict boundary; no global total order is promised.

### 6.5 Why durability is not needed (and what it does not cover)

A launched backend's sessions die with the host (ADR-0011, ADR-0014); after a host restart the effects of a lost-acknowledgment mutation **on KESTREL-owned state** are gone with the session, and the client is told so. The ambiguity that remains **while the host is alive and the connection fails** is resolved by the retained record. Not claimed: that a new host can prove effects **outside** what it owned (a persistent or external backend, data on an external cluster, the consumer's own state) disappeared; the host distinguishes loss of KESTREL-owned state from unknown external effects and leaves reconciliation to state inspection. Durable operation storage is a non-goal.

### 6.6 Terminal and recovery records

A closed session leaves a **terminal record** keyed by session identity: its final state and every operation's record, readable with the recovery secret registered before closure (no mutation). A lost close acknowledgment is recovered by `Operation.Get` through that authority, not by retrying with the owner credential the close revoked. After expiry the answer is `history-unavailable`, distinct from a confirmed failure.

## 7. Resource lifecycle and bounds

- **Lifetimes.** Connection: transient. Attachment: lease. Session: owned by its owner attachment; ends on explicit close, owner expiry or authoritative owner death (child mode).
- **Bounds** (C11), all advertised: records per session, sessions per principal, attachments per session, subscriptions per attachment, message and batch sizes, terminal-record count and retention. Reaching one **refuses** (`resource-exhausted`), never evicts a record that backs a retry.
- **Cancellation.** A command is cancelled by a separate cancel command on the operation (a mutation, like any other, with its own key); it never silently aborts one mid-flight.
- **Backpressure.** A subscription that falls behind retention ends with `observation-lost` carrying the requested and oldest cursors; a slow consumer never blocks mutations.

## 8. Adversarial BDD acceptance contracts

Executable Given/When/Then contracts for the host. Each can falsify the design; a contract that cannot be satisfied is a reason to change the design, not the contract.

| ID | Given / When / Then |
|---|---|
| AC-01 | Given a mutation (add a broker) whose acknowledgment is lost, when the client repeats it with the **same key and request**, then it receives the recorded result and **exactly one broker was added**. **Also:** (a) two concurrent copies of the same key yield one execution; (b) the client cancels the RPC or its deadline expires mid-execution, and a repeat returns the operation, which still completes |
| AC-02 | when the same key arrives with a **different request**, then it is refused `key-reused-with-different-request` and nothing executes. **Lifecycle commands (close, cancel) are included:** a close or cancel reusing the key of an ordinary mutation is refused and does not terminate anything, and a mutation reusing a close's key is refused |
| AC-03 | when a late duplicate of a long-completed operation arrives, then the recorded result is returned and the operation is **never re-executed** |
| AC-04 | Given two clients mutating **the same resource** with different keys and different requests, then one is admitted and the other is refused `busy`, explicitly and without a record; mutations on **independent resources** proceed together; no global total order is promised |
| AC-05 | when the backend returns an **uncertain** error, then the operation is `unresolved`, its resource stays locked, a conflicting command is refused `unresolved-conflict`, status by key says `unresolved`, and it is never reported as success; after resolution by inspection the resource is free |
| AC-06 | Given a command touching **several resources**, then it takes all its locks or none, and a command on any of them is refused while it is unsettled |
| AC-07 | Given the per-session record cap is reached, then a **new** key is refused `resource-exhausted`, **no record is evicted**, and every existing key is still answered |
| AC-08 | Given a refusal of any kind, then no host state changed and the backend was not called |
| AC-09 | Given a session close whose acknowledgment is lost, then the owner credential is revoked by the close, and the outcome is recovered through the **read-only recovery authority registered before closure**: `Operation.Get` returns the close result and the terminal record; after expiry, `history-unavailable` |
| AC-10 | Given a session creation whose response is lost, then repeating it with the same key returns the same session and the client's own secret still authorises it |
| AC-11 | Given a host restart, then a request naming the previous `hostInstanceId` is refused `host-restarted`, no resource of the previous instance is reported live, and the refusal distinguishes *KESTREL-owned effects ended* from *effects outside KESTREL's ownership unknown* |
| AC-12 | Given a revocation at host position *L*, then a command committed before *L* remains effective, a command after is refused `revoked`, and the subscription ends with a typed `revoked` event at *L* |
| AC-13 | Given a caller that only knows a session id, then every command and read is refused identically for unknown and forbidden sessions, with no state change and no existence signal |
| AC-14 | Given an owner whose connection drops, then its session survives until the lease expires; reconnecting before expiry resumes; after expiry the session is closed and a call gets `expired` |
| AC-15 | Given child mode, when the owning process is killed, then the host exits within the grace period and no host, sidecar or listener remains |
| AC-16 | Given a request for an action or phase the host does not support, then it is refused `unsupported` before any change; given an unknown **informational** event, a consumer using plain generated bindings ignores it, counts it, advances its cursor and the subscription continues; given an unknown subscription-ending signal or terminal state, the consumer's wait ends with a typed unrecognised result and never continues as if nothing happened; given a request that requires a feature the host lacks, it is refused before any change *[AC-16 revised at the G2 review of 2026-11-19, tiered rule of ADR-0017 section 3]* |
| AC-17 | Given an event stream that drops, then resuming from the last cursor delivers each event once and a lost range is reported explicitly, never as intact |
| AC-18 | Given a slow subscriber, then mutations are not delayed and the slow subscription ends `observation-lost`, not unbounded host memory |
| AC-19 | Given a hold release racing a cancel, then the host's order decides, both callers receive the **established** result, and the trace names the cause |
| AC-20 | Given a non-loopback listener without TLS, then the host refuses to start; given credentials where only the verifier is known, no call succeeds |
| AC-21 | Given a session at its operation-record cap, when its owner requests **cancellation or closure**, then the host still provides a safe, bounded termination path (from the slot reserved at creation), every previously admitted operation remains reconcilable by key or through the terminal record, a repeated close with a new key returns the established state, and no new mutation executes |
| AC-22 | Given the host is configured with record caps of **1 and 2**, then no existing record is ever evicted, a refused new operation never executes, and existing keys are still answered |
| AC-23 | Given session creation, then it requires a **provisioned principal's credential** (child mode: the launcher's) and is idempotent by a host-scoped key per principal; an unprovisioned or unauthenticated caller, or one presenting a self-chosen attachment secret, can create neither a session nor a principal |
| AC-24 | Given a principal at its **lifetime creation cap** (tested with small caps), then a new creation is refused `resource-exhausted` with the lifetime hint, creation records are never evicted, and earlier creation keys still return their sessions, including after those sessions have closed |
| AC-25 | Given the same logical request sent through two bindings that serialise it differently, then the host treats it as the same request for a retry; any semantic difference is refused as a different request |
| AC-26 | Given `Operation.Get`, then it is answered only to an attachment with the right permission within its session, to the principal for a creation key, or through the retained recovery authority; any other caller receives the same refusal as for an unknown key |
| **AC-DU1** | **Direct usability (Go, plain generated gRPC bindings, no helper library):** create a session, arm a rule, await an event from a cursor, repeat a mutation after a simulated lost acknowledgment and obtain the same operation, and close; the test contains no sequence, epoch or reconciliation logic |
| **AC-DU2** | The same journey in **Python**, with **independently generated** standard gRPC bindings and no KESTREL-specific helper, and the **same observable results** as AC-DU1 |
| **AC-DU3** | Given an `unresolved` outcome, a consumer on plain bindings can find the documented next step from the status and the error detail alone |

### 8.1 Three conformance suites, one set of behavioural contracts

KESTREL has **two public API surfaces**, and both are conformance-tested:

| Surface | Language | Purpose |
|---|---|---|
| **Direct Java API** (in-process) | Java (JUnit 5) | The **primary public programming API**: cluster lifecycle, scenario execution, faults, synchronisation, observations, outcomes and cleanup, without gRPC. Not merely an interoperability test |
| **Versioned remote gRPC API** | Go | Direct use through plain generated bindings (AC-DU1); a downstream consumer may use the same bindings in production |
| **Versioned remote gRPC API** | Python | Independent language-neutral interoperability (AC-DU2) |

The three suites derive their **behavioural expectations from the same Given/When/Then contracts** (this section and `api-workflows.md`), so Java and remote consumers cannot silently diverge: each contract has an identifier, each suite tags its tests with the identifiers it covers, and a check reports any contract that an applicable suite does not cover. The Go and Python suites verify **equivalent observable semantics**, accounting for the differences between in-process and remote execution (for example an in-process call has no lost acknowledgment, so the idempotency-key contracts apply to the remote suites; the Java suite covers the in-process equivalents). The mechanism for sharing the contracts (a language-neutral catalogue of identifiers and expectations in `docs/`) is a delivery detail, not an architectural layer.

### 8.2 Verification map: which tests verify which acceptance contract

This map was derived by reading the tests, not their names, on 2026-11-27 (#277). The contracts above are the design's acceptance criteria; the tests are written against the consumer-contract catalogue (`kestrel-tests/remote-go/contracts/contracts.tsv`, rows C01 to C217), which no test tags with an `AC-` id. The map is the bridge. It states what is verified, what is verified only in part, and what is not built, so that a passing suite is not read as more than it asserts. It changes no decision and no status: ADR-0017 remains the authority for what is Accepted, and the ADR index for how far it is implemented. A verified row is not a verified acceptance contract: the status below is of the contract.

How to read it:

- **Rows.** `Cnn` is a catalogue row. The Java suite is `HostContractTest` (`kestrel-host`, method `cnn_...`, over a scripted backend) and the Go suite is `kestrel-tests/remote-go/conformance` (function `TestCnn_...`, over the real kfake sidecar). Both implement every row under the same id; each suite fails if a row has no test or a test names no row. Rows **C01 to C138** are the baseline catalogue, and rows **C139 to C217** are the extensions accepted on 2026-11-27 (#280) as extensions of the Experimental, pre-1.0 `kestrel.remote.v1`; the rows are verified, which does not make an acceptance contract verified. The first-alpha classification of every clause is in `kestrel-roadmap.md` section 7.
- **Verified** means the Given/When/Then is asserted end to end by the rows named. **Partial** means some clauses are asserted and the clauses listed under "Not covered" are not. **Not built** means the host has no such behaviour, so no test can exist.
- **Reference models.** `kestrel-spikes/admission-model` is a bounded model outside CI (section 8A). It shows the rules are consistent; it never verifies the host and is cited only as design-level evidence.
- **Test readers.** Rows tagged "reader" assert how a consumer reads crafted wire messages through test-side reading code (`RemoteReader` and its Go counterpart). They verify the rule the schema and the readers share, not a shipped client library (there is none).

Summary: of 26 contracts, **6 Verified** (AC-03, 04, 07, 16, 21, 22), **18 Partial** (AC-01, 02, 05, 06, 08, 09, 10, 11, 13, 15, 17, 18, 19, 20, 23, 24, 25, 26) and **2 Not built** (AC-12, AC-14). The direct-usability contracts AC-DU1 to AC-DU3 are outside this map.

| AC | Status | Rows and tests that verify it | Not covered |
|---|---|---|---|
| AC-01 | Partial | The retry rule: C02 (session creation), C04 (`Operations.Get` by creation key), C10 and C11 (finish and close under a repeated key, the backend released once), C36 (arm), C57 (release), C21 and C51 (a retry of a key still in flight reads the operation as `PENDING` and never executes twice). The mutation: C139, a cluster mutation executed once per key, Java and Go (the Go test repeats the key after a second mutation and shows the broker was not made unavailable again). | The example of the contract is not tested: no test repeats a lost-acknowledgment **add-broker** and shows one broker added (C139 uses `set-broker-availability`; C216 adds a broker on a new endpoint but does not repeat its key). Clause (a), two concurrent copies of one key, is asserted for close, finish and arm (C21, C51) but not for a cluster mutation. Clause (b), the client cancels the RPC or its deadline expires mid-execution and a repeat returns an operation that completes, has no test: C49 cancels a **wait**, C71 kills the host. |
| AC-02 | Partial | C03 (create), C36 (an arm key reused by a different arm and by a disarm, nothing executes), C139 (a mutation key reused with another request), C121 (a request that differs only in a secret), C10 (a close under a finish's key is refused and terminates nothing), C22 (a finish under a close's key is refused, also at the record cap). The model has the full lifecycle matrix: `TestKeyedCloseCannotReuseAnOrdinaryMutationsKey`. | A close or cancel reusing the key of an **ordinary mutation**, and an ordinary mutation reusing a close's key, are not asserted against the host (only close and finish against each other, and arm against disarm). Cancel is not covered: the host has no operation-cancel command (C76 and C77 cover run creation and `CancelRun`). |
| AC-03 | Verified | C11 (a repeated close returns the established state, the cluster released once), C22 (a recorded key answers after the session ended and at the cap), C48 (a recorded arm key answers after the session ended), C16 (a recorded creation key answers at the cap), C139 Go (replay of a completed key after later mutations never re-executes). | "Long-completed" is ordering, not time: nothing is evicted, so there is no age at which a record could be lost, and no test waits out a duration. |
| AC-04 | Verified | C51 (two commands on one rule under different keys: the second is `busy`, retryable, with no record, and another rule is admitted while the first is in flight), C21 (two lifecycle commands), C52 (a conflicting command against an unresolved rule is `unresolved-conflict`). | The two "clients" are two connections presenting the same session credential. The cluster-mutation boundary is asserted for the unresolved case (C144), not for a concurrent `busy`. |
| AC-05 | Partial | C52 and C65 (an unresolved arm and release: the same key returns the unresolved record, the resource stays locked, a conflicting command is `unresolved-conflict` and creates no record, never a success), C144 (the same for a cluster mutation), C71 (a mutation in flight when the host dies is of unknown effect). | The last clause, "after resolution by inspection the resource is free", is **not built**: the host holds the boundary until the session ends, and C52, C65 and C144 assert that. There is no resolve command. |
| AC-06 | Partial | C51 (disarm-all is refused `busy` with no record while one rule is in flight), C52 (disarm-all is deliberately still admitted over an unresolved rule so that cleanup is possible). The model checks that an unsettled operation holds every boundary it needs (K6). | No test drives one ordinary command that needs several resources and shows it takes all its locks or none. C52 shows that the host intentionally admits disarm-all over an unsettled rule, which is narrower than "a command on any of them is refused while it is unsettled". |
| AC-07 | Verified | C16 (sessions created per principal, cap 2: a new key is `resource-exhausted`, every recorded key answers, the limit is advertised), C50 (operation records per session, cap 2), C22 (cap 1), C80 (run caps, nothing evicted or truncated). | None found. |
| AC-08 | Partial | The refusal asserts no record and no change in C06 (`unsupported`), C19 (invalid create), C44 and C45 (nothing armed, the backend not asked), C46, C50, C51, C140 and C141 (nothing executed), C74 and C127 (no run record, no backend session). The model checks it for every interleaving (K4). | There is no cross-cutting test over every kind of refusal; the property is asserted per row, for the refusals those rows produce. |
| AC-09 | Partial | The recovery authority registered before closure: C132 (the recovery credential alone reads the retained terminal close or finish operation of its session, and nothing before the session ended), C133 (it authorises nothing else, and a wrong secret, a session with no recovery verifier and no session all give one refusal), C134 (it cannot equal the session credential and no verifier or secret is ever returned). Java and Go. C11 and C12 (the operation records outlive the session). | Two clauses are **not built**. The close does not revoke the owner credential: C12 and C132 assert that the session credential **keeps reading** after the close, the opposite of the contract. `history-unavailable` after expiry does not exist: there is no expiry, no such error kind, and terminal records are never evicted (the bounds on terminal-record count and retention of section 7 are not built). |
| AC-10 | Partial | C02 (a retried creation returns the same operation and creates no second session), C04 (`Operations.Get` by creation key returns it), C03 (a different request under the key is refused), C07 (the session credential, chosen by the client, is what authorises the session). | No test creates, loses the response, retries and then uses the **client's own secret** on the returned session; that the secret still authorises is shown only by the other rows that open a session and use it. |
| AC-11 | Partial | C18 (a request naming another host instance is `host-restarted`, nothing created), C72 Go (a host started after another's death refuses the dead instance, answers `not-found` for its sessions, and replays none of its creation or session keys), C71 (host death). | The refusal does not **distinguish** KESTREL-owned effects ended from effects outside KESTREL's ownership unknown: its text says only that the earlier instance's sessions are gone and that nothing is inferred, and no test asserts the distinction. The Java suite cannot restart its own host (it relays; C71 Java). |
| AC-12 | Not built | None. | The host has no attachments, no revocation command, no host position at which a revocation takes effect, no `revoked` error kind and no `revoked` subscription event (`remote.proto`). ADR-0017 lists revocation among what is not built. |
| AC-13 | Partial | C05 (an unknown key, a wrong credential and an unknown session give one status, kind and hint on `Operations.Get`), C07 (a wrong session credential is the unknown-session refusal and the principal's secret does not confer session rights), C133 (one refusal across close, finish, arm, disarm, read and await, before and after the session ended), the witness read with a wrong credential (`aWitnessIsReadOnlyWithTheSessionCredentialAndAWrongOneIsTheUnknownSessionRefusal`), C73 (another consumer sees nothing of a session). | "Every command and read" is sampled, not exhaustive over the Faults, Cluster, Scenarios and State services. There is no permission model, so there is no *forbidden* session to hide behind an *unknown* one: the contract's second half has nothing to distinguish. |
| AC-14 | Not built | None. | The host has no owner lease, no attachment and no `expired` error kind. A session ends by close, finish, the loss of the host or the exit of the host's owner (standard input ends); a dropped connection changes nothing about it because the session is held by a bearer secret, not by a connection. |
| AC-15 | Partial | `HostMain` ends the host when its standard input ends, after releasing every cluster. The Go harness closes the host's input at the end of every test and requires exit status 0 within 30 seconds (`harness_test.go`, `host.stop`); C20 (the host leaves no cluster open at shutdown), C71 Go (a hard kill of the host: nothing listens, and the sidecar ends with it within its grace). `KfakeLauncherTest.aSidecarWhoseOwnerIsKilledTheHardWayExitsOnItsOwn` kills the sidecar's owner. | No test kills the **host's owner** hard and measures the host's exit against its configured grace; the stdin-end path is exercised by an orderly close and bounded at 30 seconds. A host whose owner is hung but alive does not close the pipe, a limit `HostMain` states. |
| AC-16 | Verified | C06 (a required feature the host lacks is refused before any change on every call that carries the field, guarded for the whole schema by `theHostRefusesAnUnknownFeatureOnEveryCallThatCarriesTheField`), C15, C44, C60, C74 (`unsupported` before any change), C13 (an unknown informational event is ignored, counted, the cursor advances), C14, C17, C33, C54, C67, C82, C89, C94, C108, C119 (an unknown ending signal or terminal state is unrecognised and never a pass). | The "consumer" is the test-side reader over crafted wire messages (see above), not a client library. |
| AC-17 | Partial | C08 (the stream starts with `Subscribed`, a cursor advances per event, a resume cursor is echoed), C35 and C37 (a replay cursor delivers the arming event first), C92 and C94 (the run-event stream: exactly the events after a cursor from a bounded window, gap-free sequences, a cursor older than the window is `observation-lost` naming the requested and the oldest retained cursor, never a silent skip). | The session observation stream is not tested for a dropped-and-resumed stream delivering each event once, nor for a lost range reported explicitly: the host maps a backend `ObservationLost` to a `Lost` message, and only the error mapping (`RemoteErrorsTest`) and the backend contract (`ObservationContract`) are tested, not the host's stream. |
| AC-18 | Partial | The per-session subscription cap: a second stream over the cap is `resource-exhausted` (`aSubscriberThatReadsNothingIsBackPressureNotMemoryAndASecondStreamIsRefusedAtTheCap`, which asserts only the cap despite its name), and C93 (the run-stream cap). The host grants stream credit as the client reads (`StreamSubscriber`). | A slow subscriber ending `observation-lost`, host memory staying bounded, and mutations not being delayed by it are **not asserted**. |
| AC-19 | Partial | C57 (a release is retained and repeatable, a second release returns the established outcome with one resolution), C58, C59, C68, C69, C70 (the trace names each cause: a release request, the loss of the connection, the close of the session), C69 (a later release after a discard returns the discard). | The race is not exercised: no test runs a release against a **cancel** concurrently, and the host has no cancel command for an operation. The tests establish the order sequentially and read the cause from the trace. |
| AC-20 | Partial | C07, C19 (credentials are verified against a stored verifier and a wrong one is refused), C121, C134 (no secret or verifier is returned or logged). | The host listens on loopback only and `HostOptions` has no non-loopback option, so "a non-loopback listener without TLS refuses to start" holds by construction and has no test; TLS on the host's own listener is **not built** (ADR-0017). No test presents a verifier's digest as a bearer credential to show that no call succeeds. |
| AC-21 | Verified | C50 (the cap is reached: arm, disarm and disarm-all are `resource-exhausted`, recorded keys still answer, a close is still admitted and releases every rule), C22 (at cap 1 a close under a new key answers statelessly, 50 repeats record nothing, a recorded key of another command is still refused), C16 (termination at the creation cap), C32 (reads take no record). | The reserved slot is an internal mechanism and is judged only by its effect. A `CancelRun` at a run cap is not asserted (C80 asserts the refusals). |
| AC-22 | Verified | Cap 1: C22, C32. Cap 2: C16, C50 (the backend armed exactly two rules: a refused operation never executed). No record is evicted and recorded keys answer. The model: `TestKeyedSmallCapsNeverEvictOrExecuteRefusedOperations`. | None found. |
| AC-23 | Partial | C07 (a missing or wrong principal credential is `unauthenticated` and creates nothing), C19 (a create without a valid verifier is refused), C02, C03, C04, C16 (a host-scoped creation key per principal is idempotent and bounded). | The host has **one** principal: its verifier is given by the launcher at start (`HostOptions.principalVerifier`). There is no provisioning of further principals, so "an unprovisioned caller can create no principal" has nothing to refuse, and per-principal scoping of creation keys is not tested with two principals. Attachment secrets are not built. |
| AC-24 | Partial | C16 (small cap: a new key is `resource-exhausted`, earlier creation keys still return their sessions, a close is still admitted, the limit is advertised), Java and Go. | The refusal's lifetime hint is not asserted, and no test re-answers a creation key after its session has **closed** (C16 retries before the close). |
| AC-25 | Partial | `FingerprintTest` (map order, concatenation ambiguity, topics and capabilities), C02 (the features a client states and the host instance it names are not part of the request), C86 (an explicit argument is a different request from its default), C126 (map order and default endpoint and security settings are one request), C121 (a secret enters identity only as a keyed digest). | No test sends one logical request through two bindings that serialise it differently (for example Java-built and Go-built bytes, field order, unknown fields, default against unset) to one host and compares the outcome. The suites run the same rows separately. |
| AC-26 | Partial | C04 (the principal reads a creation key), C05 (the same refusal for an unknown key and an unauthorised caller), C132 and C133 (the retained recovery authority reads only the terminal close or finish of its session, and every other caller gets the unknown-key refusal), the session credential reads its own records (C12). | "An attachment with the right permission" is **not built**: there are no attachments or permissions, so the session credential reads every record of its session. |

Slice 4a.3 of section 11 (attachments, permissions, revocation, lease, terminal and recovery records) is therefore delivered in part: the recovery credential and the terminal-record read exist; attachments, permissions, delegation, revocation and the lease do not. They are recorded under "What is not built" in ADR-0017.

## 8A. Validation against executable reference models

`kestrel-spikes/admission-model` (a standalone Go module outside the Gradle build; `go test ./...`) holds two models of the host's admission state machine, an adversarial network and a backend whose operations can end applied, not applied or uncertain. They are design validation, not production code, and know nothing of gRPC or the real host.

### 8A.1 The keyed model: the public contract (this revision)

Models idempotency keys, retained records with a per-session cap, atomic reservation, boundary locks over independent identity, request and boundary sets, uncertain effects, a lifecycle close that draws on a reserved slot, session end and host crash. Exhaustive space: 3 keys, 4 requests (two commands on one resource, one on another, one on both), cap of 2, one host crash, plus close commands: **160,241 states, no violation**; with **caps of 1 and 2** (the acceptance suite's small caps): **5,872** and **160,241** states, no violation, and the evicting host is caught at each; 1,000 seeded random schedules (8 keys, cap 5, 3 crashes, 120 steps): no violation. Lifecycle commands (close) take part in request-identity validation: the explorer also delivers a close under the key of an ordinary mutation, and a mutation under a close's key. (An earlier run without the close command explored 22,096 states; a review found that an earlier version of the model let a close reuse an ordinary mutation's key and be answered with that mutation's record without closing the session, which this version refuses and tests.)

| ID | Property |
|---|---|
| K1 | no operation executes twice, through retry, duplicate or interleaving |
| K2 | mutual exclusion per **true** conflict boundary (derived from the request, not the host's lock keys) |
| K3 | **a record is never evicted**: every admitted operation of the live instance is still recognisable |
| K4 | a refused command changes nothing |
| K5 | an uncertain or unapplied outcome is never reported as success |
| K6 | an unsettled operation holds every lock and every true boundary it needs |
| K7 | a key is answered only with the record of the same request, **lifecycle commands included** (a close and an ordinary mutation never share a record) |
| K11 | a close is reported as success only if the session actually ended |
| K8 | nothing executes after the session ended or for a previous host instance |
| K9 | mutation records never exceed the cap |
| K10 | **termination is never refused for capacity**: a session at its cap can still be closed, and earlier operations stay reconcilable |

**Teeth.** Twelve deliberately flawed hosts are each caught: evict-oldest-at-cap (K3, the unsafe retry window), key reuse treated as a retry (K7), releasing the boundary on an uncertain error (K6), non-atomic admission (caught as K8; **not** shown as a direct duplicate execution, K1), executing after session end (K8), a refusal that changes state (K4), a partial multi-resource lock (K6), locks keyed by request instead of resource (K2), an unresolved outcome reported as success (K5), ignoring the host instance (K8), **termination that needs a regular slot, so a session at its cap cannot be closed (K10)**, and **a close that reuses an ordinary mutation's key and is answered with that mutation's record (K7)**.

### 8A.2 The stream model: the earlier, internal alternative

The stream/sequence/epoch rule set (host-issued never-recycled streams, a settled-predecessor rule, epochs, retiring streams) was validated first and remains consistent: **49,951 states** (admission) and **6,169** (crash) exhaustive, 1,000 random schedules, thirteen flawed hosts caught, invariants I1-I10. It is **not** the public API (section 6.2).

### 8A.3 Status of the models, and limits

**The models are experimental design spikes, not part of KESTREL's runtime architecture and not a parallel implementation of the protocol.** They were written in Go for the standalone exercise; there is no architectural requirement for that language, and KESTREL's control plane is Java. Their purpose was to find protocol flaws before implementation, which they did. When the Java host is implemented, their **invariants and adversarial scenarios are translated into Java contract tests against the real admission implementation**; the models are not to be ported wholesale or to create an ongoing Go dependency for the Java control plane, unless their exhaustive exploration proves valuable beyond the design phase. The three uses of Go are distinct: the **kfake backend** (permanent), these **models** (not necessarily permanent), and the **Go gRPC conformance tests** (permanent, as tests).

Both models are bounded and small; they cover admission, retry recognition and conflict boundaries only. They do **not** model gRPC, clocks, quotas beyond the cap, lease timers, credential handling, event streams, session-owned effects beyond the crash rule or real backend behaviour. Passing shows the rules are consistent under every interleaving they can express, not that the real host implements them: that is the job of AC-01 to AC-20 and the direct-usability contracts. The models sit outside CI as experimental spikes; which bounded checks become mandatory before the implementation is accepted is decided at the implementation's acceptance.

## 9. W1-W19 mapping and decisions

### 9.1 Which foundation feature carries each workflow

| Feature | Workflows |
|---|---|
| Handshake-free versioning, capability refusal | W13 |
| Idempotency key, operation status, boundary locks | W2, W8, W11, W17 (mutations), W14 (submission) |
| Attachments, permissions, revocation, lease | W10 |
| Terminal and recovery records | W11, W14 |
| Event stream with resume cursor | W1, W4, W5, W6, W19 |
| Typed errors with `safeToRetryWithSameKey` and a hint | W7, W11 |
| Endpoint reporting per vantage point in the open result | W12 |
| Child mode and owner-death detection | W8, W10 |
| Host-owned scenario execution (4b, not designed here) | W7, W9, W14, W15 |
| Rule, hold, witness and topology resources (stages 2-3, not designed here) | W1-W3, W16-W18 |

Nothing in W1-W19 needed a special-purpose foundation operation.

### 9.2 Decisions

1. **gRPC**, with a separate versioned namespace and an authoritative protobuf schema: approved. No gateway now.
2. **No required client library.** The governing principle is the acceptance criterion: AC-DU1 to AC-DU3 are first-class. KESTREL publishes **generated bindings** (for Go, a module with **committed generated stubs**, consumable with no Gradle, Java or protobuf generation in a normal Go build, an explicit and documented exception to the rule for the sidecar's `internal/wire`), with a check that they are current, and a coordinated release story for host artifact, protocol version and bindings module (a nested Go module needs subdirectory-prefixed tags, which the Java-oriented release automation must support explicitly; this design creates no tag and publishes nothing). Convenience libraries may follow if useful; **none may carry correctness-critical machinery.** Conformance runs against the Java host with **plain generated bindings, independent of any helper**: **Go** and **Python** (settled for AC-DU2). **These tests are conformance tests, not architectural layers:** Java remains the only implementation language of KESTREL's domain, orchestration, scenario execution and remote host (and Go the language of the kfake backend), and neither the Go nor the Python test needs a KESTREL-specific SDK, scenario engine or business-logic layer. They demonstrate that any language with standard gRPC bindings can use KESTREL directly and safely.
3. **Retry safety by idempotency key** with retained records and refusal at the cap (6.3): accepted as the public contract (ADR-0017 section 6), validated against the keyed model. The stream/sequence/epoch protocol is retained as an internal alternative only.

### 9.3 Not decided here

Scenario definition and workload coordination (4b); the **numeric record cap** and the **lifetime creation cap** (4,096 records per session and 10,000 creations per principal are provisional benchmarks, not normative); the provisioning format for shared-mode principals; witness, topology and fault resources (stages 2-3); other exact parameters (lease, grace, retention); durable logs; TLS certificate management beyond "required for non-loopback"; authenticated principals with grants.

## 10. Placement, artifacts and architecture rules

- **Modules (as designed here; the built layout is `docs/ARCHITECTURE.md`):** `kestrel-adapters/remote` (the driving adapter implementing the remote protocol over `ExecuteScenario`, `OpenCluster` and the handle ports; the only module besides `adapters.grpc` allowed to touch gRPC and protobuf types), `kestrel-host` (launcher and main class), `kestrel-protocol/.../remote/v1` (the schema, authoritative for the wire), and published generated bindings.
- **Architecture rules to amend:** a second slice permitted to use gRPC and protobuf (the remote adapter) and its public package in `PublicApiBoundary`; protobuf stays out of the domain, application and scenarios.
- **Artifacts:** `kestrel-host` needs a verification entry in `kestrel-dist/build.gradle.kts`; nothing is published and no release or tag is made by this design.
- **ADRs:** ADR-0017 records the decisions; ADR-0016 supplies the semantics; ADR-0008 gains the host artifact and the bindings.

## 11. Staged slices for 4a (design only)

| Slice | Delivers | Acceptance contracts |
|---|---|---|
| 4a.1 | Host skeleton, child mode, ready line, owner-death detection, versioning and capabilities | AC-15, AC-16, AC-20 |
| 4a.2 | Session creation (host-scoped keys and quotas), idempotency keys, operation status, boundary locks, atomic reservation, uncertain handling, record cap with reserved termination slots, typed errors | AC-01 to AC-08, AC-10, AC-11, AC-21 to AC-25 |
| 4a.3 | Attachments, permissions, revocation, lease, terminal and recovery records | AC-09, AC-12 to AC-14, AC-26 |
| 4a.4 | Event stream with resume cursor, loss, backpressure; cancel and release race plumbing | AC-17 to AC-19 |
| 4a.5 | Published bindings, release coordination and the direct-usability suites on plain bindings in **Go and Python** (a plain-bindings Go test exists from 4a.2) | AC-DU1 to AC-DU3 |

A slice is an independently verifiable acceptance boundary, not necessarily a separate assignment or pull request (`docs/development/ai-workflow.md`). Their contracts are written first. **From the first slice that implements session creation and idempotent mutation, a plain-bindings test exercises it**, so usability problems surface early.

## 12. Risks and open items

- **The record cap is the one real bound on retry safety.** It is advertised and refuses rather than evicts, and mutations are infrequent in a test session. The **numeric default is open** (4,096 is a provisional benchmark, chosen from measurement later); if real use hits the cap, option D (host-issued handles) is the fallback. **Termination must never depend on spare capacity**: it is served from slots reserved at creation (6.3, AC-21).
- **Retained records live as long as the session.** A very long-lived shared session accumulates them; the cap bounds this, and a client can end the session.
- **`unresolved` places a documented obligation on the consumer** (wait, or inspect the resource). That is inherent: the host cannot know an effect the backend could not report; the API states it instead of hiding it in a library.
- **The reference models cover admission only.** The public contract is judged next by the host-level contracts and the direct-usability suite.
- **Single-host assumption.** A host crash loses all KESTREL-owned state by design; the API says so.
- **Security** is sized for a local or CI test host; a multi-tenant host would need option B.
- **Windows.** The spike ran on Windows/amd64, which CI does not exercise; child mode (stdin EOF, ready line) must be verified on every supported platform.
