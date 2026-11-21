# KESTREL — Milestone D Design Baseline and Capability Catalogue

**Project:** Kafka Edge-case Simulation, Testing & Resilience Evaluation Lab (KESTREL)  
**Baseline date:** 2026-11-20  
**Document status:** **D0 architectural directions approved; autonomous D0–D10 design, BDD, and implementation authorized; details remain subject to accepted ADRs and final human review**  
**Intended repository location:** `docs/design/milestone-d-design-baseline.md`  
**Purpose:** Preserve the design work already completed, establish a coherent Milestone D functional scope, and supply an actionable starting point for ADR reconciliation, complete API design, executable BDD specification, and autonomous implementation.

> **Status is intentionally precise.** The project owner approved the **direction of decisions DEC-D01–DEC-D20** and expressly authorized the repository-connected AI agent to **complete the designs, write executable BDD tests, implement the Milestone D target capabilities, and verify the result without an intermediate human review gate**. The agent may finalize remaining design details autonomously where consistent with accepted ADRs and project policies. It must document consequential choices and leave the completed work for final human review. The catalogue and test families are proposed starting material, not claims of implementation or conformance. No live repository/CI/GitHub verification was performed in preparing this document.

## 1. Executive intent

The project wants to settle *what KESTREL should do* comprehensively, design the Java and remote consumer APIs as coherent surfaces, and establish precise, executable BDD acceptance contracts **before implementing each corresponding behavior**. **There is no intermediate human approval gate.** The agent should perform the full sequence—repository audit, contract finalization, executable red tests, implementation, green verification and documentation—autonomously, preserving traceability and producing a final review handoff. Optimize for complete independently verifiable behavioral capabilities per human intervention, rather than issue count, PR count, or narrowly bounded code changes. The agent may finalize unspecified details and choose internal designs when consistent with accepted authority; it must not silently weaken requirements or fabricate evidence.

**Separation of concerns:**

- **Design completeness:** cover all anticipated D1–D10 capabilities, including feasible extensions.
- **Implementation scope:** selected vertical slices and their declared backend variants.
- **Release scope:** independent G6/alpha/stable release acceptance policy; Milestone D in its entirety is **not** an alpha prerequisite.
- **Proof:** an advertised capability is supported only when its required behavior and evidence are verified. A design intent is not an implementation claim.

### 1.1 Baseline provenance and authority

This document consolidates the capability catalogue, 20 design recommendations, and BDD approach developed in project discussion through 2026-11-20, informed by these supplied Project policy sources:

- `PROJECT_PRINCIPLES.md` — mission, evidence and correctness, backend independence, design coherence, development priorities.
- `ARCHITECTURE.md` — Java-owned semantics, Java and remote consumer boundaries, backend SPI, kfake sidecar, native Kafka data plane, lifecycle and observation invariants.
- `API_DESIGN.md` — whole-surface-first API design policy; the required semantic areas and review contents.
- `DEVELOPMENT_METHOD.md` — BDD and executable acceptance, AI-assisted implementation process, definition of done.

**Authority order:** current **Accepted** ADRs and repository policies control detailed semantics. Check the current ADR index and texts—not historical summaries—for statuses and implementation applicability. In particular examine ADR-0006 (observations), ADR-0007 (variant selection/compatibility), ADR-0008 (consumer API/distribution), ADR-0010/0011 (endpoints/topics), ADR-0012 (steps), ADR-0013 (response attribution), ADR-0014 (ClusterHandle) and ADR-0015 (fault model), plus any newer ADRs. Proposed ADRs are not binding. Reconcile any out-of-date wording in the policy files before treating these decisions as executable contracts.

Reported snapshot at the baseline date: G1/G3/G4/G5 accepted, G2 foundation accepted but not the full future API surface, G6 outstanding; core Java execution, child-mode gRPC host, fault and hold lifecycle, connection identity, selected state witnesses, and optional ORKA integration reportedly exist. B6 shared host deferred. Recent hold safety and session-close races need separate stabilization. **These are reported historical facts, not a current repository audit.**

### 1.2 Architecture boundaries

| Boundary | Ownership / constraint |
|---|---|
| Java domain/application core | Owns scenario/step semantics, faults, capability negotiation, observations, outcomes and orchestration. No dependence on Go/kfake, gRPC, ORKA or infrastructure types. |
| Public Java consumer API | Idiomatic in-JVM access to Java-owned semantics; not a wrapper around kfake internals. |
| Versioned remote consumer control API | First-class external access to **the same Java engine**, with explicit session/run identity, lifecycle, errors and evidence. |
| Backend SPI | Typed, session-scoped backend operations and capabilities. Backend mechanics remain behind ports. |
| Go kfake sidecar/internal wire | Initial backend implementation, not a second consumer API. No permanent maintained fork; preserve atomic local request-path actions. |
| Kafka data plane | Native Kafka client connections to advertised endpoints, not tunneled through remote control RPCs. |

## 2. Definitions and classifications

| Classification | Meaning |
|---|---|
| **T — Target** | Intended Milestone D functionality for this autonomous implementation assignment, subject to repository-grounded feasibility, explicit backend capability contracts, and executable evidence. **Not an alpha-release commitment.** |
| **E — Extension** | Must fit the domain/capability model; detailed implementation, exhaustive tests and scheduling may be deferred. |
| **X — Explicit exclusion** | Outside intended KESTREL contract absent a separate project decision. |
| **Inherited** | Already controlled by an Accepted ADR; this document cannot redefine it. |
| **Proposed detail** | Recommended semantic elaboration awaiting the applicable design/ADR review. |

Track implementation status independently (`NotStarted`, `Specified`, `Red`, `Implementing`, `Verified`, `Blocked`, `Deferred`) and only after repository verification. Never interpret a proposed `T` feature as verified.

## 3. Approved D0 architectural directions (DEC-D01–DEC-D20)

The **directions** below have project-owner approval. The agent is authorized to finalize signatures, matrices, state machines and implementation details consistently with accepted ADRs **without additional human design approval**. Document material decisions for final human review. Normative conflicts must be reconciled without silently overriding Accepted ADRs; isolate irreconcilable items and continue independent work.

### 3.1 State, faults and Kafka fidelity (D01–D08)

**DEC-D01 — Atomic topology mutation.** Each supported logical mutation has a declared atomicity boundary, validation rules and commit point. Invalid mutation must not leave a partial logical effect. Do *not* claim instantaneous metadata convergence at clients; cached metadata and in-flight requests may produce stale-leader/coordinator behavior. Atomic multi-mutation transactions are separate capability, not an assumed guarantee. **BDD emphasis:** invalid mutation has no partial effects; concurrent requests observe outcomes consistent with the declared commit point.

**DEC-D02 — Coordinator relocation precision.** Define distinct capabilities for targeted relocation of a known group/transaction coordinator versus global coordinator redistribution/rehashing. Never implement targeted relocation by silently substituting a broader weaker operation. Backend manifests identify the actual precision and affected identities. **BDD emphasis:** requested target changes without unintended scope expansion; unsupported precision rejects.

**DEC-D03 — Backend state fidelity.** Require authoritative, consistency-qualified state witnesses to prove log, producer, transaction, group-assignment and committed-offset invariants. Protocol observations and inferred state have different proof status. A backend may claim narrower capabilities but must not overstate semantics. **BDD emphasis:** observation of an acknowledgment or request is insufficient for a state-invariant pass.

**DEC-D04 — Fault composition.** Faults may coexist according to a defined effect model including target, phase, match budget, state mutation, response transformation, transport effect and terminal disposition. Determine compatible/conditionally compatible/conflicting/unsupported effects and ordering explicitly. Reject unsupported combinations; never guess precedence. Preserve existing hold safety, response attribution, close-before-drain and local atomicity. **BDD emphasis:** simultaneous matches, response hold + connection close, session-close races, conflicting transforms.

**DEC-D05 — Time and repeatability.** Use monotonic deadlines, event-driven waits, barriers, bounded retry and deterministic logical decisions. Do not rely on arbitrary sleeps or identical OS scheduling. Virtual/logical time is optional and capability-gated, not a universal prerequisite. **BDD emphasis:** timeouts, deadlines, release, cancellation, boundary cases and stable semantic invariants.

**DEC-D06 — Transaction fidelity.** Injecting transaction-related protocol errors does not imply support for actual transaction-state semantics. Claims about fencing, enrollment, EndTxn, commit/abort, offset atomicity and `read_committed` require coherent state and authoritative evidence. Reject unsupported models; preserve accepted `acks=0` semantics. **BDD emphasis:** ambiguous completion is not fabricated as success/failure; aborted records are not visible to read-committed clients when claimed.

**DEC-D07 — Group protocol families.** Design Classic, Consumer, Share, and Streams group semantics distinctly. Initial target: Classic and Consumer protocols. Share/Streams are extensions unless prioritized. Do not conflate Classic generations with Consumer member epochs, or OffsetCommit with Share-group acknowledgement. **BDD emphasis:** group-specific fencing, assignment transition and coordinator recovery.

**DEC-D08 — State/log witnesses.** Common typed witness contracts require authoritative source, state scope, consistency/observation point, completeness/truncation, identities and provenance. Do not derive log truth merely from request observations. **BDD emphasis:** insufficient or incomplete witness never proves exactly-once or absence.

### 3.2 Scenario language and external coordination (D09–D12)

**DEC-D09 — Scenario definitions.** Immutable, typed, declarative common scenario model with separately versioned portable serialization. Include sequence, bounded parallelism/repetition, conditionals, waits, barriers, typed actions and assertions, parameters, bindings, fragments, capability requirements, variant selection, deadlines and cleanup. Avoid a general-purpose/Turing-complete DSL or serializing Java closures.

**DEC-D10 — Parallel execution.** Structured concurrency with bounded independent branches, default all-branches-complete join semantics, fail-fast cancellation of unfinished siblings on unexpected failure, bounded cleanup and evidence collection. Optional explicit collect-all policy. Specify shared-resource conflicts, join results, cancellation and timeouts. Do not assume rollback of already applied Kafka effects.

**DEC-D11 — External client coordination.** Java/Go/external Kafka workloads use native Kafka data plane; scenario engine synchronizes via explicit signals, barriers and observations. Client-supplied completion is a synchronization claim, **not** authoritative proof of backend state. No arbitrary remote code execution.

**DEC-D12 — Java-local extensions.** Allow typed nonportable Java callbacks/workload integrations without redefining fault/evidence/outcome/lifecycle semantics or leaking closures into the portable scenario definition. Expose portability status explicitly.

### 3.3 Remote run ownership and failure (D13–D15)

**DEC-D13 — Identity/idempotency.** Server-assigned immutable run IDs; client-provided idempotency keys for creation, scoped to a session and bounded lifetime. Equivalent retry resolves to original run; reuse with conflicting canonical definition fails with typed conflict. Define cancellation/release idempotency separately, and reconcile unknown result after retention expiration.

**DEC-D14 — Host failure.** Never fabricate a `Passed` outcome on host termination. Separate recorded terminal engine outcomes, unavailable/lost run status and in-flight Kafka effect uncertainty. A supervising client may report an infrastructure problem without claiming unrecorded backend facts. Durable cross-restart resume is extension-only.

**DEC-D15 — Ownership.** One logical owner per session by default; authorized read-only observers and controlled delegation where supported. RPC transport connections are not owners. Preserve child host owner-death/cleanup semantics; avoid premature multi-tenant auth infrastructure. Define how shared-host mode could evolve separately.

### 3.4 Outcomes, evolution and proof (D16–D19)

**DEC-D16 — Seven outcomes and aggregation.** Retain `Passed`, `Failed`, `Invalid`, `Unsupported`, `Inapplicable`, `InfrastructureError`, `Cancelled`. Classify by processing stage and provable evidence, **not** arbitrary enum precedence:

| Condition | Provisional outcome |
|---|---|
| Definition violates contract | `Invalid` |
| Required capability unavailable | `Unsupported` |
| Valid definition has no applicable variant | `Inapplicable` |
| All mandatory assertions proved; required execution/cleanup complete | `Passed` |
| Required behavior conclusively disproved | `Failed` |
| Infrastructure prevents reliable determination | `InfrastructureError` |
| Cancellation prevents completion before a decisive result | `Cancelled` |

Clarify how a decisive failure and subsequent cancellation/cleanup failure aggregate; preserve independent diagnostics. Distinguish proof loss versus disproven expectations. Reconcile exact classification with ADR-0007/ADR-0012 and any accepted result policy.

**DEC-D17 — Independent compatibility domains.** Design Java source/binary compatibility, remote protobuf/gRPC compatibility, portable definition schema/semantic compatibility, and Kafka protocol/backend capability compatibility separately, preserving one Java-owned domain meaning. Adding enum/sealed-type variants is not always additive for consumers. Reject incompatible definitions rather than silently reinterpret.

**DEC-D18 — Precise backend manifests.** Machine-readable, testable support at applicable operation/API/version/protocol-family/target/phase/action/state/evidence/timing/variant granularity. Advertised capability implies semantically correct effects, required evidence and contract tests. Reject unsupported combinations with typed diagnostics; no weakening by fallback.

**DEC-D19 — Independent real-Kafka conformance.** Separate simulated-backend acceptance from real-Kafka comparisons. Record Kafka/client/backend versions, configuration, evidence, mismatches, inapplicable cases and limitations. A simulated fault need not have an identical real-Kafka analogue; do not claim verified parity without independent evidence.

### 3.5 Scope and delivery (D20)

**DEC-D20 — Separate design, implementation and release.** Catalogue-wide semantic design may be approved without promising all features in any release or backend. T = intended target, E = extension, X = exclusion. Implementation waves select cohesive capabilities and enable binding executable acceptance tests. Release gates remain independent. Complete work units are preferred over arbitrary small tickets/PRs.

## 4. Cross-cutting D0 contract catalogue

| ID | Concern | Proposed required contract |
|---|---|---|
| D0-01 | Stable identity | Host instance, session, run, step, broker, connection, request, fault rule, observation and evidence identities with explicit scope. |
| D0-02 | Ownership | Owner and lifecycle for every mutable resource, including clean close, owner-death and isolation. |
| D0-03 | Capability precision | Support by required operation, API/version, phase, target, action and constraints; avoid blanket booleans. |
| D0-04 | Capability rejection | Unsupported requirements are refused without silently downgraded execution. |
| D0-05 | Atomicity | Per-operation validation, effect boundary and partial-effect contract. |
| D0-06 | Fault lifecycle | Rule create/arm/match/apply/hold/release/expire/cancel/remove, with events and match budget. |
| D0-07 | Fault interaction | Compatible/conflicting/conditional/unsupported effects and explicit composition. |
| D0-08 | Time | Monotonic deadlines, bounded waits, event-driven synchronization. |
| D0-09 | Evidence integrity | Provenance, ordering, identity, causality where known, unknown attribution and loss. |
| D0-10 | Outcome integrity | Seven established outcome kinds; only `Passed` is successful verification. |
| D0-11 | Errors | Invalid, unsupported, inapplicable, Kafka error, failed expectation, infrastructure failure distinguished. |
| D0-12 | Cancellation | Precedence, in-flight semantics, release and cleanup obligations. |
| D0-13 | Cleanup | Idempotent and bounded; incomplete cleanup is visible, respecting accepted close-before-drain semantics. |
| D0-14 | Idempotency | Retried control actions do not unintentionally duplicate effects. |
| D0-15 | Repeatability | Reproduce conditions and decisions, not OS interleavings. |
| D0-16 | Backend independence | Domain not coupled to kfake, Go or transport. |
| D0-17 | API parity | Java and remote share meaning and evidence; idiomatic representations permitted. |
| D0-18 | Compatibility | Java, remote, portable schema and Kafka compatibility separate. |
| D0-19 | Resource bounds | Explicit limits for buffers, payloads, holds, run count, time, retained evidence. |
| D0-20 | Security | Sessions/resources isolated, remote payloads bounded, secrets redacted, no arbitrary remote code. |
| D0-21 | Evidence retention | Cursor, replay, truncation, expiration, host/session close and export semantics. |
| D0-22 | Evolution | Versioned scenario/remote semantics, rejection of incompatibilities and stable identity. |

**Mandatory D0 BDD themes:** unsupported capability has no side effects; conflicting fault rejected or handled by approved composition; cancellation cannot leave held requests indefinitely; cleanup failure is visible; evidence loss defeats false success; identical submission retry causes no duplicate run; Java/remote parity; concurrent session isolation; host loss never fabricates success; persisted result remains consistent with its evidence.

## 5. Complete Milestone D capability inventory

These IDs and classifications consolidate the earlier design catalogue. **They are proposed intent, not implementation or release claims.** Agent must reconcile names, IDs and boundaries against the actual roadmap/issues before freezing them.

### D1 — Cluster topology and atomic mutations

**Objective:** Control cluster topology and observe realistic client discovery and recovery.

| ID | Class | Capability / behavioral promise |
|---|---|---|
| D1-01 | T | Broker addition with explicit node identity, endpoints and coherent metadata visibility. |
| D1-02 | T | Broker removal/deactivation, affecting owned connections and topology per declared rules. |
| D1-03 | T | Broker restart preserving logical node identity while introducing new connection/lifecycle epochs. |
| D1-04 | T | Targeted partition leader relocation to eligible broker; appropriate metadata/leader epoch where supported. |
| D1-05 | T | Targeted group coordinator relocation with discovery/recovery implications. |
| D1-06 | T | Targeted transaction coordinator relocation where supported. |
| D1-07 | T | Global coordinator redistribution distinctly identified from targeted move. |
| D1-08 | T | Topic create/delete/recreate; distinct incarnation/identity and no accidental state inheritance. |
| D1-09 | T | Partition expansion preserving existing partitions and applicable state. |
| D1-10 | T | Per-operation atomic logical topology mutation or rejection without partial effect. |
| D1-11 | T | Coherent topology snapshot with brokers, topics, partitions, leaders and supported coordinator mappings. |
| D1-12 | T | Deliberately stale selected metadata responses without corrupting authoritative topology. |
| D1-13 | T | Defined concurrent topology mutation ordering/conflicts. |
| D1-14 | E | Replica/ISR assignments and transitions where a faithful model exists. |
| D1-15 | E | Preferred, controlled and unclean leader-election variants. |
| D1-16 | E | Atomic multi-operation topology transaction when backend can actually guarantee it. |
| D1-17 | E | Rack-aware placement and client-facing implications. |

**Key boundaries:** leader relocation does not guarantee instantaneous client convergence; targeted coordinator movement is not the same as global rehash; in-flight effects need a defined observation/commit-point model; no synthetic rollback of already-visible Kafka activity.

**BDD families:** `D1.B01` leader move during Produce; `B02` leader move during Fetch; `B03` stale metadata rediscovery; `B04` coordinator relocation during OffsetCommit; `B05` broker removal with active connections; `B06` restart/reconnect; `B07` topic recreation under live client; `B08` partition expansion under traffic; `B09` invalid mutation has no partial effect; `B10` competing concurrent mutation; `B11` session close during mutation; `B12` unsupported topology precision.

### D2 — Transport and connection faults

**Objective:** Reproduce transport-level failures without confusing their provenance with Kafka-level errors.

| ID | Class | Capability / behavioral promise |
|---|---|---|
| D2-01 | T | Refuse connection establishment for selected endpoint. |
| D2-02 | T | Close an established connection at an event/phase. |
| D2-03 | T | Abrupt termination/reset where distinguishable from ordinary close. |
| D2-04 | T | Stop reading inbound data while preserving declared connection behavior. |
| D2-05 | T | Suppress outbound writes without claiming response delivery. |
| D2-06 | T | Bidirectional blackhole until release/timeout/closure. |
| D2-07 | T | Stall input after declared byte/protocol boundary. |
| D2-08 | T | Stall output at declared byte/frame boundary. |
| D2-09 | T | Bounded controllable connect/read/write latency. |
| D2-10 | T | Event-driven and/or timed fault release and recovery. |
| D2-11 | T | Target one connection without affecting other connections to same broker. |
| D2-12 | T | Endpoint/broker-scoped targeting with explicit scope and ownership. |
| D2-13 | E | Partial-frame transmission with declared framing expectations. |
| D2-14 | E | Bandwidth caps/backpressure without exact OS packet guarantees. |
| D2-15 | E | Read/write half-close where supported. |
| D2-16 | E | Controlled invalid transport bytes/framing with separate malformed-protocol capability. |
| D2-17 | E | Seeded bounded jitter distributions and logged fault decisions. |
| D2-18 | E | Simulated network partition groups isolated from real host network effects. |

**Key boundaries:** distinguish request never received, received-not-applied, applied-with-lost-ack and acknowledged; TCP segments are not Kafka request boundaries; transport fault need not carry unique request attribution; do not accidentally disable control gRPC when targeting Kafka data-plane traffic.

**BDD families:** `D2.B01` close before request receipt; `B02` disconnect after state applied before ack; `B03` broker connection blackhole; `B04` recovery after release; `B05` partial response/disconnect; `B06` stalled read/deadline; `B07` independent connections; `B08` transport+Kafka fault composition; `B09` cancellation while stalled; `B10` broker removal during hold; `B11` retry after uncertain delivery; `B12` unsupported mechanics.

### D3 — Producer identity, idempotency and transactions

**Objective:** Verify producer retries, epochs, sequencing, fencing and EOS-related invariants with adequate state fidelity.

| ID | Class | Capability / behavioral promise |
|---|---|---|
| D3-01 | T | Observe/control producer ID and epoch under supported conditions. |
| D3-02 | T | Per-partition sequence progression and validation. |
| D3-03 | T | Duplicate idempotent Produce replay does not unintentionally append twice. |
| D3-04 | T | Out-of-order sequence conditions and `OUT_OF_ORDER_SEQUENCE_NUMBER` effects. |
| D3-05 | T | `UNKNOWN_PRODUCER_ID` and recovery. |
| D3-06 | T | Stale producer-epoch fencing backed by modeled identity state. |
| D3-07 | T | Produce applied, acknowledgment delayed/lost, client outcome ambiguous. |
| D3-08 | T | `InitProducerId` faults, retries and epoch transitions. |
| D3-09 | T | Transactional ID initialization and fencing. |
| D3-10 | T | `AddPartitionsToTxn`/partition enrollment semantics. |
| D3-11 | T | `AddOffsetsToTxn`/transactional offset commit semantics. |
| D3-12 | T | `EndTxn` hold, failure or lost response with state/evidence distinction. |
| D3-13 | T | Committed/aborted/open/unresolved transactional record visibility. |
| D3-14 | T | Transactional producer recovery after ambiguous commit/abort. |
| D3-15 | T | Coordinator movement during transactional operations. |
| D3-16 | E | Sequence/epoch exhaustion and boundary cases under specific Kafka semantics. |
| D3-17 | E | Competition between concurrent producers sharing a transactional ID. |
| D3-18 | E | Newer transaction API version/state-machine extensions when precisely verified. |

**Key boundaries:** protocol error substitution is not transactional-state fidelity; lost response is not evidence of failed mutation; successful Produce response alone is not an authoritative log witness; support for `acks=0` is inherited from current authoritative policy.

**BDD families:** `D3.B01` idempotent retry after response loss; `B02` duplicate identical producer ID/epoch/sequence; `B03` stale epoch fenced; `B04` unknown producer ID recovery; `B05` out-of-order error; `B06` producer initialization timeout; `B07` transactional fencing; `B08` commit applied/response lost; `B09` abort response lost; `B10` txn coordinator relocated during EndTxn; `B11` transactional output+offset invariant; `B12` read-committed excludes aborted records; `B13` txn witness unavailable; `B14` cancellation with unresolved transaction; `B15` backend lacking state fidelity.

### D4 — Consumer groups and coordination

**Objective:** Test membership, ownership, offsets, rebalance and recovery for protocol families independently.

| ID | Class | Capability / behavioral promise |
|---|---|---|
| D4-01 | T | FindCoordinator faults, stale coordinator discovery, rediscovery. |
| D4-02 | T | Classic JoinGroup/SyncGroup/Heartbeat/LeaveGroup state. |
| D4-03 | T | Classic generation transitions and stale-generation enforcement. |
| D4-04 | T | Member ID allocation/change/unknown-member behavior. |
| D4-05 | T | Heartbeat/session timeout and member expiry. |
| D4-06 | T | Rebalance triggered by membership/topology/coordinator conditions. |
| D4-07 | T | Faults during join, sync, assignment and rebalance recovery. |
| D4-08 | T | Static membership and instance fencing. |
| D4-09 | T | Eager assignment/revocation semantics. |
| D4-10 | T | Cooperative incremental assignment/handoff semantics. |
| D4-11 | T | OffsetCommit before/after-apply faults, ambiguous commits. |
| D4-12 | T | OffsetFetch errors, holds, rediscovery. |
| D4-13 | T | Authoritative committed offset/group/leader-epoch witnesses where modeled. |
| D4-14 | T | Consumer protocol heartbeat/broker-managed assignment independently of Classic. |
| D4-15 | T | Consumer member-epoch fencing and assignment transitions. |
| D4-16 | T | Protocol-specific group state observations and authoritative witnesses. |
| D4-17 | E | Group deletion and recreation. |
| D4-18 | E | Committed-offset retention/expiration. |
| D4-19 | E | Share-group membership, acquisition, acknowledgments, redelivery and locking. |
| D4-20 | E | Streams-group distinct coordinator/assignment semantics. |

**Key boundaries:** member epoch ≠ Classic generation; coordinator errors need not imply rebalance; assignment recovery requires ownership evidence; Share acknowledgments are not OffsetCommit; unsupported group protocol variants are explicitly unavailable.

**BDD families:** `D4.B01` OffsetCommit coordinator failure; `B02` relocation/rediscovery; `B03` heartbeat loss/session expiry; `B04` JoinGroup interrupted; `B05` SyncGroup response loss; `B06` stale generation commit; `B07` static member fencing; `B08` cooperative handoff; `B09` Consumer member epoch fenced; `B10` Consumer assignment recovery; `B11` OffsetFetch after relocation; `B12` ambiguous offset commit; `B13` assignment conservation; `B14` coordinator broker removed; `B15` missing group-state witness; `B16` unsupported protocol family.

### D5a — Response and protocol-message controls

**Objective:** Protocol-typed response modification, delays and suppression with precise state/response boundaries.

| ID | Class | Capability / behavioral promise |
|---|---|---|
| D5a-01 | T | Typed Kafka error substitution at supported response locations. |
| D5a-02 | T | Top-level/topic/partition/group/transaction scoped errors. |
| D5a-03 | T | Response delay preserving pre/post-state-application semantics. |
| D5a-04 | T | Response suppression with explicit non-delivery evidence. |
| D5a-05 | T | Response hold, release, timeout and safe lifecycle. |
| D5a-06 | T | Protocol throttle field and supported timing behavior. |
| D5a-07 | T | Selected stale/inconsistent metadata response views. |
| D5a-08 | T | FindCoordinator identity/error modifications. |
| D5a-09 | T | ListOffsets error/offset response controls consistent with declared state contracts. |
| D5a-10 | T | Fetch partition errors, watermark metadata and timing controls. |
| D5a-11 | T | Whitelisted schema-aware response field patching. |
| D5a-12 | T | Rule/request/connection/source-response provenance where attributable. |
| D5a-13 | E | Unknown tagged-field behavior for flexible versions. |
| D5a-14 | E | Explicit malformed response body capability. |
| D5a-15 | E | Invalid correlation information with appropriate unknown attribution. |
| D5a-16 | E | Deliberate record-batch checksum/encoding corruption. |

**Key boundaries:** typed transformations validated against API/version; state mutation must never be silently implied by response patching; conflicting changes rejected unless defined composition; preserve unknown attribution.

**BDD families:** `D5a.B01` scoped Produce error; `B02` scoped OffsetCommit error; `B03` stale leader metadata; `B04` FindCoordinator redirect; `B05` explicit response hold release; `B06` held response session closure; `B07` response mutation without state mutation; `B08` wrong API version field rejected; `B09` conflicting patches rejected; `B10` attribution unknown preserved.

### D5b — Fetch, log and storage state

**Objective:** Support reliable data-plane state witnesses and controllable storage/Fetch conditions.

| ID | Class | Capability / behavioral promise |
|---|---|---|
| D5b-01 | T | Authoritative bounded log/record state witness when supported. |
| D5b-02 | T | Log-start, log-end, high-watermark offsets with correct distinctions. |
| D5b-03 | T | Last stable offset where transactions are modeled. |
| D5b-04 | T | Record key/value/headers/time/offset/producer/transaction metadata where available. |
| D5b-05 | T | ListOffsets earliest/latest/timestamp behavior under modeled state. |
| D5b-06 | T | Offset-out-of-range from state or explicit supported fault. |
| D5b-07 | T | Controlled log suffix truncation and epoch consequences. |
| D5b-08 | T | Logical log-start advancement without requiring full retention engine. |
| D5b-09 | T | Fetch sessions: creation/incremental update/session ID+epoch mismatch/recovery. |
| D5b-10 | T | `read_uncommitted`/`read_committed` isolation when transaction state exists. |
| D5b-11 | T | Min-bytes/max-wait and bounded Fetch timing. |
| D5b-12 | T | Leader epoch state sufficient for supported divergence tests. |
| D5b-13 | T | Supported append/read/storage error injection with correct effects. |
| D5b-14 | T | Snapshot consistency/atomicity/versioning explicitly reported. |
| D5b-15 | E | Replica/follower reads and preferred-read-replica behavior. |
| D5b-16 | E | Time/size retention behavior. |
| D5b-17 | E | Compaction/tombstone visibility. |
| D5b-18 | E | Storage exhaustion/capacity failure. |
| D5b-19 | E | Compression, batch-version, timestamps and record-format variants. |
| D5b-20 | E | Replica log divergence and recovery. |

**Key boundaries:** LEO, HW and LSO are different quantities; assertions depend on witness source/completeness; truncated bounded state cannot prove global absence; transaction state and Fetch isolation must agree.

**BDD families:** `D5b.B01` exactly one append after retry; `B02` committed offset vs log position; `B03` log-start advanced; `B04` suffix truncation; `B05` leader epoch divergence; `B06` invalid Fetch session; `B07` read-committed with open txn; `B08` aborted records invisible; `B09` ListOffsets after topic recreation; `B10` concurrent append and witness snapshot; `B11` truncated bounded witness; `B12` log witness unsupported.

### D6 — Protocol compatibility and security

**Objective:** Test version-specific behavior and security failures without implying universal Kafka compatibility.

| ID | Class | Capability / behavioral promise |
|---|---|---|
| D6-01 | T | Coherent advertised ApiVersions range for supported Kafka APIs. |
| D6-02 | T | Fault applicability by API version and message structure. |
| D6-03 | T | Explicit unsupported API/version behavior. |
| D6-04 | T | Flexible request/response headers and tagged fields where supported. |
| D6-05 | T | Distinct protocol-family negotiation/profile selection. |
| D6-06 | T | Tested client versions/configurations in compatibility profile. |
| D6-07 | T | TLS-enabled data-plane endpoints where supported. |
| D6-08 | T | Controlled certificate, trust, hostname and handshake failures. |
| D6-09 | T | Supported SASL mechanisms and authentication lifecycle. |
| D6-10 | T | Invalid credentials, unsupported mechanism and authentication error scenarios. |
| D6-11 | T | Topic/group/transactional ID/cluster authorization failures. |
| D6-12 | T | Diagnostic evidence without credential/token/key leaks. |
| D6-13 | E | Reauthentication and credential rotation. |
| D6-14 | E | Malformed request headers, versions, lengths and bodies. |
| D6-15 | E | Compression compatibility across negotiated record formats. |
| D6-16 | E | Deliberately chosen legacy Kafka API version support. |
| D6-17 | E | Protocol downgrade under narrower advertised version ranges. |

**Key boundaries:** security failures must distinguish TCP/TLS/SASL/Kafka authorization layers; remote gRPC security is separate from Kafka data-plane TLS/SASL; don't advertise a schema version without corresponding behavior; do not leak secrets in evidence.

**BDD families:** `D6.B01` limited broker ApiVersions; `B02` unsupported API version; `B03` version-incompatible patch rejected; `B04` TLS certificate failure; `B05` SASL auth failure; `B06` topic authorization; `B07` group authorization; `B08` transaction ID authorization; `B09` secret redaction; `B10` malformed request bounded failure; `B11` compatibility mismatch; `B12` downgrade/recovery.

### D7 — Evidence, observations and oracles

**Objective:** Define reusable, truthful proofs of request, fault, recovery and state invariants.

| ID | Class | Capability / behavioral promise |
|---|---|---|
| D7-01 | T | Request observations with API, version, target, identity and supported fields. |
| D7-02 | T | Response observations with error scope and completion/delivery status. |
| D7-03 | T | Rule arm/match/apply/release lifecycle observations. |
| D7-04 | T | Connection identity, lifecycle and close reason observations. |
| D7-05 | T | Topology transitions for broker/leader/topic/coordinator where modeled. |
| D7-06 | T | Authoritative state witness provenance and snapshot guarantees. |
| D7-07 | T | Causal correlation where proven; explicit unknown attribution otherwise. |
| D7-08 | T | Bounded observation filters/cursors with gap/truncation signals. |
| D7-09 | T | Fault-applied oracle, not merely fault-armed oracle. |
| D7-10 | T | Request/response count, error, selected ordering assertions. |
| D7-11 | T | Bounded eventual recovery oracle with declared predicate/deadline. |
| D7-12 | T | Negative assertions over complete bounded observation intervals. |
| D7-13 | T | Authoritative state count/offset/identity/transition invariant oracle. |
| D7-14 | T | Idempotency/no-duplicate oracle under defined producer state. |
| D7-15 | T | Group assignment/epoch/offset recovery oracle. |
| D7-16 | T | Transaction state and visibility oracle. |
| D7-17 | T | Explicit insufficiency when required evidence is absent/lost/ambiguous. |
| D7-18 | T | Structured evidence export with provenance and assertion reasoning. |
| D7-19 | E | Bounded temporal predicates (before/after/until/always) under explicit event semantics. |
| D7-20 | E | Cross-run/variant comparisons without assuming identical interleaving. |
| D7-21 | E | Pluggable Java oracles preserving evidence contracts. |
| D7-22 | E | Differential oracle against independently observed real Kafka. |

**Key boundaries:** only `Passed` means successful verification; absence of an observed event is not proof of absence without complete observation; request order alone is not causality; Kafka acknowledgment is not an arbitrary storage witness; distinguish conclusive failure from unprovable result.

**BDD families:** `D7.B01` fault actually applied; `B02` armed but never matched; `B03` recovery before deadline; `B04` recovery deadline failed; `B05` negative oracle complete window; `B06` observation loss prevents false pass; `B07` unknown attribution preserved; `B08` exactly one append witnessed; `B09` group assignment recovered; `B10` aborted txn visibility; `B11` contradictory evidence not pass; `B12` evidence cursor detects loss; `B13` multiple oracle aggregation; `B14` retention access contract; `B15` result contains diagnostic provenance.

### D8 — Scenario language and composition

**Objective:** One coherent, typed Java-owned execution language for reproducible multi-step resilience scenarios.

| ID | Class | Capability / behavioral promise |
|---|---|---|
| D8-01 | T | Scenario definition with topology, requirements, steps, assertions, parameters, deadlines. |
| D8-02 | T | Definition validation of types, references, bounds and compatible operations without side effects. |
| D8-03 | T | Typed parameters, constraints, defaults where appropriate. |
| D8-04 | T | Explicit ordered steps. |
| D8-05 | T | Bounded structured parallel branches with join/cancel policy. |
| D8-06 | T | Conditional branches based on typed available results/evidence. |
| D8-07 | T | Bounded repetition by iteration and/or deadline. |
| D8-08 | T | Event-driven waits for supported observable predicates. |
| D8-09 | T | Barriers for branches and external Kafka workloads. |
| D8-10 | T | Fault create/arm/await-match/release/remove steps. |
| D8-11 | T | Topology mutation steps with same domain semantics as direct control. |
| D8-12 | T | Reusable oracle/assertion steps declaring evidence obligations. |
| D8-13 | T | Named parameterized fragments with typed interfaces and ownership. |
| D8-14 | T | Typed runtime bindings between steps, no ambiguous global mutable variables. |
| D8-15 | T | Variant selection per accepted compatibility/capability contract. |
| D8-16 | T | Per-step outcomes, evidence, failure/cancellation reasons. |
| D8-17 | T | Deterministic scenario result composition from step results. |
| D8-18 | T | Bounded owned-resource cleanup on all terminal paths. |
| D8-19 | T | Definition identity, version, parameters and selected capability provenance. |
| D8-20 | E | Subscenario invocation and nested evidence/resource composition. |
| D8-21 | E | Bounded scenario parameter matrices as independently identifiable runs. |
| D8-22 | E | Published, reusable versioned scenario catalog. |
| D8-23 | E | Java-local nonportable extension actions without changing portable semantics. |

**Key boundaries:** no arbitrary remote code/Java closure serialization; per-step state transitions; validation before side effects; shared resource conflicts; bounded joins; failure propagation does not undo applied Kafka effects; client signals != authoritative evidence.

**BDD families:** `D8.B01` sequential fault/recovery; `B02` parallel producer and consumer; `B03` wait on observed request; `B04` barrier external action; `B05` conditional by evidence; `B06` bounded successful retry; `B07` retry deadline exhaustion; `B08` parameterized fragment; `B09` invalid fragment binding; `B10` preflight unsupported; `B11` failed dependency stops downstream; `B12` cancel siblings; `B13` cleanup after failed assertion; `B14` incomplete cleanup reflected in result; `B15` variant selection; `B16` aggregation preserves evidence; `B17` concurrent run isolation; `B18` definition provenance.

### D9 — Portable and remote scenario execution

**Objective:** Remote consumers submit/control/inspect runs against **the same Java engine** through versioned remote control.

| ID | Class | Capability / behavioral promise |
|---|---|---|
| D9-01 | T | Versioned portable typed definition schema distinct from arbitrary code. |
| D9-02 | T | Side-effect-free remote validation with typed diagnostics. |
| D9-03 | T | Preflight capabilities against backend/variant. |
| D9-04 | T | Stable identifiable run creation with explicit ownership. |
| D9-05 | T | Asynchronous run start and lifecycle transitions. |
| D9-06 | T | Query run status and step progress. |
| D9-07 | T | Cancel run with consistent cleanup/outcome semantics. |
| D9-08 | T | Retrieve terminal outcome, assertions and evidence references. |
| D9-09 | T | Live observation stream with cursor, order and loss semantics. |
| D9-10 | T | Bounded retained observation replay on reconnect. |
| D9-11 | T | Idempotent submission key and typed conflict. |
| D9-12 | T | Multiple authorized remote clients without unintended cross-session effects. |
| D9-13 | T | Host/session/run ownership and access scopes. |
| D9-14 | T | Domain-preserving typed remote error mapping. |
| D9-15 | T | Incompatible remote/schema versions rejected before effects. |
| D9-16 | T | Host failure semantics distinguish unknown state and recorded terminal outcome. |
| D9-17 | T | Bounded result/evidence retention, expiration behavior. |
| D9-18 | T | Concurrency, duration, payload and stream resource limits. |
| D9-19 | T | External Kafka workload signal/barrier coordination. |
| D9-20 | E | Advanced multi-tenant shared host/quotas/authorization once deferred B6 authorized. |
| D9-21 | E | Persisted/durable run recovery across host restart. |
| D9-22 | E | Remotely published versioned scenario catalog. |
| D9-23 | E | Client CLI/SDKs with no independent scenario engine. |
| D9-24 | E | Artifact-backed immutable run provenance. |

**Key boundaries:** transport connection != ownership; remote disconnect need not cancel run; host death must not create false `Passed`; retention/idempotency scopes defined; the backend control wire is not public.

**BDD families:** `D9.B01` submit/validate/execute/get result; `B02` invalid definition has no effects; `B03` unsupported during preflight; `B04` repeated key one run; `B05` key/content conflict; `B06` live observation stream; `B07` resume after reconnect; `B08` retention expired; `B09` cancel active; `B10` cancel completed; `B11` client disconnect midrun; `B12` child host death; `B13` two isolated consumers; `B14` remote domain error parity; `B15` schema incompatible; `B16` limit exceeded; `B17` Java/remote parity; `B18` result after session close; `B19` external barrier; `B20` shared-host unsupported when deferred.

### D10a — Real-client and Kafka conformance validation

**Objective:** Prove client behavior and distinguish simulated backend correctness from actual Kafka conformance.

| ID | Class | Capability / behavioral promise |
|---|---|---|
| D10a-01 | T | Official Java client producer/consumer/admin/transactional acceptance scenarios. |
| D10a-02 | T | franz-go client coverage for applicable same semantics. |
| D10a-03 | T | Deliberate pinned client version matrix. |
| D10a-04 | T | Explicit client retry, timeout, isolation, idempotency, group and assignment config. |
| D10a-05 | T | Reusable cross-client semantic scenarios where comparable. |
| D10a-06 | T | Independently run comparable scenarios against real Kafka. |
| D10a-07 | T | Report matches/mismatches/inapplicable/unsupported/evidence limits. |
| D10a-08 | T | Reproducible CI fixture and artifact versions. |
| D10a-09 | T | Regression coverage for generic clients and existing ORKA shadow integration. |
| D10a-10 | E | librdkafka/Confluent C or C++ client validation. |
| D10a-11 | E | Python, Node and Rust clients as justified. |
| D10a-12 | E | Reproducible differential fuzzing. |
| D10a-13 | E | Scenario startup and scaling characterization (not full Kafka benchmarking). |

**Key boundaries:** client successful run alone is not proof of backend Kafka fidelity; deliberately simulated behavior may have no identical real-Kafka counterpart; client version/configuration is test input; conformance gaps must be reported.

**BDD families:** `D10a.B01` idempotent retry across Java/franz-go; `B02` coordinator recovery across two clients; `B03` client variant; `B04` API version mismatch; `B05` simulated vs real offset invariant; `B06` simulated vs real transaction visibility; `B07` version-specific failure; `B08` inapplicable comparison; `B09` report artifact/config provenance.

### D10b — Backend fidelity and hardening

**Objective:** Verify advertised backends and keep internal limitations from defining public contracts.

| ID | Class | Capability / behavioral promise |
|---|---|---|
| D10b-01 | T | Precise backend capability manifest. |
| D10b-02 | T | Shared contract suite for advertised capabilities. |
| D10b-03 | T | Unsupported-operation rejection without silent fallback. |
| D10b-04 | T | Backend implementation/upstream kfake build provenance. |
| D10b-05 | T | Upstream kfake integration without maintained private fork. |
| D10b-06 | T | Backend-local atomic matching/effects in Kafka request path. |
| D10b-07 | T | Start/readiness/shutdown/crash/owner-death cleanup robustness. |
| D10b-08 | T | Concurrency stress of requests, connections, rules, holds and sessions. |
| D10b-09 | T | Bounded goroutines/threads/connections/state/evidence/holds. |
| D10b-10 | T | Deterministic fault decisions and repeatable semantic regressions. |
| D10b-11 | T | Capability rejection explanation and exact incompatibility diagnostics. |
| D10b-12 | T | State witness: authoritative vs observation-only contract. |
| D10b-13 | T | Unsafe fault combinations/ambiguous attribution do not create invalid effects. |
| D10b-14 | E | Minimal second adapter backend to prove SPI independence. |
| D10b-15 | E | Property-based state-machine testing. |
| D10b-16 | E | Bounded reproducible Kafka protocol fuzzing. |
| D10b-17 | E | Optional backend-controlled logical time. |
| D10b-18 | E | Backend fault self-tests validating infrastructure classification. |

**Key boundaries:** manifest is verified guarantee, not a feature wishlist; no cross-process synchronous callback into Kafka request critical section; crash cannot fabricate pass; no weakening public API to kfake implementation shortcuts.

**BDD families:** `D10b.B01` manifest contract matches behavior; `B02` unsupported rejection; `B03` backend crash active run; `B04` owner death cleanup; `B05` request attribution under concurrency; `B06` sessions isolated; `B07` saturated observation buffer; `B08` held response and shutdown; `B09` resource cleanup cancelled; `B10` alternative backend contract; `B11` backend extension does not leak public; `B12` atomic fault application; `B13` repeated invariant stability.

## 6. Proposed shared consumer-domain model

**Design sketch only — not final Java signatures or protobuf schema.** The purpose is to stress the entire API shape *before* implementation creates isolated endpoints. Java and remote APIs expose a single Java-owned domain execution model.

### 6.1 Domain concepts

| Concept | Responsibility / identity |
|---|---|
| `ScenarioDefinition` (conceptual) | Immutable versioned topology requirements, parameters, steps, assertions, deadlines, portability metadata. |
| `ScenarioPlan` | Side-effect-free validated/preflighted executable interpretation, selected variant and capability requirements. May be ephemeral. |
| `ScenarioRun` | Immutable run ID, owning session/host identity, lifecycle, active steps, evidence and terminal outcome when known. |
| `Step` | Typed action/control-flow/assertion with stable ID, dependencies, resources, result and evidence. |
| `ResourceScope` | Explicit owner and cleanup obligations for rules, holds, barriers, topology mutations and other owned state. |
| `FaultRule` / `FaultEffect` | Matching predicate, phase, application semantics, budget and lifecycle. |
| `CapabilityRequirement` / `CapabilityManifest` | Precise operation/phase/API/version/target/evidence constraints and backend support. |
| `Observation` / `Evidence` | Event identity, source, scope, order, causality/attribution when proven, completeness and retention. |
| `StateWitness` | Authoritative backend state attestation with consistency and provenance. |
| `OracleEvaluation` | Predicate/expectation, supporting evidence, determination and diagnostic explanation. |
| `ScenarioOutcome` | Existing seven outcome kinds plus structured diagnostic/evidence data. |
| `ExternalSignal` | Application-owned synchronization assertion; **not** authoritative state witness. |

### 6.2 Expected control workflows

1. **Local Java:** construct immutable definition → validate and preflight → create/start run → coordinate client activity via supported signals/barriers → observe status/evidence → await terminal result → cleanup.
2. **Remote client:** negotiate schema and host capability → validate portable definition → submit with idempotency key → start/observe → reconnect and replay bounded events if necessary → cancel or await terminal result → retrieve evidence/outcome.
3. **Direct control:** create session → mutate supported topology or arm faults using current public operations → observe/write/cancel/close; define which operations can be represented as scenario steps without semantic duplication.
4. **Unsupported backend:** preflight identifies the unsatisfied requirement with exact dimensions → no run side effects → `Unsupported` where authorized by existing outcome contract.
5. **Host dies:** client differentiates an already recorded terminal result from an unreachable/unresolved run; Kafka state is not invented.
6. **Concurrent consumers:** multiple observers may read authorized state; an unrelated session cannot mutate or destroy another owner's resources.

### 6.3 Conceptual execution state model

Do not assume these exact labels are final; reconcile with ADR-0012 and implemented run state.

```text
Definition --validate--> Validated Plan --create--> Created Run --start--> Running
      |                      |                   |                   |
      +--Invalid------------+--Unsupported------+                   +--Terminal Outcome
                             +--Inapplicable                          +--Cancellation/Cleanup
                                                                    +--Infrastructure Error

A remote observer may instead see "Unreachable/Unknown" without an authoritative
engine-terminal result after host loss; that is a control-plane observation, not
an invented ScenarioOutcome.
```

### 6.4 Proposed core control operations (not signature commitments)

| Semantic operation | Java consumer surface | Remote consumer surface | Notes |
|---|---|---|---|
| Validate definition | Typed validation/preflight method | Versioned validate request/result | No backend or resource side effects. |
| Create/start run | Run handle and asynchronous start | Idempotent create/start RPC(s) | Define equivalence and retry boundaries. |
| Query run | Run state/result access | Get run status/result | Consistent lifecycle semantics. |
| Observe evidence | Bounded query/stream | Cursor query/stream | Explicit truncation, replay and identity. |
| Cancel/close | Cancel and scoped cleanup | Cancel/close RPC(s) | Separate cancellation from already recorded terminal outcome. |
| Topology control | Typed domain operation | Typed RPC translation | Same atomicity and evidence contract. |
| Fault lifecycle | Typed rule/control | Typed RPC translation | Same matcher, phase and release semantics. |
| External synchronization | Signal and barrier | Typed signal/barrier operation | External client assertions do not become backend proof. |

### 6.5 API design must explicitly settle

- Definition schema version, canonicalization and idempotency equivalence; identify parameters included in content hash.
- Operation identity, retry semantics, deduplication window and retention-expired behavior.
- Side-effect-free validation versus execution-time capability loss.
- Run and step status transitions, mutual exclusion, terminal outcome immutability and observation snapshots.
- Live cursor vs replay cursor and observation gaps caused by bounded buffers.
- Lifecycle and owner-death precedence, including held Kafka responses and process failures.
- Bounded parallel execution, conditionals, fragments, runtime bindings and aggregate result.
- Serialization mapping for unknown future/unsupported operations and extensibility.
- Which Java callbacks are nonportable and how Java consumers integrate them without an alternate engine.
- Scope of session access control for child and future shared host modes.
- Compatibility with current `ClusterHandle`, fault model, observation ring and remote API rather than parallel APIs.

## 7. Detailed fault composition requirements (DEC-D04)

The following is a **proposed matrix design**, not yet a settled complete pairwise matrix. The agent must inspect actual fault model/ADRs and produce the final compatibility matrix and executable examples.

| Effect category | Examples | Main composition question |
|---|---|---|
| Authoritative state action | apply Produce, change topology, advance log state | Which effects can mutate a shared state boundary, and what is atomic? |
| Response transformation | typed Kafka error, partition field patch, throttle | Can distinct fields compose; who owns final schema validation and response provenance? |
| Response terminal disposition | write, suppress, hold then write, close | Only one final disposition should be applied unless an explicit ordered combination is meaningful. |
| Transport control | read stall, write stall, blackhole, close/reset | Which controls compose by direction/connection; how does close resolve outstanding holds? |
| Temporal control | delay, hold/release, deadline | Define precedence of deadline, explicit release, session close and broker removal. |
| Scope/match budget | first N, persistent, connection-scoped, partition-scoped | Match counting must be atomic and consistent when rules overlap or connections are ambiguous. |
| Observations | RuleMatched, FaultApplied, ResponseWritten, ConnectionClosed | Events must only be emitted when substantiated; no contradictory request attribution. |

**Proposed invariants:**

- Preflight rejects statically known incompatible compositions. Runtime detects context-dependent conflicts without fabricating effects.
- Request matching/application that must be atomic remains backend-local; Java does not synchronously decide in the data-plane request path.
- Rules have explicit match/application accounting, and a rule expiring without application is not recorded as an applied fault.
- After session close or broker removal, no held response can be written contrary to the accepted closure semantics.
- Rule removal, release, timeout and cancellation are idempotent or return a typed already-terminal state as defined by the common contract.
- A fault tied to an ambiguous request cannot manufacture a definitive request-level ResponseWritten/ConnectionClosed event.

## 8. Outcome classification and evidence algorithm (DEC-D16)

**Proposed stage-based model, subject to accepted-ADR reconciliation:**

1. **Definition validation:** invalid types/steps/references/limits → `Invalid`, without side effects.
2. **Capability and variant preflight:** missing required support → `Unsupported`; well-formed definition with no applicable selected variant → `Inapplicable` according to accepted selection policy. Specify ordering when both conditions appear.
3. **Execution:** collect authoritative step results, fault events, observations, witnesses, assertion determinations and cleanup diagnostics.
4. **Aggregation:** `Passed` requires substantiated mandatory assertions plus complete required execution and cleanup. A conclusively failed assertion → `Failed` (subject to authoritative lifecycle precedent). Cancel before decisive completion → `Cancelled`. If infrastructure makes a reliable determination impossible → `InfrastructureError`; keep underlying effects marked unknown.
5. **Immutability:** a recorded terminal result does not mutate retroactively merely because an observer later disconnects. Late diagnostics must not invent contradictory success.

**Critical distinction:** `Failed` means evidence disproves a requirement; missing/lost evidence may mean the requirement cannot be evaluated. Do not turn loss or uncertainty into `Passed` or automatically into `Failed` without a contract establishing such classification.

**Aggregation test matrix to finalize:**

| Situation | Required conclusion |
|---|---|
| Valid scenario, supported, all mandatory assertions proved, required cleanup succeeds | `Passed` |
| Invalid definition plus unavailable backend | Definition-stage `Invalid`; no execution; exact precedence verified against ADRs |
| Unsupported operation at preflight | `Unsupported`; no side effects |
| No applicable variant | `Inapplicable` per variant contract |
| Conclusive invariant violation | `Failed`; preserve evidence |
| Requested fault never matched but scenario requires application | Assertion cannot pass; classify according to executed expectation |
| Required evidence lost before evaluation | Not `Passed`; classify reliable-inference failure appropriately |
| Cancellation before proof | `Cancelled` absent earlier decisive result |
| Conclusive failure then cancellation | Must never become `Passed`; preserve primary failure and cancellation |
| Infrastructure fails during witness collection | `InfrastructureError` when it precludes a reliable verdict; record known facts |
| Assertion passed but required cleanup failed | Not `Passed`; classify and retain asserted facts + cleanup failure |
| Partial/parallel branch failure plus sibling cancellation | Central, deterministic outcome with branch evidence |
| Host lost with no recorded result | Remote status unknown/unreachable; no invented engine-terminal outcome |
| Host lost after durable/available recorded terminal result | Preserve recorded outcome within retention contract |

## 9. Capability and compatibility model (DEC-D17/18)

### 9.1 Capability dimensions

| Dimension | Examples / guarantee |
|---|---|
| Domain operation | inject fault, move leader, read state, execute scenario, assert recovery |
| Kafka API/version | Produce vX, Fetch vY, OffsetCommit vZ; exact ranges confirmed from protocol source |
| Protocol family | Classic, Consumer, Share, transaction, security mechanism |
| Target scope | cluster, broker, topic, partition, group, transactional ID, connection, request |
| Phase | before processing, after application, before response write, in transport path |
| Effect | typed error, close, suppress, hold, release, mutate, observe, corrupt |
| State/evidence prerequisite | producer state, transaction state, group state, authoritative log witness |
| Constraints | maximum matches, duration, concurrency, ordering or timing precision |
| Backend/variant | supported implementation/version/profile; distinguish compatibility selection from capability support |

Not every dimension applies to every operation; absent irrelevant dimensions are preferable to meaningless wildcards. Capability advertisement must be tied to executable backend contract evidence.

### 9.2 Versioning responsibilities

- **Java:** source/binary compatibility and evolution policy, including enum/sealed hierarchy hazards.
- **Remote gRPC:** schema compatibility, unknown fields, typed errors, wire behavior and RPC evolution.
- **Portable definition:** schema version and semantic meaning, explicit unsupported/breaking interpretation.
- **Kafka protocol/backend:** per API/version/feature/protocol family and backend support/variant.

### 9.3 Kafka families in the full design

Cluster discovery (ApiVersions/Metadata/FindCoordinator); Produce and producer identity; Fetch/ListOffsets/Fetch sessions; Classic coordination; Consumer coordination; transactions and transactional offsets; topic and log administration; TLS/SASL/authorization; extension Share groups and Streams groups. This is a **taxonomy**, not a blanket promise to implement every Kafka API or version.

## 10. Representative expanded BDD acceptance examples

These examples make selected scenario families more concrete. They are **illustrative drafts**: an agent must adapt precise preconditions, API versions, expected evidence/outcome and existing ADR semantics before making them binding executable tests. Avoid arbitrary sleeps and insufficient proof.

### D1.B01 — Targeted leader relocation

```gherkin
Scenario: A producing client rediscovers a relocated partition leader
  Given a topic partition is authoritatively led by broker A
    And broker B is an eligible destination
    And directed leader relocation is advertised by the backend
    And an identified Kafka producer is writing to that partition
  When a scenario atomically relocates that partition's leader to B
  Then the authoritative topology identifies B as leader at the mutation commit point
    And subsequently served metadata can converge on B according to its defined visibility contract
    And the client can recover through supported stale-leader/metadata behavior
    And a topology witness substantiates the transition
    And no intermediate partial logical mutation was committed
    And unrelated partition leadership is unaffected unless explicitly declared
```

### D1.B09 — Invalid mutation without partial effects

```gherkin
Scenario: Unsupported destination leaves topology unchanged
  Given the topology has a known coherent version and snapshot
    And the requested target is ineligible
  When the client requests a directed leader relocation to that target
  Then the mutation is rejected with a typed diagnostic
    And the authoritative topology remains unchanged
    And no rule or run is marked successful on the strength of a rejected request
```

### D2.B02 / D3.B01 — Produce applied, acknowledgment lost

```gherkin
Scenario: Idempotent retry does not duplicate an applied Produce
  Given a backend with producer-sequence semantics and an authoritative log witness
    And a producer with known ID, epoch and base sequence
    And a fault configured to suppress the response after successful state application
  When the producer sends Produce and retries after losing its acknowledgment
  Then evidence shows the fault actually applied after the first write
    And the retry is correlated using substantiated producer identity and sequence
    And the authoritative log witness proves exactly one logical append
    And no assertion passes from response observations alone
```

### D4.B02 — Coordinator rediscovery

```gherkin
Scenario: Consumer group recovers after coordinator relocation
  Given a protocol-specific active group with a known coordinator
    And the backend advertises the requested coordinator relocation precision
  When the coordinator relocates during an OffsetCommit
  Then the client can discover the new coordinator and resume valid operations
    And authoritative committed-offset state reflects actually applied commits
    And an ambiguous commit is not assumed applied or unapplied without evidence
    And unrelated groups are not reported as individually relocated unless supported
```

### D7.B06 — Incomplete observation cannot prove absence

```gherkin
Scenario: Lost observations do not prove a negative assertion
  Given an oracle requires proof of no duplicate Produce in a bounded interval
    And the relevant observation source reports a sequence gap in that interval
  When the oracle evaluates its assertion
  Then it does not report a proved absence
    And the result records the missing evidence and source
    And the scenario cannot be marked Passed on that oracle alone
```

### D8.B12 — Parallel failure propagation

```gherkin
Scenario: Unexpected branch failure cancels unfinished sibling work
  Given a scenario with two bounded parallel branches under fail-fast policy
    And one branch owns a held response
  When the first branch fails its required assertion conclusively
  Then the second branch receives cancellation under the defined policy
    And the owned hold is resolved by the accepted lifecycle rules
    And both branches retain status and evidence
    And the aggregate result preserves the decisive failure and cleanup diagnostics
```

### D9.B04 — Idempotent remote submission

```gherkin
Scenario: Retried submission resolves to one remote run
  Given a validated portable scenario and an owning remote session
    And a submission key within its retention window
  When a client submits the same canonical definition twice using the same key
  Then both submissions resolve to the same immutable run identity
    And at most one execution is started
    And a conflicting definition with the same key is rejected
    And no duplicated backend effects are attributed to the retry
```

### D9.B12 — Host death

```gherkin
Scenario: Host death does not fabricate successful execution
  Given a child-mode host owns a running scenario
    And the scenario has an unresolved in-flight Kafka operation
  When the host dies without recording a terminal outcome
  Then its supervisor reports host unavailability or infrastructure failure of the attempt
    And no ScenarioOutcome Passed is invented
    And the underlying Kafka operation is not asserted applied or unapplied without evidence
    And retained evidence is accessible only to the extent guaranteed by hosting/retention contracts
```

### D10b.B02 — Unsupported capability refusal

```gherkin
Scenario: Backend that cannot inspect logs refuses log-state proof
  Given a backend whose manifest does not advertise authoritative log-state reads
    And a scenario requires an exactly-one-append state oracle
  When the scenario is validated and preflighted
  Then the required capability is reported Unsupported
    And no run begins or backend mutation occurs
    And missing log evidence cannot be treated as a passing oracle
```

## 11. BDD acceptance specification and executable-test strategy

### 11.1 Required scenario record

Each binding target acceptance scenario should have:

| Field | Required content |
|---|---|
| Scenario ID | Stable `D<n>.B<nn>` or repository-convention equivalent, traceable to capability IDs. |
| Authority | Accepted ADR/design paragraph and status; proposal must not masquerade as authoritative. |
| Given | Initial topology, identities, backend profile, relevant Kafka client/API versions, supported capabilities, state and evidence conditions. |
| When | Control action, Kafka request, fault match/application, scenario step, or external signal. |
| Then | Observable effects, authoritative state invariants, result/outcome classification and forbidden effects. |
| Evidence | Exactly what must be observed, by which source, with which completeness/attribution guarantees. |
| Negative behavior | Invalid, unsupported, ambiguous, timeout, cancellation, concurrency and cleanup cases as applicable. |
| Test placement | Java domain, backend SPI/Go sidecar, public Java, remote gRPC, real Kafka clients, independent real-Kafka conformance. |
| Status | Draft/Approved/ExecutableRed/VerifiedGreen/Deferred, independently from implementation support. |
| Backend applicability | Mandatory only when the selected backend advertises the capability; unsupported must have separate negative tests. |

### 11.2 Test layers

| Layer | What it establishes |
|---|---|
| Java domain tests | Semantic state transitions, validation, capability selection, step engine, evidence/oracle and outcome classification. |
| Backend contract tests | Advertised backend capabilities actually implement declared semantics; backend-specific atomic matching, state and failure behavior. |
| Java consumer acceptance | Public Java surface reaches intended domain behavior without backend wire leaks. |
| Remote acceptance | Versioned remote control preserves identity, lifecycle, errors, evidence and domain outcome parity. |
| Real Kafka client integration | The Java Kafka client and franz-go exhibit claimed recovery behavior under simulated Kafka faults. |
| Real-Kafka conformance | Independently compare applicable Kafka semantics against a pinned real cluster; avoid unsupported parity claims. |

Avoid test duplication across layers unless a boundary-specific failure is under test. Use scenario parametrization and stable IDs to keep coverage traceable without generating a meaningless Cartesian product.

### 11.3 Legitimately red tests and CI

- The first implementation step for a selected capability is to write **executable BDD acceptance tests that compile and run** and fail specifically because behavior is missing/wrong.
- Do not count compilation failures, broken fixtures, indefinite sleeps, unsupported positive cases, skipped tests or missing evidence as legitimate red acceptance.
- Future specifications may remain present in source control without breaking ordinary `main` CI. Active work units select their tests and keep them binding until green.
- An operation returning `Unsupported` **does not satisfy** a positive test of a capability that the test fixture explicitly requires the backend to advertise.
- A test cannot be weakened merely to make implementation pass. Material contract changes require an explicit, documented in-branch design/ADR consistency analysis and matching BDD updates; they do **not** create an intermediate human approval gate. Do not silently override Accepted ADRs.
- All required regression, Java/Go builds, integration and relevant conformance checks must pass before claiming a feature verified. Report exact commands and results rather than assuming GitHub CI passed.

### 11.4 Contract-to-execution handoff

An autonomous agent assignment should specify approved capability/scenario IDs, applicable accepted ADRs, declared backend variant, mandatory test layers, release-independent scope, and escalation conditions. Agents can implement across Java core, public API, remote API, backend SPI/sidecar, evidence, tests, docs and capability manifests as one vertical behavior. Work units may span multiple issues and modules.

**Exceptional blockers to flag in the final handoff:** irreconcilable accepted-ADR/architecture conflict; material public/portable API compatibility risk that cannot be safely resolved within current authority; need to weaken an approved behavioral guarantee; inability to verify a claimed capability with sufficient evidence. Do not stop unrelated work while waiting for human review. Routine design decisions, API refinements within existing compatibility policy, implementation choices, tests and refactoring are autonomous.

## 12. Proposed execution dependencies

| Wave | Cohesive capability groups | Why |
|---|---|---|
| Foundations A | D1 topology, D5b state witnesses, D7 evidence/oracles | Shared authoritative state and proof model for later fault/recovery claims. |
| Foundations B | D8 scenario composition, D9 remote execution | Whole-surface scenario model and consistent lifecycle before feature-specific endpoint growth. |
| Resilience A | D2 transport, D5a response controls | Common fault composition, connection/response attribution and lifecycle. |
| Resilience B | D4 group coordination | Coordinator state/protocol-specific group behavior and real-client recovery. |
| Advanced correctness | D3 producer transactions | Requires strong producer/log/transaction witnesses and versioned protocol semantics. |
| Compatibility | D6 security and protocol version faults | Requires precise API-version and security capability profiles. |
| Continuous | D10a client/conformance, D10b backend hardening | Verify each advertised capability during its implementation, not as an afterthought. |

This ordering is provisional. Decide actual dependency graph from code/ADRs and backend feasibility. Groups can overlap where contracts are settled.

## 13. Explicit exclusions (X)

This baseline does **not** promise:

- A replacement for real Kafka testing or a complete production Kafka cluster administrator.
- A complete Kafka broker, replica replication engine or storage implementation in every backend.
- A maintained private kfake fork.
- An in-path Kafka proxy as KESTREL's core consumer control architecture.
- Every Kafka KIP/API/version or every Kafka client library.
- Arbitrary host network manipulation as a default fault feature.
- Arbitrary remote Java, Go, shell or untrusted code execution as a portable scenario feature.
- Unbounded/Turing-complete scenario programming.
- Durable multi-host workflow scheduling or restart recovery by default.
- Bit-for-bit identical OS thread/request scheduling across runs.
- Exactly-once or transaction claims without authoritative state/evidence.
- Treating security fault testing as a security audit or penetration-testing platform.
- Making all D1–D10 targets a precondition of `0.1.0-alpha.1` or G6.

## 14. Decisions and details still requiring repository-grounded finalization

The 20 **directions** are approved. The agent should finish the following specifics without reopening the direction absent a substantive conflict:

| Area | Required final artifact or check | Status at baseline |
|---|---|---|
| Repository authority | Reconcile current ADR-0006/0007/0008/0010–0015 and newer accepted ADRs, tests and implementation; identify exact conflicts. | **Not audited** |
| Existing APIs | Inventory actual Java types, gRPC/proto messages and backend SPI; map into one complete future consumer API without unnecessary breaking changes. | **Not audited** |
| Fault composition D04 | Complete compatibility matrix, ordered effect model, match-accounting and close/hold/cancel races. | **Direction approved; detailed matrix proposed** |
| Scenario and remote D09–D15 | Final state machine, definitions/schema, Java API sketch, protobuf sketch, semantic mapping, remote ownership/idempotency/retention. | **Direction approved; final API pending** |
| Outcome D16 | Central stage-based algorithm with exact precedence against accepted ADRs, plus complete table-driven BDD tests. | **Direction approved; precedence pending** |
| Capability D17–D18 | Typed vocabulary, manifest representation, operation constraints, version evolution and test obligations. | **Direction approved; representations pending** |
| Catalogue | Confirm all IDs/classes against real roadmap and issues; deduplicate already implemented capabilities; identify backend feasibility. | **Proposed scope; current support unknown** |
| BDD | Expand scenario families into complete unambiguous Given/When/Then, evidence, expected outcome and test-layer mappings. | **Scenario families + examples drafted; not executable** |
| Client/real-Kafka proof | Select pinned Kafka/client versions and the meaningful comparable conformance matrix. | **Not selected here** |
| Release | Keep D design separate from G6, first-release capability profile and alpha waivers. | **Explicit separation; no G6 decision made** |

**Known important feasibility distinctions:** existing kfake may expose coordinator rehashing without targeted per-group relocation, and an initial backend may refuse authoritative log reads. Do not infer capability support from upstream method names, observed request events or an older PR summary. Inspect current pinned implementations and verify behavior.

## 15. Autonomous D0–D10 execution mandate and completion criteria

**The project owner has removed the intermediate human review gate.** Complete the work end to end. Do not stop after a documentation-only design PR or wait for approval before creating tests or implementing behavior. The human will review **completed, verified work afterward**. Do not merge into protected or production branches without separately established permission; work on appropriately isolated feature branches and open reviewable PRs if tooling permits. PR review is a final handoff, not a prerequisite to continuing independent implementation.

### 15.1 Execution sequence — perform all stages autonomously

1. **Audit and reconcile** the current repository, accepted ADRs, roadmap, existing source/test capabilities, open PRs/issues, and pinned dependencies. Preserve accepted architectural boundaries and report conflicts. The current document is a starting baseline, not a substitute for inspecting the repo.
2. **Finalize the coherent design** covering all T capabilities and credible E evolution pressures: fault composition and ordering, scenario and remote lifecycle, Java/remote API mapping, seven-outcome aggregation, capabilities/variants and compatibility, resource/evidence semantics. Record nontrivial decisions and amend ADRs/documentation where required by repository governance. Do not redefine accepted contracts silently.
3. **Write executable BDD tests before the corresponding implementation**, verifying meaningful behavioral red failures (not missing fixtures, compilation errors, unadvertised capabilities, or skipped tests). Keep planned future tests out of normal CI failures while making active work-unit acceptance mandatory.
4. **Implement complete vertical slices** across the Java core, Java consumer API, versioned remote API, backend SPI and relevant Go sidecar integration, observations, oracles, tests, build/distribution and documentation as required. Prefer cohesive capability groups over small issues or repeated approval cycles.
5. **Verify until green**: run relevant JUnit/Gradle, Go/race, contract, remote, real-client and meaningful conformance tests; run the applicable full CI/build matrix as practical. Address regressions and lifecycle races; repeat flaky tests and stabilize them. Record exact commands and results. Never weaken BDD assertions or capability declarations to manufacture passing tests.
6. **Reconcile actual support and coverage**: every T capability should have a traced design, executable acceptance criteria, actual implementation/verification status and precise backend support or an explicit, evidenced limitation. E capabilities need coherent representation and negative/unsupported behavior, not blanket implementation. Do not claim the entire milestone verified if target capabilities remain unimplemented.
7. **Deliver a final review package**: branches/PRs or commits, stable capability-to-scenario-to-test mapping, new and amended ADRs, API compatibility notes, verified matrix, outstanding limitations/blockers, and a concise summary of decisions made autonomously. Request human review only when the work is complete or when no further useful independent progress is possible.

### 15.2 Scope and realism

- **Target (T)**: Attempt full implementation throughout D1–D10, not merely design or a demonstration. Sequence by actual dependencies and implement feasible groups in parallel only when isolation and API coherence are preserved. If a T feature cannot be implemented faithfully using the selected backend or violates an accepted constraint, provide honest `Unsupported` behavior, tests and detailed evidence; investigate reasonable alternatives consistent with the no-fork/backend-independent strategy before declaring a blocker. Explicitly identify incomplete T coverage in the final report.
- **Extension (E)**: Design for these features, preserve capability discrimination and compatibility, but do not implement them unless needed to fulfill T contracts or a concrete scenario justifies the additional work.
- **Release**: Do not expand G6, alpha or stable release requirements by implication; do not block separate release readiness work on the entire D milestone.
- **Final human review**: The user reviews the completed branch/PR package after autonomous implementation. No advance approval is required for routine architectural refinements that remain compatible with authoritative project contracts. Any required changes to accepted contracts must be explicitly identified and handled according to existing repository authority, not masqueraded as preapproved.

### 15.3 Terminal completeness criteria

- All D1–D10 T capability families have definitive supported/unsupported status by backend and consumer surface, with implementation and executable evidence for supported claims.
- Necessary design details are committed: composition matrix, scenario/run state machines, complete Java/remote contract surface, centralized outcome algorithm, capability manifest/evolution and evidence models.
- BDD acceptance tests are executable with actual red-before-green evidence for implemented work units, and applicable positive/negative, cancellation, lifecycle, concurrency, retry and ambiguity cases pass.
- Existing accepted behavior and release gates are not silently changed; all applicable builds and CI checks are reported accurately.
- Remaining limitations, unimplemented T capabilities or irreconcilable conflicts are documented precisely rather than hidden behind skipped tests, vague work tracking or permissive capability manifests.
- The final PR(s) contain the implementation and verification evidence required for human review **after** the work, not a request for an intermediate design review.

## 16. Minimal next-agent instruction — autonomous delivery

> Read `docs/design/milestone-d-design-baseline.md`, repository policies, relevant Accepted ADRs, roadmap, implementation and tests. The project owner has approved DEC-D01–DEC-D20 **as directions** and authorized **end-to-end autonomous Milestone D delivery with no intermediate human review gate**. Treat this document as an existing design baseline, not a request to recreate the catalogue. Audit and reconcile current authority, finish coherent Java/remote/fault/outcome/capability design, establish executable BDD tests and demonstrate meaningful red failures for each active capability, implement the D1–D10 **T** target functionality in complete vertical slices, and verify until green. Maintain precise support declarations and real evidence; implement E features only when justified. Make routine decisions without asking; log consequential choices. If a target cannot be faithfully implemented, preserve truthful `Unsupported` behavior and document the exact blocker while continuing independent work. Open reviewable implementation PR(s) and provide a final capability/evidence/verification report **after the completed work**. Do not merge protected branches unless separately authorized. Never silently violate accepted ADRs, weaken approved acceptance criteria or fabricate a conformance claim.

---

**Document maintenance rule:** Accepted ADRs and executable contracts remain the authoritative record of final semantics. Keep this baseline as a capability catalogue and traceability index; link to canonical contracts instead of duplicating them when possible. This reduces context cost and drift during autonomous implementation.
