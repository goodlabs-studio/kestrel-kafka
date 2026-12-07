# ADR-0016: The resource model of the consumer API

**Status:** Accepted as the **foundation** of the consumer API, at the G2 review of 2026-11-19 (#54, #130). It builds on ADR-0003 (sessions and ports), ADR-0004 (capabilities, outcomes), ADR-0006 (observation), ADR-0008 (public surface), ADR-0010 and ADR-0011 (session ownership on the backend wire), ADR-0012 (the scenario runner), ADR-0014 (the cluster handle) and ADR-0015 (the fault model, Accepted, #119). It changes no accepted contract; the amendments it needed were made in the ADRs listed under "Changes it needs".

**What this acceptance is, and is not.** It accepts sections 1 to 8: the resource model, identity, lifetimes, the outcome and indeterminacy rules, authority, the evidence layering and the retry-safety invariant. It does **not** accept the whole consumer API as a coherent Java and remote design (`docs/policy/API_DESIGN.md`: review the whole surface, then slice). For faults, holds, witnesses, topology and scenario execution it fixes only the vocabulary and invariants below; their signatures, endpoints, messages and mechanisms are decided by the ADRs that own them (the remote surface by ADR-0017, which was accepted as a whole on 2026-11-23). [ADR-0022](0022-consumer-api-authoring.md) separately accepts the portable definition, execution binding and consumer ownership boundary, without extending this ADR's authority or retry contracts. Remote scenario execution, which the first acceptance criterion of #54 (a non-JVM test receiving a `ScenarioResult`) depends on, is ADR-0017's `Scenarios` service.

**Implementation:** Partial. The session, its end states, the operation record, the typed error taxonomy, the observation cursor, holds with their resolution, state witnesses and scenario executions (runs) exist in the Java API and in the remote consumer API (ADR-0017, `kestrel-host`), verified by the shared consumer-contract catalogue (`HostContractTest`, the Go `conformance` suite). Attachments, their permissions, expiry, revocation and delegation (section 6) are not implemented: authority is a bearer credential per session and per principal (ADR-0017 section 5). The resource model is the vocabulary the two consumer APIs share; it fixes **no signature, endpoint, transport or authorisation mechanism**, which ADR-0017 decides.

## Context

KESTREL has a complete in-process consumer surface (the cluster handle, scenario execution, outcomes) and a backend wire (control protocol v1) that is an infrastructure contract, not a consumer contract (ADR-0010). The out-of-process consumer API of #54 needs semantics that the in-process surface leaves implicit: identities and their scopes, who owns what, which lifetimes are independent, what evidence supports a claim, and what a client can know after a failure. Designing endpoints before agreeing these invites inconsistent, ad hoc abstractions.

The exploratory design record behind this ADR (audit, workflows, resource model, journeys) was consolidated into this ADR when the surface was built; `docs/design/api-workflows.md` keeps the acceptance workflows (W1 to W20, R1 to R19) and `docs/design/api-validation.md` the unresolved compatibility analysis. **This ADR keeps only the parts that are meant to be binding**, and keeps them narrow.

## Decision

### 1. Four surfaces, one semantic contract

There are four surfaces: the **Java consumer API**, the **remote consumer API**, the **backend SPI** and the **backend wire**. KESTREL's *behaviour* is canonical, stated as a semantic contract that both consumer surfaces project; the Java object model is not normative for remote consumers. The surfaces do not leak into each other: no backend SPI or wire type appears in either consumer surface (ADR-0008, ADR-0010), and the backend wire is not frozen as the consumer contract.

### 2. Resources, evidence, values and views

Every concept of the consumer API is exactly one of:

- a **resource**: has an identity, an owner, a state and a lifecycle the consumer manages;
- **evidence**: a recorded fact, identified but not managed;
- a **value**: immutable data;
- a **view**: derived from other things and not stored; it names its source.

Classifying a concept does not require a corresponding public class or remote resource type.

| Concept | Kind |
|---|---|
| backend registry / host | resource |
| cluster session | resource |
| cluster handle (Java) / attachment (remote) | resource: access to a session |
| attachment credential | secret value (not the attachment) |
| scenario definition | value |
| scenario execution | resource while live; a retained result afterwards |
| rule installation | resource |
| rule match, fault application | evidence |
| hold (a withheld response or held request) | resource, with an **opaque, stable identity** linked to its rule installation, to the request when known and to its application evidence |
| observation subscription | resource |
| event, trace | evidence |
| state witness | evidence |
| operation record | evidence of a command's admission, execution and established result; **no create or delete lifecycle of its own**, so not a consumer-managed resource |
| operation status | view over the operation record and current control state |
| capability declaration, outcome | value |
| status (rule, execution, session) | view, which states whether it is authoritative control state or reconstructed from observations |
| data-plane connection | evidence (identified by the backend, observed through connection events, not managed by the consumer; a fault may close it) |

**Hold resolution (decided at G2, reconciled with accepted ADR-0015 section 3a).** The design record named the end states of a hold `released`, `dropped`, `expired` and `abandoned` (the original design record, in Git history). The names of the accepted fault model replace them. This ADR fixes that a hold's final state is determinable and that a repeated or racing release returns the established result (section 5); the states and causes are those of ADR-0015 section 3a, **two terminal resolutions with a cause**:

| Resolution | Cause | Replaces (design record) |
|---|---|---|
| `Released(cause)` | an explicit release by the consumer; or the timed bound of a `release = after a bound` | `released`, `expired` |
| `Discarded(cause)` | the SUT's **data-plane connection** was definitively lost; or the session closed (which includes a cancelled or past-deadline execution, because the runner ends those by closing the session) | `abandoned` |

A request hold that is never released ends at session close and is `Discarded(session closed)`; "the rule never releases" is not a separate cause. (`dropped` was the design record's name for the response-hold case.) Response holds (`WithholdResponse`) resolve once, to released or dropped, as ADR-0015 section 3a, rule 7, says; this ADR does not rename them. A resolution says nothing about whether the withheld operation took effect: *released for processing* is not *applied*, a discarded request was **not** processed, and a dropped response belongs to a request that **was** applied. The record of that difference is the evidence of section 7, not the state name. The `RequestHoldResolved` event is recorded by kfake (ADR-0006, ADR-0015 section 3a) and the hold's remote shape is ADR-0017's (the `Faults` service); only the resolution vocabulary above is decided here.

### 3. Identity

Every identifier states **who assigns it, its scope, whether it is reused and how it round-trips**. Session, execution, rule, request, event and hold identities are never reused within their scope: **a new logical entity never takes over an existing identity**. An idempotent reference to the *same* logical entity (a repeated creation request that returns the existing session, a query by id) is not the creation of a new one and does not reuse an identity. A session id never confers authority (see 6). Identifiers are opaque strings; Kafka api keys and error codes stay numeric (ADR-0004).

**Identity table.** "Data-plane connection" is the connection of a Kafka client to a broker endpoint a session advertises, and nothing else; the gRPC channel of a consumer to the host is the *consumer control connection* and the one between the host and a sidecar the *backend control connection* (`docs/design/java-remote-mapping.md`, section 5). New text does not use a bare "connection" where they could be confused.

| Identifier | Assigned by | Scope | Reused? | Round-trips as |
|---|---|---|---|---|
| session id | consumer side | one backend process | never | opaque string |
| execution id | consumer (preferred) or host | host | never | opaque string |
| rule id | consumer | session | after disarm: allowed only by the same fingerprint (see E15) | opaque string (<= 256 bytes) |
| request id | backend | session | never | opaque string |
| event id, sequence | backend | session | never | string; sequence from 1, gap-free |
| hold id | backend (may derive it internally from a composite) | session | never | **opaque** string; correlation to rule, request and application is carried as separate fields |
| operation id | consumer | session (and its terminal record) | never within the retention window; **reuse with different intent or arguments is rejected** | opaque string |
| witness id | backend | session | never | opaque string |
| attachment credential | host | host | never | opaque secret |
| data-plane connection id (`ConnectionId`; decided here, implemented under #120 as ADR-0006 "Connection identity" and ADR-0015 section 3a state) | the backend, when it accepts the connection, before any frame is read | one session | never within the session: a reconnecting client is a **new** data-plane connection with a new id | opaque string; carried as a separate, optional field of connection and request evidence, and **absent means not reported**, never defaulted |

### 4. Relationships and lifetimes

Four relationships are kept apart: **owns** (controls the lifetime), **references** (uses without controlling it), **controls** (may issue commands) and **observes** (may read). An ownership tree alone does not describe the model.

- A **session** owns its rule installations, their holds, its subscriptions and its recorded evidence. A closed session id is never reused (ADR-0010).
- A **backend process** belongs to the registry or to an external operator, **not** to a session. Closing a session or the last handle does not stop the process (ADR-0014).
- A **live execution** creates and owns exactly one session. The session is closed during finalisation (ADR-0012: **the session closes before the trace drains and before assertions run**); the execution then completes. Its **terminal result remains queryable for a bounded period independently of the session**; it is lost with the host unless durable storage is explicitly provided. Executing against a **borrowed** (externally owned) session is not part of this decision.
- **Connection, attachment and session have independent lifetimes.** Loss of a recoverable connection never by itself destroys a session. A session is reclaimed on explicit closure, on expiry or revocation of its ownership, or on authoritative owner-death detection (for example the launcher's stdin EOF); a recoverable disconnect is none of these.
- A **reclaimed or closed session leaves a bounded terminal record** with an explicit expiry. Recovery authority to read it is **established before closure** and does not depend on the close acknowledgment; it permits no mutation (implemented remotely by #205 and accepted with ADR-0017 on 2026-11-23: the recovery verifier reads only the retained terminal close or finish operation of its ended session through `Operations.Get`). Retention of the record and expiry of the recovery authority are coordinated.

### 5. State, outcome and indeterminacy

- A scenario execution ends in exactly one of the existing outcomes (ADR-0004, ADR-0007, ADR-0012). Nothing but `Passed` is a pass.
- **`indeterminate` is not an outcome and not a state of any server-side resource.** It describes what a *querying client* knows when it cannot reach the host or the host has lost the record. It is never reported as, or converted to, a `ScenarioOutcome`, and never as `Passed`.
- A hold's release (and any equivalent command) has a determinable final state: a repeated or racing call receives the **already-established result**, not necessarily an error. Each operation has a defined **linearisation point**.
- **Command-level failures** (an operation could not be performed: invalid, not found, already exists, closed, timeout, cancelled, lost evidence, infrastructure) are distinct from **terminal scenario outcomes**, and their kinds survive every projection.

### 6. Authority

Possession of an identifier never confers authority. Authority is held by an **attachment** with defined rights, expiry, revocation and ownership-loss semantics. Revocation has a linearisation point: operations committed before it remain effective, later operations are refused, and active subscriptions end with a typed indication. **The mechanism** (bearer attachment credentials or authenticated principals with grants) **is not decided here.**

### 7. Evidence layering

Three kinds of evidence are never substituted for each other: an **acknowledged command**, an **observed effect** (an event in the trace) and a **state witness** (an authoritative read of broker state). A claim names which of the three supports it. A witness carries its provenance, an event frontier and an explicit **consistency and ordering guarantee** supplied by the backend; a backend that cannot substantiate the guarantee requested **refuses** that witness rather than returning a weaker one. Distinct witness kinds (a log-end-offset witness, a physical-log inspection, a Kafka `ListOffsets` observation) stay distinct. A completed trace supports a negative claim only within its declared observation scope and coverage. Resubscription never repairs lost evidence.

**The evidence taxonomies (decided at G2, reconciled with accepted ADR-0015 section 6).** Three "three kinds of evidence" lists exist and are **different axes**, not rivals. (1) This section: by **epistemic source**, an acknowledged command, an observed effect, a state witness. **This list is normative.** (2) ADR-0015 section 6 (Accepted): by **what an observed-effect record may prove**, processing completed, operation applied, state witness; it **subdivides the middle kind** of this section (and keeps the witness), and a withheld or discarded response is a further observed effect. (3) The workflow W20 (`docs/design/api-workflows.md`) and the ADR-0006 amendment of #133: by **who owns the evidence**, fault evidence (KESTREL), broker-state evidence (KESTREL, only if a witness is offered) and application evidence (the consumer's own). Fault evidence is an acknowledged command plus observed effects; broker-state evidence is a state witness; **application evidence is outside KESTREL's taxonomy** (KESTREL does not substantiate it). A claim names the kind of this section and, for an observed effect, the record of ADR-0015 section 6; it names an owner only where the consumer supplies evidence of its own. Where the lists disagree, this section decides. The claim-ownership wording of list 3 stays a drafting aid.

### 8. Retry safety (the invariant, not the mechanism)

A remote mutation is never re-executed as a retry when the host cannot establish that re-execution is safe. Deduplication guarantees are explicitly scoped and bounded. Once they are unavailable, the host refuses the retry or reports an indeterminate result. **No durable exactly-once guarantee is promised.** Every remote state-changing command carries an operation identity, distinct from the identity of the resource it changes. The **admission mechanism** that upholds the invariant is **not** decided here: it is the idempotency key, the retained operation record and `Operation.Get`, decided in ADR-0017 sections 6 and 7.

## Not decided here

The transport, host, authorisation mechanism and admission mechanism of the remote API (decided in ADR-0017); isolation models beyond "a session per execution" (E7); forward-compatibility rules for remote consumers and the sealed-type break policy for remote use (E10); distribution of the host (E14); the portable assertion vocabulary; borrowed-session execution; durable storage of terminal and operation records. Any Java or remote signature, endpoint or message; and, on the remote side, anything about faults, holds, witnesses, topology and scenario execution beyond the vocabulary and invariants above (see the status).

## Changes it needs

All were made in the ADRs that own them; this ADR applies none.

- **ADR-0012:** the witness step, the evidence record, holds and composition (amended; remote workload coordination is ADR-0017's `SignalWorkload`).
- **ADR-0006:** hold events, the witness record, mechanism and origin, connection identity (amended; see ADR-0015).
- **ADR-0014:** await and the trace finisher (accepted amendment); state and holds on the handle.
- **ADR-0010 / ADR-0011:** typed backend-wire error kinds, additive within protocol v1 (B0, #134, #160).
- **ADR-0017** decides hosting, transport, authorisation, retry safety and the remote scenario model; the compatibility practice before 1.0 (#132) is in ADR-0014's amendment and ADR-0008's versioning policy.

## Alternatives considered

The options below were evaluated against the workflows; the choice made is stated with what was rejected. ADR-0017 owns the mechanisms they led to.

- **Remote scenario definition (E3).** Chosen: a declarative, portable definition with an externally coordinated workload (by-reference scenarios are the degenerate case; step-by-step control stays available through the imperative handle). Rejected: remote step-by-step as *the* scenario mechanism (the consumer would re-implement one trace, the deadline, the drain and the premises, and outcomes would become the client's job) and client-supplied code run on the host (foreign code in the host: not portable, a security and lifecycle liability).
- **Rule lifecycle (E4).** Chosen: a rule installation whose status is a view that states its source (authoritative control state or reconstructed from observations), with holds as the only addressable effects (an opaque, stable hold id, not the tuple of rule and request, because attribution can be ambiguous) and applications as evidence. Rejected: rule as the only resource (a hold needs an addressable release and lifecycle) and every entity a first-class resource (applications need no operations and would duplicate the trace).
- **State witnesses against ADR-0012 (E6).** Chosen: a witness is captured as a recorded operation while the session is open, carries its provenance, event frontier and consistency guarantee, and is placed in the trace, so assertions still run on a completed trace. Rejected: no state in scenarios (cannot assert on state) and assertions reading state with the session open (changes a verified ADR, weakens "the trace completed before assertion", and is non-deterministic if state changes during evaluation).
- **Retry safety (E15).** Chosen: natural idempotency where a caller-chosen identity exists, bounded recorded results otherwise, a terminal record that outlives a closed session for an explicit expiry, and an explicit `unknown` rather than a guess. Rejected: no deduplication (unsafe for non-idempotent commands) and a durable operation log (a storage and failure model only valuable for persistent external backends). The sequenced-stream and evictable-record candidates were superseded by ADR-0017's idempotency key with `Operation.Get`.
- **Ownership (E2).** Connection-bound ownership, which the backend wire uses (ADR-0011), is rejected for the remote API: a client must be able to reconnect and resume, so records belong to the session, not the connection.

## Design principles carried from the API audit

Beyond the rules above, the surfaces follow: every resource has an owner, a lifetime and a bounded release, and local process death, remote disconnection, session expiry and lease expiry need not end the same resources; waiting means "from this position, until this condition, within this bound" and times out with a typed result, with replay of history kept apart from prospective rule matching and resubscription never silently repairing lost evidence; each operation defines its linearisation point and the outcomes of races (cancellation against hold release, close against arm); every mutating remote operation is retry-safe or says why not; the remote API is usable directly through generated gRPC bindings, with admission, fencing and conflict locks staying on the server; and a capability family names the API areas it extends and adds no public abstraction outside the reviewed design. A capability is never a substitute for a versioned baseline contract.

## Open findings of the API audit

Two findings of the audit are not resolved by an ADR: the remote `FaultApplied.action_kind` is an untyped string in an otherwise typed event set (ADR-0015 mechanism and origin, not implemented), and JUnit's `Inapplicable` fails by default while `SuitePolicy.failsBuild` skips it (a deliberate, recorded inconsistency in ADR-0008).

## Consequences

- The Java and remote surfaces can be designed against one vocabulary, and the lifecycle and distributed-control questions are settled before signatures and endpoints.
- The model fixes only what the workflows demand, and leaves mechanisms open that need adversarial testing first.
- Accepting this ADR accepts a foundation, not a coherent whole API; the whole remote surface was reviewed and accepted as ADR-0017.

## Amendment: result-bearing direct mutations (proposed, implemented, awaiting acceptance)

`ClusterMutationPort.executeWithResult` returns the effect the backend established (`BrokerAdded` with the allocated identity, zero included, or `Applied`), behind `cluster.mutation.result.<kind>`, with the same conflict guard as `execute`. A missing or mismatched result is an unresolved effect, never a success. A result is not an independent witness. Implemented for the kfake kinds add-broker, remove-broker, create-topic, delete-topic and move-leader.
