# ADR-0016: The resource model of the consumer API

**Status:** Accepted as the **foundation** of the consumer API, at the G2 review of 2026-11-19 (#54, #130). It builds on ADR-0003 (sessions and ports), ADR-0004 (capabilities, outcomes), ADR-0006 (observation), ADR-0008 (public surface), ADR-0010 and ADR-0011 (session ownership on the backend wire), ADR-0012 (the scenario runner), ADR-0014 (the cluster handle) and ADR-0015 (the fault model, Accepted, #119). It changes no accepted contract; the amendments it needs are listed under "Changes it needs" and are **not** applied by this ADR except where that section says they were decided separately.

**What this acceptance is, and is not.** It accepts sections 1 to 8: the resource model, identity, lifetimes, the outcome and indeterminacy rules, authority, the evidence layering and the retry-safety invariant. It does **not** accept the whole consumer API as a coherent Java and remote design (`docs/policy/API_DESIGN.md`: review the whole surface, then slice). The fault lifecycle on the wire, holds, witnesses, topology and remote scenario execution have no reviewed Java sketch or remote schema yet; for them this ADR fixes only the vocabulary and invariants below, and every signature, endpoint, message or mechanism for them stays **Proposed** until its own sketch is reviewed. The G2 acceptance also says nothing about the first acceptance criterion of #54 (a non-JVM test receiving a Java `ScenarioResult`), which depends on remote scenario execution (#144).

**Implementation:** Partial (B1, #54): the session, its end states, the operation record, the typed error taxonomy and the observation cursor exist in the first slice of the remote consumer API (ADR-0017, `kestrel-host`); attachments, permissions, holds, witnesses, topology and executions are not implemented. Before B1 nothing in this ADR was implemented as a consumer API. The resource model is the vocabulary that the Java consumer API and the remote consumer API are to share; it fixes **no signature, endpoint, transport or authorisation mechanism** (transport, hosting, authorisation and admission are decided in ADR-0017).

## Context

KESTREL has a complete in-process consumer surface (the cluster handle, scenario execution, outcomes) and a backend wire (control protocol v1) that is an infrastructure contract, not a consumer contract (ADR-0010). The out-of-process consumer API of #54 needs semantics that the in-process surface leaves implicit: identities and their scopes, who owns what, which lifetimes are independent, what evidence supports a claim, and what a client can know after a failure. Designing endpoints before agreeing these invites inconsistent, ad hoc abstractions.

The design record behind this ADR is in `docs/design/` (`api-audit-and-principles.md`, `api-workflows.md`, `api-resource-model.md`, `api-journeys.md`, `api-validation.md`). Those documents are exploratory and carry options and rationale. **This ADR keeps only the parts that are meant to be binding**, and keeps them narrow.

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

**Hold resolution (decided at G2, reconciled with accepted ADR-0015 section 3a).** The design record named the end states of a hold `released`, `dropped`, `expired` and `abandoned` (`docs/design/api-resource-model.md`, 1.4). The names of the accepted fault model replace them. This ADR fixes that a hold's final state is determinable and that a repeated or racing release returns the established result (section 5); the states and causes are those of ADR-0015 section 3a, **two terminal resolutions with a cause**:

| Resolution | Cause | Replaces (design record) |
|---|---|---|
| `Released(cause)` | an explicit release by the consumer; or the timed bound of a `release = after a bound` | `released`, `expired` |
| `Discarded(cause)` | the SUT's **data-plane connection** was definitively lost; or the session closed (which includes a cancelled or past-deadline execution, because the runner ends those by closing the session) | `abandoned` |

A request hold that is never released ends at session close and is `Discarded(session closed)`; "the rule never releases" is not a separate cause. (`dropped` was the design record's name for the response-hold case.) Response holds (`WithholdResponse`) resolve once, to released or dropped, as ADR-0015 section 3a, rule 7, says; this ADR does not rename them. A resolution says nothing about whether the withheld operation took effect: *released for processing* is not *applied*, a discarded request was **not** processed, and a dropped response belongs to a request that **was** applied. The record of that difference is the evidence of section 7, not the state name. The `RequestHoldResolved` event and the hold resource's remote shape remain **Proposed** (ADR-0006 amendment, #125); only the resolution vocabulary above is decided here.

### 3. Identity

Every identifier states **who assigns it, its scope, whether it is reused and how it round-trips**. Session, execution, rule, request, event and hold identities are never reused within their scope: **a new logical entity never takes over an existing identity**. An idempotent reference to the *same* logical entity (a repeated creation request that returns the existing session, a query by id) is not the creation of a new one and does not reuse an identity. A session id never confers authority (see 6). Identifiers are opaque strings; Kafka api keys and error codes stay numeric (ADR-0004).

**Identity table (rows this ADR fixes; the remaining rows are in `docs/design/api-resource-model.md`, 1.3, which stays a working record).** "Data-plane connection" is the connection of a Kafka client to a broker endpoint a session advertises, and nothing else; the gRPC channel of a consumer to the host is the *consumer control connection* and the one between the host and a sidecar the *backend control connection* (`docs/design/java-remote-mapping.md`, section 5). New text does not use a bare "connection" where they could be confused.

| Identifier | Assigned by | Scope | Reused? | Round-trips as |
|---|---|---|---|---|
| data-plane connection id (`ConnectionId`; decided here, implemented under #120 as ADR-0006 "Connection identity" and ADR-0015 section 3a state) | the backend, when it accepts the connection, before any frame is read | one session | never within the session: a reconnecting client is a **new** data-plane connection with a new id | opaque string; carried as a separate, optional field of connection and request evidence, and **absent means not reported**, never defaulted |

### 4. Relationships and lifetimes

Four relationships are kept apart: **owns** (controls the lifetime), **references** (uses without controlling it), **controls** (may issue commands) and **observes** (may read). An ownership tree alone does not describe the model.

- A **session** owns its rule installations, their holds, its subscriptions and its recorded evidence. A closed session id is never reused (ADR-0010).
- A **backend process** belongs to the registry or to an external operator, **not** to a session. Closing a session or the last handle does not stop the process (ADR-0014).
- A **live execution** creates and owns exactly one session. The session is closed during finalisation (ADR-0012: **the session closes before the trace drains and before assertions run**); the execution then completes. Its **terminal result remains queryable for a bounded period independently of the session**; it is lost with the host unless durable storage is explicitly provided. Executing against a **borrowed** (externally owned) session is not part of this decision.
- **Connection, attachment and session have independent lifetimes.** Loss of a recoverable connection never by itself destroys a session. A session is reclaimed on explicit closure, on expiry or revocation of its ownership, or on authoritative owner-death detection (for example the launcher's stdin EOF); a recoverable disconnect is none of these.
- A **reclaimed or closed session leaves a bounded terminal record** with an explicit expiry. Recovery authority to read it is **established before closure** and does not depend on the close acknowledgment; it permits no mutation (implemented remotely as **Proposed** by #205: the recovery verifier reads only the retained terminal close or finish operation of its ended session through `Operations.Get`, ADR-0017). Retention of the record and expiry of the recovery authority are coordinated.

### 5. State, outcome and indeterminacy

- A scenario execution ends in exactly one of the existing outcomes (ADR-0004, ADR-0007, ADR-0012). Nothing but `Passed` is a pass.
- **`indeterminate` is not an outcome and not a state of any server-side resource.** It describes what a *querying client* knows when it cannot reach the host or the host has lost the record. It is never reported as, or converted to, a `ScenarioOutcome`, and never as `Passed`.
- A hold's release (and any equivalent command) has a determinable final state: a repeated or racing call receives the **already-established result**, not necessarily an error. Each operation has a defined **linearisation point**.
- **Command-level failures** (an operation could not be performed: invalid, not found, already exists, closed, timeout, cancelled, lost evidence, infrastructure) are distinct from **terminal scenario outcomes**, and their kinds survive every projection.

### 6. Authority

Possession of an identifier never confers authority. Authority is held by an **attachment** with defined rights, expiry, revocation and ownership-loss semantics. Revocation has a linearisation point: operations committed before it remain effective, later operations are refused, and active subscriptions end with a typed indication. **The mechanism** (bearer attachment credentials or authenticated principals with grants) **is not decided here.**

### 7. Evidence layering

Three kinds of evidence are never substituted for each other: an **acknowledged command**, an **observed effect** (an event in the trace) and a **state witness** (an authoritative read of broker state). A claim names which of the three supports it. A witness carries its provenance, an event frontier and an explicit **consistency and ordering guarantee** supplied by the backend; a backend that cannot substantiate the guarantee requested **refuses** that witness rather than returning a weaker one. Distinct witness kinds (a log-end-offset witness, a physical-log inspection, a Kafka `ListOffsets` observation) stay distinct. A completed trace supports a negative claim only within its declared observation scope and coverage. Resubscription never repairs lost evidence.

**The evidence taxonomies (decided at G2, reconciled with accepted ADR-0015 section 6).** Three "three kinds of evidence" lists exist and are **different axes**, not rivals. (1) This section: by **epistemic source**, an acknowledged command, an observed effect, a state witness. **This list is normative.** (2) ADR-0015 section 6 (Accepted): by **what an observed-effect record may prove**, processing completed, operation applied, state witness; it **subdivides the middle kind** of this section (and keeps the witness), and a withheld or discarded response is a further observed effect. (3) The workflow W20 (`docs/design/api-workflows.md`) and the ADR-0006 amendment (still Proposed, #133): by **who owns the evidence**, fault evidence (KESTREL), broker-state evidence (KESTREL, only if a witness is offered) and application evidence (the consumer's own). Fault evidence is an acknowledged command plus observed effects; broker-state evidence is a state witness; **application evidence is outside KESTREL's taxonomy** (KESTREL does not substantiate it). A claim names the kind of this section and, for an observed effect, the record of ADR-0015 section 6; it names an owner only where the consumer supplies evidence of its own. Where the lists disagree, this section decides. The claim-ownership wording of list 3 stays a drafting aid until the ADR-0006 amendment is accepted.

### 8. Retry safety (the invariant, not the mechanism)

A remote mutation is never re-executed as a retry when the host cannot establish that re-execution is safe. Deduplication guarantees are explicitly scoped and bounded. Once they are unavailable, the host refuses the retry or reports an indeterminate result. **No durable exactly-once guarantee is promised.** Every remote state-changing command carries an operation identity, distinct from the identity of the resource it changes. The **admission mechanism** that upholds the invariant is **not** decided here: it is the idempotency key, the retained operation record and `Operation.Get`, decided in ADR-0017 sections 6 and 7.

## Not decided here

The transport, host, authorisation mechanism and admission mechanism of the remote API (decided in ADR-0017); isolation models beyond "a session per execution" (E7); forward-compatibility rules for remote consumers and the sealed-type break policy for remote use (E10); distribution of the host (E14); the portable assertion vocabulary; borrowed-session execution; durable storage of terminal and operation records. Any Java or remote signature, endpoint or message; and, on the remote side, anything about faults, holds, witnesses, topology and remote scenario execution beyond the vocabulary and invariants above (see the status).

## Changes it needs

None are made by this ADR.

- **ADR-0012:** a witness step and an evidence record, remote workload coordination (drafted separately, preserving the current close-before-drain sequencing until amended).
- **ADR-0006:** hold events, a witness record, mechanism and origin, connection identity (with the slices that add them; see ADR-0015).
- **ADR-0014:** the handle gains await and a trace finisher (decided at G2 and recorded as an accepted amendment in ADR-0014); state and holds stay Proposed. Several of these change source or binary compatibility: the pre-1.0 practice decided at G2 (#132) is in ADR-0014's amendment and ADR-0008's versioning policy, and `docs/design/api-validation.md` section 4.1 remains the working analysis behind it.
- **ADR-0010 / ADR-0011:** typed backend-wire error kinds, so distinct failures reach Java instead of collapsing to a transport failure (decided at G2 as additive kinds of protocol v1, recorded in ADR-0010; implementation is B0, #134 and #160).
- The **remote-control ADR** is ADR-0017 (hosting, transport, authorisation, retry safety); the remote scenario model is not decided (#144).

## Consequences

- The Java and remote surfaces can be designed against one vocabulary, and the lifecycle and distributed-control questions are settled before signatures and endpoints.
- The model fixes only what the workflows demand, and leaves mechanisms open that need adversarial testing first.
- Accepting this ADR accepts a foundation, not a coherent whole API: the surfaces named in its status stay Proposed until their own sketches are reviewed.
