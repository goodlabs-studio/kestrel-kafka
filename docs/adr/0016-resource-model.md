# ADR-0016: The resource model of the consumer API

**Status:** Proposed (#54). It builds on ADR-0003 (sessions and ports), ADR-0004 (capabilities, outcomes), ADR-0006 (observation), ADR-0008 (public surface), ADR-0010 and ADR-0011 (session ownership on the backend wire), ADR-0012 (the scenario runner) and ADR-0014 (the cluster handle), and uses ADR-0015 (the fault model, itself Proposed) as a **provisional baseline**: nothing here accepts ADR-0015. It changes no accepted contract; the amendments it will need are listed under "Changes it needs" and are **not** applied by this ADR.

**Implementation:** Planned. Nothing in this ADR is implemented. The resource model is the vocabulary that the Java consumer API and a future remote consumer API are to share; it fixes **no signature, endpoint, transport or authorisation mechanism**.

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

**Proposed reconciliation note (hold states, #54).** The design record names the end states of a hold `released`, `dropped`, `expired` and `abandoned` (`docs/design/api-resource-model.md`, 1.4), while ADR-0015 (Proposed) names two resolutions with a cause, released and discarded (its open question 8, "released for processing" or "discarded"). This ADR fixes no state names; it fixes that a hold's final state is determinable and that a repeated or racing release returns the established result (section 5). The proposed reconciliation, to be settled when ADR-0015 is, is **two terminal resolutions with a cause**: `Released(cause)` (cause: consumer signal, or the timed bound, formerly `expired`) and `Discarded(cause)` (cause: the rule never releases, formerly `dropped`; the **data-plane connection** was lost; the session closed or the execution was cancelled, formerly `abandoned`). A resolution says nothing about whether the withheld operation took effect: *released for processing* is not *applied*, and a discarded response belongs to a request that **was** applied, while a discarded request was **not** processed. The record of that difference is the evidence of section 7, not the state name.

### 3. Identity

Every identifier states **who assigns it, its scope, whether it is reused and how it round-trips**. Session, execution, rule, request, event and hold identities are never reused within their scope: **a new logical entity never takes over an existing identity**. An idempotent reference to the *same* logical entity (a repeated creation request that returns the existing session, a query by id) is not the creation of a new one and does not reuse an identity. A session id never confers authority (see 6). Identifiers are opaque strings; Kafka api keys and error codes stay numeric (ADR-0004).

**Identity table (rows this ADR fixes; the remaining rows are in `docs/design/api-resource-model.md`, 1.3, which stays a working record).** "Data-plane connection" is the connection of a Kafka client to a broker endpoint a session advertises, and nothing else; the gRPC channel of a consumer to the host is the *consumer control connection* and the one between the host and a sidecar the *backend control connection* (`docs/design/java-remote-mapping.md`, section 5). New text does not use a bare "connection" where they could be confused.

| Identifier | Assigned by | Scope | Reused? | Round-trips as |
|---|---|---|---|---|
| data-plane connection id (`ConnectionId`) | the backend, when it accepts the connection | one session | never within the session: a reconnecting client is a **new** data-plane connection with a new id | opaque string; carried as a separate, optional field of connection and request evidence, and **absent means not reported**, never defaulted |

### 4. Relationships and lifetimes

Four relationships are kept apart: **owns** (controls the lifetime), **references** (uses without controlling it), **controls** (may issue commands) and **observes** (may read). An ownership tree alone does not describe the model.

- A **session** owns its rule installations, their holds, its subscriptions and its recorded evidence. A closed session id is never reused (ADR-0010).
- A **backend process** belongs to the registry or to an external operator, **not** to a session. Closing a session or the last handle does not stop the process (ADR-0014).
- A **live execution** creates and owns exactly one session. The session is closed during finalisation (ADR-0012: **the session closes before the trace drains and before assertions run**); the execution then completes. Its **terminal result remains queryable for a bounded period independently of the session**; it is lost with the host unless durable storage is explicitly provided. Executing against a **borrowed** (externally owned) session is not part of this decision.
- **Connection, attachment and session have independent lifetimes.** Loss of a recoverable connection never by itself destroys a session. A session is reclaimed on explicit closure, on expiry or revocation of its ownership, or on authoritative owner-death detection (for example the launcher's stdin EOF); a recoverable disconnect is none of these.
- A **reclaimed or closed session leaves a bounded terminal record** with an explicit expiry. Recovery authority to read it is **established before closure** and does not depend on the close acknowledgment; it permits no mutation. Retention of the record and expiry of the recovery authority are coordinated.

### 5. State, outcome and indeterminacy

- A scenario execution ends in exactly one of the existing outcomes (ADR-0004, ADR-0007, ADR-0012). Nothing but `Passed` is a pass.
- **`indeterminate` is not an outcome and not a state of any server-side resource.** It describes what a *querying client* knows when it cannot reach the host or the host has lost the record. It is never reported as, or converted to, a `ScenarioOutcome`, and never as `Passed`.
- A hold's release (and any equivalent command) has a determinable final state: a repeated or racing call receives the **already-established result**, not necessarily an error. Each operation has a defined **linearisation point**.
- **Command-level failures** (an operation could not be performed: invalid, not found, already exists, closed, timeout, cancelled, lost evidence, infrastructure) are distinct from **terminal scenario outcomes**, and their kinds survive every projection.

### 6. Authority

Possession of an identifier never confers authority. Authority is held by an **attachment** with defined rights, expiry, revocation and ownership-loss semantics. Revocation has a linearisation point: operations committed before it remain effective, later operations are refused, and active subscriptions end with a typed indication. **The mechanism** (bearer attachment credentials or authenticated principals with grants) **is not decided here.**

### 7. Evidence layering

Three kinds of evidence are never substituted for each other: an **acknowledged command**, an **observed effect** (an event in the trace) and a **state witness** (an authoritative read of broker state). A claim names which of the three supports it. A witness carries its provenance, an event frontier and an explicit **consistency and ordering guarantee** supplied by the backend; a backend that cannot substantiate the guarantee requested **refuses** that witness rather than returning a weaker one. Distinct witness kinds (a log-end-offset witness, a physical-log inspection, a Kafka `ListOffsets` observation) stay distinct. A completed trace supports a negative claim only within its declared observation scope and coverage. Resubscription never repairs lost evidence.

**Proposed reconciliation note (the evidence taxonomies, #54).** Three "three kinds of evidence" lists exist and are **different axes**, not rivals. (1) This section: by **epistemic source**, an acknowledged command, an observed effect, a state witness. (2) ADR-0015 section 6 (Proposed): by **what an observed-effect record may prove**, processing completed, operation applied, state witness; it **subdivides the middle kind** of this section (and keeps the witness), and a withheld or discarded response is a further observed effect. (3) The workflow W20 (`docs/design/api-workflows.md`): by **who owns the evidence**, fault evidence (KESTREL), broker-state evidence (KESTREL, only if a witness is offered) and application evidence (the consumer's own). Fault evidence is an acknowledged command plus observed effects; broker-state evidence is a state witness; **application evidence is outside KESTREL's taxonomy** (KESTREL does not substantiate it). A claim names the kind of this section and, for an observed effect, the record of ADR-0015 section 6; it names an owner only where the consumer supplies evidence of its own.

### 8. Retry safety (the invariant, not the mechanism)

A remote mutation is never re-executed as a retry when the host cannot establish that re-execution is safe. Deduplication guarantees are explicitly scoped and bounded. Once they are unavailable, the host refuses the retry or reports an indeterminate result. **No durable exactly-once guarantee is promised.** Every remote state-changing command carries an operation identity, distinct from the identity of the resource it changes. The **admission mechanism** that upholds the invariant (a sequenced command stream with epoch and fencing, server-issued admission windows, or another bounded strategy) is **not** decided here (E15-M): it belongs in the remote-control ADR after adversarial tests of concurrency, eviction and reconnect behaviour.

## Not decided here

The transport and host of the remote API (E1); the authorisation mechanism (E2); the admission mechanism (E15-M); isolation models beyond "a session per execution" (E7); forward-compatibility rules for remote consumers and the sealed-type break policy for remote use (E10); distribution of the host (E14); the portable assertion vocabulary; borrowed-session execution; durable storage of terminal and operation records. Any Java or remote signature, endpoint or message.

## Changes it needs

None are made by this ADR.

- **ADR-0012:** a witness step and an evidence record, remote workload coordination (drafted separately, preserving the current close-before-drain sequencing until amended).
- **ADR-0006:** hold events, a witness record, mechanism and origin, connection identity (with the slices that add them; see ADR-0015).
- **ADR-0014:** the handle gains await, state, holds and a trace finisher. Several of these change source or binary compatibility (for example `ClusterMutationPort.execute`): `docs/design/api-validation.md` section 4.1 is the **working compatibility analysis**, pending verification under #132, and is not authoritative; ADR-0008 remains the accepted compatibility policy (pre-1.0 and post-1.0 rules).
- **ADR-0010 / ADR-0011:** typed backend-wire error kinds, so distinct failures reach Java instead of collapsing to a transport failure.
- A **remote-control ADR** for E1, E2, E14, E15-M and the remote scenario model.

## Consequences

- The Java and remote surfaces can be designed against one vocabulary, and the lifecycle and distributed-control questions are settled before signatures and endpoints.
- The model fixes only what the workflows demand, and leaves mechanisms open that need adversarial testing first.
- The ADR is Proposed: acceptance, like ADR-0015's, is an explicit decision, and neither implies the other.
