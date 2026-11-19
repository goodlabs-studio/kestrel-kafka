# KESTREL API: validation, gap analysis and staged plan (A9, step 4)

**Status:** working draft for review (#54), accepted in direction as a **provisional A9 baseline** and corrected after review (section 4.1 compatibility classifications, J6 mechanism, post-close recovery authority, stage refinements). Design only. This closes the A9 design loop: provisional resolution of J1-J6, two adversarial interaction sketches for the areas the journeys did not exercise, the formal W1-W19 expressibility assessment, the gap analysis against existing Java types and ADRs, the tradeoffs and unresolved decisions, and a staged implementation plan. **No signature or endpoint is settled.** ADR-0015 remains a provisional baseline pending acceptance.

> **Superseded in part.** The remote-operation sketches in this document (operation ids with per-principal sequences, streams, epochs, a low-water mark, `retry-unsafe` and the reconcile read of a stream) are **design history**. The remote retry-safety contract is now a **client-supplied idempotency key plus `Operation.Get`**, with admission, conflict locks and settlement on the server: see `docs/design/remote-control-foundation.md` and the proposed ADR-0017. ADR-0017 is **Proposed**: its current proposal supersedes these illustrative sketches **for design purposes**, without becoming an accepted contract. The semantics (resources, evidence, lifetimes) of the resource model are unchanged.

Companion documents: `api-audit-and-principles.md` (audit, principles, decision register), `api-workflows.md` (W1-W19, R1-R19), `api-resource-model.md` (resource model, E3/E4/E6/E15), `api-journeys.md` (illustrative journeys, J1-J6).

## 1. Provisional resolution of J1-J6

Chosen as **design directions**; final representations wait for consolidation.

| ID | Direction | Constraints and cautions |
|---|---|---|
| **J1** await predicates | A **bounded, typed, composable event-query vocabulary**: closed and versioned operators over event type, rule, request, hold and field comparisons, with boolean composition | Serialisable and capability-checked. Java may add arbitrary *local* predicates over observed events, but those are not portable scenario definitions. No arbitrary executable predicates on the host; bound query complexity, result size and evaluation time. An await over existing events never retroactively matches requests against newly installed rules |
| **J2** attachment rights | **Explicit permissions** with owner / operator / observer as convenience roles | Permissions include: observe events, read witnesses, change topology, manage rules, release holds, coordinate workloads, cancel executions, manage attachments. **Only the owner delegates or revokes**; delegation never exceeds the delegator's authority. Reporting workload observations is an **execution-scoped** permission (it affects the verdict; it must not imply topology rights). Revocation has a **linearisation point**: operations committed before it stay effective, later ones are refused, active subscriptions end with a typed `revoked` event |
| **J3** terminal record | **Host-scoped**, indexed by session identity | The session id is never authorisation. Closing a session revokes its attachments, so recovery needs **recovery authority established *before* closure and independent of the close acknowledgment**: a read-only recovery capability issued at session creation, a client-supplied recovery verifier (the client chooses the secret and sends only a verifier, so nothing needs to survive a lost response), or a retained grant of an authenticated principal. It survives ordinary attachment revocation for a bounded period and permits **no mutation**. The **terminal record's retention and the recovery authority's expiry are coordinated**, so the host never retains a result no client can legitimately retrieve. After expiry the host distinguishes *unavailable history* from *confirmed failure* |
| **J4** workload assertions | **Host evaluates declarative assertions** over typed, provenance-labelled workload observations, combined with trace assertions, premises and the ADR-0012 precedence | A client-reported observation is **client evidence**, not an authoritative broker witness, and keeps that provenance. A portable assertion subset is defined; more expressive Java-only `ApplicationAssertion`s are extensions and do not serialise automatically. A consumer-supplied verdict would need its own trust and evidence semantics: out of scope |
| **J5** missing report | ADR-0012 precedence: a missing report at the deadline is `Failed(DEADLINE_EXCEEDED)` unless cancellation already won; an explicit completion with required observations missing is an `InfrastructureError`; a consumer disconnect alone is **not** a workload failure; an unrecoverable host failure gives the remote consumer an **indeterminate** answer, not an outcome | Coordination has defined ordering and retry: `ready`, `start` (authorisation), acknowledgment, `finished`. The **start signal is replayable** after reconnection, and a repeated notification never starts a second workload |
| **J6** operation ids (*superseded by ADR-0017's idempotency key*) | **Mandatory on every remote state-changing command**, including naturally idempotent ones | A resource id identifies the *resource*; an operation id identifies one *attempt*. Uniform tracing, authorisation and audit. Session and execution creation use host scope per principal. **Normative requirement (the only part fixed now):** *a remote mutation is never re-executed as a retry when the host cannot establish that re-execution is safe; deduplication guarantees are explicitly scoped and bounded; once they are unavailable the host refuses the retry or reports an indeterminate result.* **The mechanism is open** (see 5, E15-M): a sequenced command stream with epoch and fencing, server-issued admission windows, or another bounded strategy |

## 2. Two adversarial interaction sketches

These probe the five areas not exercised by the journeys. They are not new workflows: W8, W9, W10, W13 and W17 already establish the requirements.

### 2.1 Control-plane compatibility and authorisation (version handshake, revocation, recovery)

> **Design history.** The `HELLO` handshake, host sequence numbers and operation ids below are superseded for design purposes by the proposed [ADR-0017](../adr/0017-remote-control-api.md): ordinary gRPC versioning and a client-supplied idempotency key with `Operation.Get`. The properties they illustrate (version negotiation before any command, a linearised revocation point, recovery authority separate from attachments) are the intent; the exchanges are not the proposal.

Illustrative exchanges.

```text
→ HELLO       {client:"go-harness/0.4", apiVersions:[1,2], knownEventTypes:[...], knownActions:[...]}
← HELLO-OK    {apiVersion:2, host:"kestrel-host/0.7", capabilityVocabulary:"..."}
   (no overlap)           ← REFUSED {error:"incompatible", hostRange:[3,4]}     # before any command is accepted
   (unknown action later) → PUT rule {action:{futureAction:{}}}
                          ← 422 {error:"unsupported-action", names:"futureAction"}   # nothing changed (W13, newer client / older host)

owner revokes a-2 at linearisation point L (host sequence 118)
   a-2 has a command committed at 117        → remains effective
   a-2 sends a new command (seq 119)         → 403 {error:"revoked", at:118}
   a-2's event subscription                  → final event {type:"revoked", at:118}, then closed

client reconnects after the session closed (owner attachment revoked by the close):
→ GET /terminal/sessions/s-7f   (recovery authority established at session creation, not at close)  → 200 {final:"closed", operations:[...]}
   (recovery capability expired)                                       → 404 {error:"history-unavailable"}   # not "failed"
→ GET /terminal/sessions/s-7f   (only the session id)                  → 401/403
```

**Shows:** version negotiation precedes every command; an unknown *action requested by a client* is refused before any change, while an unknown *event received by a client* is the client's compatibility policy (W13's two directions); revocation is a point in the host's own order; recovery authority is separate from the closed session's attachments; "history unavailable" is distinct from "failed".

### 2.2 Concurrent execution and cluster administration (topology queries, isolation, cancellation)

> **Design history.** `operationId` and `seq` in these exchanges follow the superseded sequenced-operation sketch; the current proposal is ADR-0017's idempotency key. Isolation, topology sources and linearised races are unaffected.

```text
→ POST /executions {executionId:"x-5", operationId:"op-31", seq:31,
                    isolation:{scope:"session", level:"guaranteed"}, scenario:{...}}
← 202 {state:"preflight"}                    (or) 422 {error:"isolation-unsupported", offered:"best-effort"}   # never silently weaker

→ GET /sessions/s-9/topology?source=observed         ← {source:"observed", asOfPosition:230, brokers:[...], leaders:[...]}
→ GET /sessions/s-9/topology?source=authoritative    ← {source:"authoritative", ...}   (or) 422 {error:"unsupported", source:"authoritative"}
   # intended / observed / authoritative are different answers and are labelled; a backend that has only one says so

racing commands on hold h-9:
   T1 release(h-9, op-40)   and   T2 cancel(x-5, op-41)
   host order: cancel linearises first (position 305) → hold abandoned by cancellation
   release(h-9, op-40)   → 200 {state:"abandoned", cause:"execution-cancelled", at:305}   # the established result, not an error
   cancel(x-5, op-41)    → 200 {state:"terminal", outcome:"cancelled"}
   trace: hold.abandoned{holdId:h-9, cause:"execution-cancelled"} at 305
```

**Shows:** isolation is requested with a scope and a level and is enforced or refused; topology answers name their source; racing operations have a defined linearisation point and each caller gets the already-established result, observable in the trace. Cancellation of an execution is the same kind of command as every other (operation id, rights, linearisation).

## 3. Formal expressibility assessment (W1-W19)

> **Historical architectural assessment.** The Java/remote expressibility conclusions remain provisional design evidence. Remote protocol mechanics in this matrix, including `HELLO` and operation sequences (`IDEM`), have been superseded by proposed ADR-0017's generated-gRPC-binding and idempotency-key model. They are not current protocol requirements.
>
> W20 (independently orchestrated SUT recovery) was added after this assessment and is not scored here. It is built from primitives the assessment already covers (a rule armed before traffic, observations, witness refusal) and adds the externally orchestrated ownership model of ADR-0014.

Legend: **J** = Java projection, **R** = remote projection, both judged on whether shared primitives express the workflow naturally. Primitives: **AWAIT** (await by position with a typed query), **TYPED** (sealed typed results), **IDEM** (identity + fingerprint + operation id/sequence), **OPREC** (operation records and terminal records), **ATTACH** (attachments with permissions), **EVID** (labelled evidence: source, provenance, frontier, consistency), **EFFECT** (mutations returning their effect), **HOLD** (hold resource), **EXEC** (execution resource with retained result), **ISO** (isolation request with a guarantee level), **TOPO** (topology query with source label), **HELLO** (version handshake).

### 3.1 Projections and failure semantics

| W | Java | Remote | Failure semantics distinguishable? | New operation required? |
|---|---|---|---|---|
| W1 baseline loss | AWAIT, EVID, TYPED | same + IDEM | refusal / timeout / lost / witness-refused: yes | none |
| W2 hold + topology | HOLD, AWAIT, TOPO, EFFECT | same | refusal / released-twice / abandoned / blocked-connection: yes | **TOPO** (a query of existing kind, source-labelled) |
| W3 hold request | HOLD, EVID | same | yes | none |
| W4 late subscriber | AWAIT | AWAIT (resumable stream) | yes | none |
| W5 observation loss | AWAIT, TYPED | same | `lost` carries both positions: yes | none |
| W6 negative claim | EVID (scope, attribution) | same | undecided / decided / refused / still undecided: yes | none |
| W7 refusal at open | TYPED (open result) | same | three stages distinct: yes | none |
| W8 termination | EXEC, HOLD, OPREC | same + status by id | outcomes, `abandoned`, uncooperative-workload report, client-side `indeterminate`: yes | **cancel** (a command like any other) |
| W9 repeated runs | ISO | ISO | guaranteed / refused / allowed best-effort: yes | **ISO request** (a parameter of open/submit, not an operation) |
| W10 clients | n/a in process | ATTACH | forbidden / revoked / expired: yes | **revoke** (a command on an attachment) |
| W11 lost ack | n/a in process | IDEM, OPREC, terminal record, admission | applied / rejected / unknown / retry-unsafe / session-ended: yes | none |
| W12 vantage | endpoints in the open result | same | configured vs verified: yes | none |
| W13 version skew | n/a | HELLO, typed unsupported-action | refused at connect / refused action: yes | **HELLO** (connection setup, not a workflow operation) |
| W14 remote scenario | `ExecuteScenario` (existing) | EXEC, workload coordination, status by id | known outcome / status / unknown / client-side indeterminate: yes | none |
| W15 variants | existing selection | same result fields | `Invalid` / `Inapplicable` / `Unsupported`: yes | none |
| W16 overlapping rules | EVID (which rule executed) | same | refused-before-traffic / executed / matched-not-executed: yes | none |
| W17 topology admin | EFFECT, TOPO | same | refused-unsupported / conflict: yes | none |
| W18 synthetic vs broker | EVID (mechanism, origin) | same | distinct mechanisms: yes | none |
| W19 attribution | EVID (attribution) | same | `unknown attribution` explicit: yes | none |

**Conclusion, stated carefully.** The shared primitives *appear sufficient* for W1-W19 as an architectural coverage analysis; the correctness of the operation compositions and their **concurrency and temporal guarantees remain subject to executable contract tests** (notably the cancellation race, deduplication eviction, and the workload start/reconnect protocol). The illustrative exchanges cannot prove them.

**Verdict on special-purpose operations.** The five additions (TOPO, cancel, ISO, revoke, HELLO) are not special-purpose operations for a single workflow: each is an instance of an existing primitive (a source-labelled query, a command with operation id and linearisation, a request parameter with a guarantee level, a command on an attachment, connection setup). No workflow needed an operation that is awkward to compose from the shared primitives. Conversely, **no primitive moves deterministic execution or validation back onto the consumer**: the host owns variant selection, premises, assertion evaluation, outcome precedence and drain.

### 3.2 Ownership, evidence, portability and compatibility

| W | Owns / controls / disposes | Evidence that proves the claim, and its completeness | Capabilities required, and when unavailable | Existing types, SPIs or ADRs touched |
|---|---|---|---|---|
| W1 | session: owner; rule: session; disposed at close | events (trace) + a witness of declared kind and consistency | `fault.arming`, `observation.*`, after-apply fault, witness kind; refused at open or at witness request, never inferred | `ClusterHandle` (await, state), `ArmedRule` |
| W2 | holds: the rule installation; released by an operator | events + topology source + witness | hold, topology, witness; refused | new action; `ClusterMutationPort` effect; ADR-0015 |
| W3 | same | witness consistency relative to hold events | request hold, witness-after-frontier | ADR-0015, #125 |
| W4 | subscriber: its own subscription | historical replay | replay retention | none (ADR-0006 stands) |
| W5 | subscription | declared loss range | n/a | none |
| W6 | n/a | trace scope, completeness, attribution | attribution fields | `EventTrace` additions (scope) |
| W7 | n/a | negotiation result | compatibility profile | none |
| W8 | execution: submitter; session: execution; process: registry | execution record, abandoned holds | cancel right | ADR-0012 (finalise order unchanged) |
| W9 | per-execution session | isolation level in the result | isolation capability | none (ADR-0003 sessions) |
| W10 | attachments: owner | audit of grants | ATTACH | new surface |
| W11 | operation records: host | operation/terminal record, admission | n/a | new surface |
| W12 | n/a | endpoints per vantage point, verified flag | endpoints | `BootstrapEndpoints` (additive) |
| W13 | n/a | negotiated version | n/a | new surface |
| W14 | execution: submitter, retained result: host | typed outcome, selection, premises, client evidence labelled | assertion vocabulary | `Scenario`-to-portable mapping; ADR-0012 |
| W15 | n/a | selection and verdicts | compatibility registry | none |
| W16 | n/a | rule-executed vs matched-only | typed selectors | ADR-0015 §8 |
| W17 | topology: session | effect and observed topology | mutation kinds | `ClusterMutationPort`, `AddBroker` and similar results |
| W18 | n/a | mechanism and origin on `FaultApplied` | mutation kinds (#63) | event record (additive) |
| W19 | n/a | attribution on events | connection id (#120) | event fields (additive) |

## 4. Gap analysis against existing public types, SPIs and ADRs

### 4.1 Java

A change being *conceptually additive* does not establish Java **source** or **binary** compatibility. Source breaks affect code that is recompiled; binary breaks affect already-compiled consumers or implementers (linkage errors). "Implementers" means backend and SPI authors; "callers" means consumers of the API.

| Item | Change | Source | Binary | Notes and options |
|---|---|---|---|---|
| `ClusterHandle` | new abstract methods (await, state, holds, trace finisher) | breaks **implementers**; callers unaffected | an implementer not recompiled throws `AbstractMethodError` when a new method is called; callers unaffected | Mitigate with `default` methods that throw `CapabilityMissing` (consistent with ADR-0014: never a no-op), or a separate interface. Handle implementations are internal today, which limits the practical impact |
| `ArmedRule` | richer result | preserved if the record's components and constructor stay | same | Prefer a **successor type** (for example `RuleInstallation`) over changing the record's shape; keep `ArmedRule` available |
| `RuleAction` (sealed) | new variants | **before 1.0**: allowed, listed in release notes; **after 1.0**: breaking (ADR-0008) for exhaustive consumers | same | |
| `ScenarioEvent` (sealed records) | new variants **and** new fields | new variants: as above. **Changing an existing record's components breaks its canonical constructor and compiled consumers** | constructors change descriptor: binary break | Add fields through new variants, or keep the existing canonical constructor and add a new one and accessors |
| `Step` (sealed) | witness variant | as `RuleAction` | same | |
| `BackendError` (sealed) | new kinds | as `RuleAction`; exhaustive consumers can break | same | Also needs the wire taxonomy (4.2): Java cannot deliver distinct errors while the adapter collapses them to `TransportFailure` |
| `ClusterMutationPort.execute` | return the effect instead of `void` | breaks **implementers**; callers that ignore the result recompile | **a different JVM method descriptor: binary-breaking for callers and implementers** (`NoSuchMethodError` / `AbstractMethodError`) | **Deliberate SPI-breaking change**, justified only before 1.0 and recorded in release notes; or **preserve `execute`** and add a separately named result-returning operation with a default that delegates. The register must describe it as breaking either way |
| `EventTrace` | declared scope and attribution | additive if the existing factories and construction contracts are intact | same | |
| `ResetCluster` | remove | a **breaking public API removal** | same | No implementer found, so practical impact is probably low; still listed in release notes before 1.0 |
| `StateQuery`, `StateSnapshot` | become real | additive only if existing implementers are not forced to satisfy new abstract members or constructors (none exist today) | same | Introduce concrete query/snapshot types as new subinterfaces |
| `BootstrapEndpoints` | per-vantage-point endpoints | adding a **method** is additive; **adding record components is not** | constructor descriptor changes | Add methods or a successor type |
| JUnit adapter | handle injection | additive if existing extension behaviour is preserved | same | |
| `BackendRegistry` | none required | n/a | n/a | |

### 4.2 Wire and SPI

| Item | Change |
|---|---|
| Control protocol v1 | unchanged for the consumer API (it is a backend wire). Needed for ADR-0015 and #62: new actions/events, state queries (protocol bump, finer capability ids), typed `ControlError` kinds (invalid-argument, not-found, already-exists) so the Java adapter stops collapsing them |
| Remote host | **new** artifact and protocol (E1, E14); not an extension of v1 |
| Go sidecar | capability derivation duplicated from Java (`Required()`): keep in step or generate |

### 4.3 ADRs

| ADR | Action | When |
|---|---|---|
| ADR-0015 | accept (explicit, separate decision) | before any fault-engine slice |
| ADR-0012 | amend: witness step and record; remote workload coordination | before the witness slice |
| ADR-0006 | amend: hold events, witness record, mechanism/origin, connection id | with the slice that adds each |
| ADR-0014 | extend: handle additions | with Java stage |
| ADR-0008 | decide sealed-type break policy for remote vs Java (E10); host distribution | before 1.0 and before the host slice |
| ADR-0010, 0011, 0013 | doc fixes D3-D6; ADR-0011 `acks=0` amendment (#56) | early, independent |
| **new** resource-model ADR | accepted from the resource-model document after review | before the Java stage |
| **new** remote-control-API ADR | transport, ownership, operations, versioning | after E1, E2 are scored |

## 5. Tradeoffs and unresolved decisions

### Main tradeoffs
- **Host-owned scenario engine** (consistent outcomes and one place for semantics) versus **consumer simplicity** (a declarative language the consumer must learn and the host must version).
- **Mandatory operation ids and sequences** (sound retries, uniform audit) versus **ceremony** for naturally idempotent commands.
- **Independent lifetimes of connection, attachment and session** (recoverability) versus **slower reclamation** after an unclean owner loss (bounded by expiry and, for local owners, stdin-EOF detection).
- **Typed composable query vocabulary** (portable, one await) versus **expressiveness** of arbitrary Java predicates (kept local).
- **Bounded retention** of terminal records and operation records (resource limits) versus **a gap** where history is unavailable; the API answers that honestly instead of guessing.

### Unresolved (carried forward, each with an owner)
| ID | Decision | Owner / next step |
|---|---|---|
| E1 | Host and transport | score against W1-W19 and the binding constraints; remote-control-API ADR |
| E2 (mechanism) | Bearer attachment credentials vs authenticated principals with grants | same ADR |
| E7 | Isolation models beyond "session per execution" | consolidation; isolation request is in scope, mechanism is not |
| E10 | Remote forward-compatibility rules; break policy after 1.0 | ADR-0008 decision |
| **E15-M** | Admission mechanism that upholds the retry-safety invariant: sequenced command stream with epoch/fencing, server-issued admission windows, or another bounded strategy. Concerns to test adversarially: concurrent clients sharing a principal, out-of-order arrival, eviction and watermark invariants under quotas, epochs after reconnect | separate design issue and adversarial BDD contract; belongs in the remote-control ADR, **not** the resource-model ADR |
| E14 | Host distribution and version coupling | with E1 |
| New | Borrowed-session execution: supported or not (first slice: not) | after the first host slice |
| New | Portable assertion vocabulary and observation format (#69) | scenario-definition design with #54 |
| New | Durable terminal/operation storage for external persistent backends | only if such a backend is adopted |
| Backend | Whether kfake can supply witness frontiers and holds without upstream changes | #121, #62 |

## 6. Staged implementation plan

Each stage ends with its acceptance contracts (BDD, per AGENTS.md) as failing tests written against the intended public surface first. **No stage starts before the design it implements is reviewed and the relevant ADR is accepted or amended.** Stages 2 and 4 may proceed in parallel after stage 1.

| Stage | Scope | Acceptance contracts | Gates |
|---|---|---|---|
| **0. Decide and document** | Accept ADR-0015 (explicit decision); accept resource-model ADR (narrow normative scope); prepare the remote-control ADR comparison, the E15-M design issue and the compatibility register; fix ADR doc drift D3-D6; record `acks=0` amendment path; create tracked issues for stage items | none (documents) | review of A9 |
| **1. Java API alignment and compatibility** | Contains **intentional breaking changes** (notably `ClusterMutationPort.execute` and removal of `ResetCluster`). `ClusterHandle` additions (await by position with a typed query, trace finisher, thread-safety contract), mutation effects, typed `BackendError` kinds **together with the backend-wire error taxonomy** (typed `ControlError` kinds and the adapter mapping, so distinct errors reach Java), `EventTrace` scope, JUnit handle injection | W1 (events only), W4, W5, W6 (cases 1-3), W7, W17 (effects) | ADR-0014 extension; sealed-type and binary/source compatibility register accurate; release notes |
| **2. Fault-engine slices (ADR-0015)** | #56 (matching, `acks=0`), #57, #58, #125, #63, #59, #60 in order of backend feasibility; each advertises only with its contract and evidence | W2, W3, W16, W18, W19 (per slice) | #121 route per cell; ADR-0015 accepted |
| **3. State witnesses** | #62: typed witness kinds, consistency guarantees, witness step and record | W1 (witness), W3 (witness), W6 | ADR-0012 and ADR-0006 amendments |
| **4. Remote host** | new ADR; split into two independently testable slices, both within #54. **4a, remote control foundation:** hosting, session ownership, attachments and authorisation, operation admission and reconciliation, versioning, events and resource lifecycle. **4b, remote scenario execution:** declarative definitions, variant selection, external workload coordination, assertions and retained outcomes. Neither needs every fault capability | 4a: W10, W11, W12, W13. 4b: W8, W9, W14, W15 (remote) | E1, E2 decisions; stage 1 complete; E15-M mechanism settled by adversarial contracts before 4a admission is implemented |
| **5. Hardening and migration** | quotas, retention tuning, security mechanism hardening, platform coverage, ORKA migration slices (#53) | repeatability, orphan and crash cases, second client | stage 4 |

Dependencies: 1 before 4's Java semantics; 2 and 3 provide the capabilities the remote surface will expose; 4 does not require every capability (honest refusal covers absent ones).

## 7. What this asks of reviewers

1. Confirm or amend the J1-J6 directions (section 1).
2. Do the two interaction sketches adequately cover the five remaining areas, and is the assessment in section 3 persuasive on the "no special-purpose operation" test?
3. Does the gap analysis (section 4) match your reading of the compatibility consequences, especially the sealed-type policy and the `ClusterMutationPort.execute` change?
4. Is the staged plan (section 6) the right order, and should stage 0 items become tracked issues now?

Accepting this document as the A9 design baseline would not accept any ADR, change any code or settle any signature; it would authorise preparing the resource-model ADR and the stage-0 issues for review.
