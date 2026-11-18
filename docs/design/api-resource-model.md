# KESTREL API: resource model and architectural decisions (A9, steps 1 and 2)

**Status:** working draft for review (#54). Design only. This is the checkpoint **before** any Java signature or remote endpoint is proposed: a conceptual resource model and lifecycle (step 1), and an analysis of the four decisions that shape it, E3, E4, E6 and E15, with E1 and E2 evaluated alongside (step 2). Every recommendation is a **starting hypothesis** to be reviewed against W1-W19 (`api-workflows.md`), not a settled decision. ADR-0015 is used as a provisional baseline, pending acceptance.

**Reading guide:** *concepts* below are not necessarily distinct public classes or remote resources. Each concept is classified as one of: **resource** (has identity, owner, state and a lifecycle the consumer manages), **evidence** (a recorded fact, identified but not managed), **value** (immutable data), or **view** (derived from other things, not stored).

## 1. Step 1: conceptual resource model

### 1.1 Concepts, kinds, identity and ownership

| Concept | Kind | Identity (assigner, scope, reuse) | Owner | Exists today? |
|---|---|---|---|---|
| **Backend process** (a sidecar or other simulator host) | resource | none exposed; owned by `BackendRegistry` | registry (or external operator) | yes (internal) |
| **Cluster session** | resource | `ClusterSessionId`; assigned by the consumer's adapter (client-chosen on the wire, ADR-0010); scope: one backend process; never reused | the creating owner | yes |
| **Cluster handle / attachment** | resource | the consumer's access to a session: in Java a handle object; remotely an *attachment* with its own credential | the holder | Java: yes; remote: no |
| **Scenario definition** | value | name (+ version); no runtime identity | n/a | Java: yes (`Scenario`) |
| **Execution** (one run of a scenario) | resource | execution id; assigned by the consumer or host; scope: host; never reused | the submitter | Java: implicit (a `run` call); remote: no |
| **Rule installation** | resource | `RuleId`; caller-chosen; scope: session | the session | yes |
| **Rule application** (one match and what the rule did) | evidence | (`ruleId`, `requestId`, scope key) via `RuleMatched` / `FaultApplied` | the trace | yes (events) |
| **Hold** (a withheld response or held request) | resource | (`ruleId`, `requestId`); scope: session | the rule installation that created it | no (proposed, ADR-0015, #58, #125) |
| **Observation subscription** | resource | subscription id (remote) / a `Flow.Subscription` (Java); carries a position | the subscriber | Java: yes |
| **Trace** | evidence + view | a session's event log; positions are `sequence` (session-scoped, from 1) | the session | yes |
| **State witness** (a read of broker state) | evidence | (`witnessId`), carrying an event frontier and provenance | the trace (once recorded) | no (#62) |
| **Remote operation** (a mutating remote command) | resource (bounded) | operation id; client-assigned; scope: session | the session | no |
| **Client principal** | resource | credential; scope: host | the host | no |
| **Capability set** | value | ids | n/a | yes |
| **Outcome** | value | n/a | n/a | yes (`ScenarioOutcome`) |

### 1.2 Ownership relations

```text
host (process) ─┬─ owns ─► backend processes            (registry lifetime)
                └─ owns ─► sessions ─┬─ rule installations ─► holds
                                      ├─ observation subscriptions
                                      ├─ trace (events, witnesses)
                                      └─ remote operation records (bounded)
principal ── holds ─► attachment(s) ── address ─► one session
execution ── uses ─► exactly one session (it creates it); outlives neither the session nor the host
```

Rules of thumb that follow from ADR-0003, 0010, 0011 and 0014 and are carried over unchanged:

- Sessions are isolated; they may share a process; closing a session or the last handle does **not** stop the process (the registry does).
- A closed session id is never reused.
- A session's rules, holds, subscriptions and recorded operations die with the session.

What is **new** (proposed) is the attachment, the execution as a first-class identity, the hold, the witness and the operation record.

### 1.3 Identity table (principle 8)

| Identifier | Assigned by | Scope | Reused? | Round-trips as |
|---|---|---|---|---|
| session id | consumer side | one backend process | never | opaque string |
| execution id | consumer (preferred) or host | host | never | opaque string |
| rule id | consumer | session | after disarm: allowed only by the same fingerprint (see E15) | opaque string (<= 256 bytes) |
| request id | backend | session | never | opaque string |
| event id, sequence | backend | session | never | string; sequence from 1, gap-free |
| hold id | derived: (rule id, request id) | session | never | structured pair |
| operation id | consumer | session | never within the retention window | opaque string |
| witness id | backend | session | never | opaque string |
| attachment credential | host | host | never | opaque secret |

### 1.4 State machines (conceptual)

**Session:** `starting -> running -> closing -> released`; a failed start returns to *absent*, and the id may be retried. A closed id is *remembered*. (Today: implicit in the registry; not queryable.)

**Execution** (the consumer's view):
```text
submitted -> preflight -> running -> draining -> terminal(outcome)
                                  \-> terminal(cancelled)
(remote only) any state -> indeterminate   # status cannot be recovered
```
`indeterminate` is **not** an outcome. It is the answer to a *status query* that cannot be answered, and it is never `Passed` (W14).

**Rule installation:** `arming -> armed -> disarmed`; or `-> ended` when the session ends; `failed` if arming was refused. Its **status is a view**: backend acknowledgment plus the events that name it. A rule is *not* "done" after one match; occurrence scopes mean it may match many times (ADR-0005).

**Hold:** `held -> released | dropped | expired | abandoned`. `abandoned` covers session end and client disconnect. Release is idempotent: a repeated or racing release returns the already-established result (R3, R16).

**Remote operation:** `accepted -> applied | rejected`, or `unknown` once its record is gone while the session survives (W11). `unknown` is returned, never guessed.

### 1.5 Cleanup semantics by cause (principle 3, W8, W10)

| Cause | Session resources (rules, holds, subscriptions, operations) | Backend process | Execution status |
|---|---|---|---|
| Explicit session close | released (idempotent) | unchanged (registry-owned) | n/a |
| Scenario end (any outcome) | released after trace completion | unchanged | terminal(outcome) |
| Cancellation / deadline | released; holds `abandoned`; outcome per ADR-0012 precedence | unchanged | terminal(`Cancelled` or `Failed(DEADLINE_EXCEEDED)`) |
| Owner connection lost | reclaimed on **detection**; guaranteed only where the transport signals closure; a hung but live owner is eventual | unchanged | status recoverable by id if the host survives; else `indeterminate` |
| Host crash | all lost with the host | stopped by orphan prevention (stdin EOF) where applicable | `indeterminate` for any client that survived |
| Registry shutdown | all sessions closed first | stopped last | in-flight runs end `Cancelled` or infrastructure error, never `Passed` |
| Uncooperative workload | session released; the workload thread may outlive it and is **reported** | unchanged | outcome as above, plus a report |

### 1.6 Evidence layering (principle 5, R17)

Three distinct things, never substituted for each other:

1. **Acknowledged command**: the host says the operation was accepted or applied (arm returned; mutation returned).
2. **Observed effect**: an event in the trace (matched, applied, response written, closed).
3. **State witness**: an authoritative read of broker state, carrying provenance and an **event frontier** ("as of sequence N") so it can be placed against events.

A claim in a result names which of the three supports it.

### 1.7 Java projection versus remote projection

| Concern | Java | Remote |
|---|---|---|
| Session access | handle in process | attachment (credential) to a session on a host |
| Ownership | the handle holder / registry | the principal; survives a single connection (see E2) |
| Awaiting | blocking calls with bounds and `Flow` subscriptions | asynchronous operations plus streamed events, with the same bound and cursor semantics |
| Scenario | `Scenario` value plus a `WorkloadDriver` run on a thread | declarative definition or reference plus an externally coordinated workload (E3) |
| Failure | exceptions (`BackendError`) and `ScenarioOutcome` | typed errors and outcomes carrying the same kinds; plus `indeterminate` |

The two projections must have **equivalent observable semantics**; they need not use the same execution mechanism.

## 2. Step 2: decisions

Each decision lists options, an evaluation against the workflows, a **starting hypothesis**, rejected alternatives, ADR impact and compatibility consequences. Reviewers may reverse any hypothesis.

### 2.1 E3: remote scenario definition and workload coordination

**The two remote modes.** The workflows need an *imperative* remote use of a cluster (W1-W4, W11, W17, W19: open, arm, wait, observe, release) **and** a *declarative* remote execution of a scenario (W7, W14, W15). The imperative mode is the remote projection of `ClusterHandle`; it exists whatever is chosen for scenarios.

| Option | Description | Strengths | Weaknesses |
|---|---|---|---|
| **A. Declarative definition + externally coordinated workload** | The consumer submits a scenario *definition* (steps, assertions, variants, premises) in a portable form; the host runs the engine; the consumer's workload is started and ended by signals | Same engine and outcome semantics; variants and premises are available (W15); no foreign code in the host | Needs a portable assertion vocabulary; workload coordination protocol |
| **B. Scenario by reference** | The consumer names a scenario compiled into the host | Simplest; reuses Java scenarios as they are | Not user-extensible by a Go/Node author; couples scenarios to host releases |
| **C. Remote step-by-step** | The client drives each step as a command | Uses only imperative mode; trivial host | The consumer re-implements the engine's semantics (one trace, deadline, drain, premises); outcomes become the client's job |
| **D. Client-supplied code run on the host** | | | Rejected: arbitrary foreign code in the host; not portable; a security and lifecycle liability |

**Starting hypothesis:** **A**, with **B** as a degenerate case (a reference is a stored definition), and **C** available through the imperative mode without being the scenario mechanism. The Java and remote *execution mechanisms* may differ (Java runs the `WorkloadDriver` on a thread; remote coordinates an external workload), provided the observable semantics are equivalent (R15, R18).

**Open sub-questions for A**
1. Assertion vocabulary: which assertions are declarative over the trace (the `EventTrace` query vocabulary is the natural basis) and which must be evaluated by the consumer from its own workload evidence (#69)? Evaluation by the consumer must feed back into the typed outcome somehow, or the outcome is only the host's part.
2. Workload coordination: a host-to-client "start workload when armed" signal, a client-to-host "workload finished" report with typed observations, and what the host does if the workload never reports (deadline, cancellation).
3. Whether a scenario definition is versioned so older clients keep working (W13).

**ADR impact:** new ADR for the remote control API; ADR-0012 gains a statement of remote workload coordination (additive); ADR-0008 gains the host's distribution (new artifact, E14). **Compatibility:** `Scenario`, `Step` and `Assertion` are Java types; a portable definition is a *new* representation mapped onto them (as `kestrel-adapters/scenario-yaml` already envisages), so the Java types need not change; a closed set of declarative assertions is a new, small vocabulary.

### 2.2 E4: rule lifecycle

**The problem (R1).** A rule installation has one lifetime; its *applications* (matches) and *holds* have others. One rule may match many requests and hold several responses.

| Option | Description | Strengths | Weaknesses |
|---|---|---|---|
| **A. Rule as the only resource; applications and holds are events** | Status and effects are all read from the trace | Smallest surface; no new managed types | A hold needs an addressable *release* and a lifecycle (W2, W3, W8): events alone cannot be operated on |
| **B. Rule installation resource + holds as addressable effects of a rule; applications as evidence** | Installation has a status (a view); a hold is addressed by (rule, request) and has its own state machine; applications remain events | Matches the lifetimes; only what needs operations is a resource | Two addressing levels |
| **C. Every entity a first-class resource** (rule, application, hold) | | Uniform | Heavy; applications need no operations; invites state duplication of the trace |

**Starting hypothesis:** **B.** Rule installation status is a **view** over backend acknowledgment and events, not separately stored state. A hold is the only effect that needs its own operations (`release`, `drop`, `cancel`), addressed as (rule id, request id), with an idempotent release (R3, R16). Match counts and "has fired" are derived from events. Do not assume applications need independently managed public resources.

**Consequences to check:** W2 (hold established before the change; status "held" must be observable and awaitable); W8 (holds `abandoned` on session end; cleanup visible); W16 (which rule executed is evidence); the evidence-independence rule of E4's binding constraint (fault evidence must not depend on resource status).

**ADR impact:** ADR-0015 supplies the actions; the hold lifecycle and the release handle are #58/#68 and belong in a new resource-model ADR. **Compatibility:** `FaultInjectionPort.arm` returns `ArmedRule(id, replayCursor)`; extending it to carry hold access is additive on the Java side and a new surface remotely. `ReplayPosition`/`replayCursor` is the basis for await (E5).

### 2.3 E6: state witnesses versus ADR-0012

**The conflict.** ADR-0012 closes the session before the trace completes and assertions run, so a witness read *during or after* assertions cannot rely on a live cluster.

| Option | Description | Strengths | Weaknesses |
|---|---|---|---|
| **A. No state in scenarios; witnesses only through the imperative handle** | Keep ADR-0012 unchanged | No ADR-0012 change | Scenarios cannot assert on state (W1, W3) |
| **B. Witness capture as a recorded step/operation** | A step (or handle operation) reads state while the session is open; the result is **recorded in the trace** as evidence with its provenance and event frontier; assertions then run after completion on the complete trace | ADR-0012's sequencing is unchanged; witnesses are placed against events; one trace remains the source of truth | New trace record type; the backend must supply a frontier |
| **C. Assertions read state with the session still open** | Amend ADR-0012: close after assertions | Direct | Changes a verified ADR; weakens "trace completed before assertion"; non-determinism if state changes during evaluation |

**Starting hypothesis:** **B.** It keeps ADR-0012's "assertions run on a completed trace" and adds a **witness record** (amending ADR-0006's record set and adding a step kind to the scenario model). A witness is **never inferred from events** and an unsupported witness fails closed (`CapabilityMissing`, ADR-0004). It carries: what was asked, provenance (backend, mechanism), completeness, and the event **frontier** at capture. A backend that cannot give a frontier advertises a weaker witness kind, and the result says so (R17). A final-state witness captured **at close** (before release) can be offered as a convenience without changing the ordering rule.

**Open sub-questions:** whether kfake can supply a frontier without an upstream hook (#121); the query vocabulary (#62); whether witnesses count toward the `neverAnswered`-style completeness (they do not).

**ADR impact:** ADR-0012 amended (new step kind, evidence record); ADR-0006 amended (witness record); ADR-0010 unchanged (v1 carries no state queries; a protocol bump is a backend-wire matter under #62). **Compatibility:** `Step` and `ScenarioEvent` are sealed: adding a variant is additive pre-1.0 and breaking after 1.0 (ADR-0008); `StateInspectionPort` already exists on the SPI and gains meaning.

### 2.4 E15: remote operations across retries, disconnects and restarts

**Key observation.** In this architecture a session's lifetime and the host's lifetime coincide for a launched backend: when the host restarts, its sessions are gone, and so are the effects of any command on them. The ambiguity therefore exists mainly **while the host is alive and the connection fails**, which a bounded, in-memory record can resolve. The exception is a **persistent or external backend** whose cluster state outlives the host.

| Option | Description | Strengths | Weaknesses |
|---|---|---|---|
| **A. No deduplication** | The client re-reads state to decide | Nothing to build | Unsafe for non-idempotent commands (add broker, create rule) |
| **B. Natural idempotency by caller-chosen identity** | Session id and rule id are already caller-chosen: re-submitting the same id **with the same content fingerprint** returns the existing resource; a different content with the same id is a conflict | Already how session start works (ADR-0010) | Only for operations that *have* an identity |
| **C. Client-assigned operation id + bounded record** | Each mutating command carries an operation id; the host keeps `(operation id -> result)` for the life of the session (bounded count and time); a query resolves an id; a lost record returns **`unknown`** | Covers non-natural operations (add broker, remove broker, move leader, create topic) | A retention bound; a defined lifetime |
| **D. Durable operation log** | The host persists operation records | Survives host restart | Storage and failure model; only valuable for external persistent backends |

**Starting hypothesis:** **B + C.** Use natural idempotency wherever an identity exists; require a client-assigned operation id for the rest; keep records for the session's life within a stated bound; resolve by query; return an explicit **`unknown`** (never a guess) when the record is gone while the session survives. After a host restart the answer is "session unknown or ended", which is a different typed result. **Do not promise durability** until its storage and failure model are defined (D), and say so for external persistent backends.

**Scope for the resolution rule:** *deduplication is scoped to the session and bounded; ambiguity is resolved by query or by inspecting cluster state; the API never infers success or failure from silence.*

**ADR impact:** a clause in the new remote-API ADR. **Compatibility:** none on existing Java types (the in-process API has no retry ambiguity); the remote surface is new. `ClusterMutationPort.execute` returns nothing today; returning the effect (identities assigned, W17) is an additive change with a source-level impact on implementers of the SPI.

### 2.5 E1 and E2, evaluated alongside

They constrain the remote resource model even though they are not decided here.

**E1: host and transport.** Candidates: gRPC to a Java host (natural for streaming events, bidirectional flow control, typed errors); HTTP/JSON with server-sent events (browser- and curl-friendly; weaker flow control); a stdio line protocol (what the spike used; poor concurrency and no multiplexing). The workflows require: concurrent operations (W2, W8), streamed events with positions (W4, W5), bounded waits (W1), asynchronous status queries (W14) and reconnection (W11, W14). **No option is selected.** Evaluate by implementing nothing: score each option against W1-W19.

**E2: ownership and authorisation.** The backend wire ties session ownership to the control **connection** (ADR-0011). That does not carry over: W11 and W14 *require* that a client can reconnect and resume. Candidates: connection-bound (rejected for the remote API by W11), **attachment credentials** (a bearer secret returned at open and presented on every call, with per-credential rights: owner, operator, observer), and mutual-TLS identities. A hung but live owner makes any heartbeat-based reclaim *eventual*, not immediate (W10). **No option is selected;** attachment credentials with rights are the working hypothesis because they satisfy W10 (different rights; the merely informed are refused) and W11 (reconnect resumes).

## 3. Cross-decision interactions

| Interaction | Effect |
|---|---|
| E4 (holds) with E15 | A hold's `release` is an operation: it must be idempotent by (rule, request) and resolvable if its acknowledgment is lost. |
| E4 with E6 | A witness taken during a hold is only meaningful with an event frontier relative to the hold events (W3). |
| E3 with E15 | Execution status recovery (W14) uses the same operation-record mechanism, with the execution id as the identity. |
| E2 with E15 | Reconnecting resumes an attachment; the operation records belong to the session, not to the connection. |
| E1 with E3 | Streaming of workload signals and trace events favours a transport with bidirectional streams. |

## 4. ADR and compatibility ledger (cumulative, provisional)

| Item | Kind | Status |
|---|---|---|
| Resource model and identity (this document) | new ADR | to write after review |
| Remote control API (transport, ownership, operations, versioning) | new ADR | after E1, E2 |
| ADR-0012: witness step and evidence record; remote workload coordination | amendment | hypothesis E6, E3 |
| ADR-0006: witness record; holds' events | amendment (additive) | with #58, #62 |
| ADR-0014: handle gains await, rules and (optionally) state | additive extension | after A9 step 3 |
| ADR-0008: break policy for sealed hierarchies after 1.0 | existing, binding unless amended | E10 |
| `ClusterMutationPort.execute` result | additive Java change, source impact on SPI implementers | W17 |
| `BackendError` new kinds (not-found, already-exists, invalid-argument, ...) | additive pre-1.0; **breaking after 1.0** | E9 |

## 5. What this checkpoint asks of reviewers

1. Are the concepts and their classification (resource / evidence / value / view) right? In particular: holds as the only effect-level resource; rule status and execution status as views; witnesses as recorded evidence.
2. Confirm or reverse the starting hypotheses: E3 = declarative definition plus external workload coordination; E4 = option B; E6 = option B (recorded witnesses, ADR-0012 sequencing preserved); E15 = natural idempotency plus bounded operation records, no durability promise.
3. Confirm that E1 and E2 are evaluated against the workflows rather than decided now.

No signatures or endpoints are proposed here. After this checkpoint: step 3 (Java usage examples, then remote exchanges for the same workflows) and step 4 (validate against W1-W19, gap analysis, staged plan).
