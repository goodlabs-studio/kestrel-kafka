# KESTREL public API: audit and design principles (#54)

**Status:** working draft for review. It is an audit baseline and a set of provisional design principles, **not** an accepted API and **not** a change to any ADR; it does not accept ADR-0015 as a side effect. Design only; no interfaces are settled here and nothing is implemented. This is step 1 of the API design review recorded on #54: the audit, the proposed principles and the decision register. Concrete Java and control-API interfaces follow after these are reviewed.

**Snapshot:** `origin/main` at `2b34629` (ADR-0015 merged as **Proposed / Planned**; #119 still open; #125 opened).

**How it was produced:** three read-only audits (Java public API; control protocol and Go sidecar; ADRs, issues and the #118 spike), each citing files. Reviewers noted that the three underlying audits were not independently reproduced either. Claims the author re-checked directly are marked **[verified]**; the rest are the audits' findings with their references and have not been independently re-read. Treat file references as starting points.

## 1. Audit deliverables

The audit is complete when each of these exists and has been reviewed.

| # | Deliverable | Where | Status |
|---|---|---|---|
| A1 | Inventory of the current Java public surface, classified IMPLEMENTED(tested) / PARTIAL / ABSENT | section 3 | drafted |
| A2 | Inventory of the control protocol v1 and its two ends, with what a consumer API may and may not inherit from it | section 3 | drafted |
| A3 | Normative inventory: accepted-ADR statements that constrain a public API | section 5 | drafted |
| A4 | Proposed-dependency inventory: ADR-0015 and issue proposals the API would rely on | section 5 | drafted |
| A5 | Area-by-area gap table: accepted contract, proposed, missing (nine areas) | section 3 | drafted |
| A6 | Defects and contradictions found, each with a proposed owner | section 4 | drafted |
| A7 | Requirements from the #118 spike and issues #54-#69, #93, #120-#125, split consumer-facing versus backend-internal | section 3, section 4 | drafted |
| A8 | Consumer workflows (BDD) that exercise the whole surface, including failure and concurrency | `docs/design/api-workflows.md` | drafted |
| A9 | Proposed Java interfaces and control-API design, with examples | `docs/design/api-resource-model.md` (steps 1-2: resource model and decisions E3/E4/E6/E15), `docs/design/api-journeys.md` (step 3: three journeys), `docs/design/api-validation.md` (step 4: J1-J6, interaction sketches, expressibility, gap analysis, staged plan) | drafted for review |

## 2. Reading the surface: four surfaces that are easy to confuse

1. **The Java consumer API** (what a JVM test author uses): `KestrelBootstrap`, `BackendRegistry`, `ClusterHandle`, scenarios, outcomes, the JUnit adapter. Public by the ArchUnit boundary.
2. **The remote consumer API** (what a non-JVM test author uses; #54): does not exist yet. It must express the *semantics* of surface 1 and is not a re-export of it.
3. **The backend SPI** (what a simulator implements): `ClusterBackend`, `ClusterSession`, the `port.out` ports. "Public" by package, but for backend authors.
4. **The backend wire** (control protocol v1): an infrastructure contract between the Java gRPC adapter and the Go sidecar. #54 says explicitly: do not freeze it as the consumer contract. It mirrors the SPI and the Java evaluator model, including Java-specific shapes (credit-based flow control, the `Preflight`/`ResolveCompatibility` split, `ControlError` kinds that mirror `BackendError`).

Surfaces 2 and 1 share semantics; neither may leak 3 or 4. Reusing genuinely consumer-facing ideas from 4 is allowed.

## 3. Audit results by area

Legend: **I** implemented and tested, **P** partial, **A** absent, **Acc** accepted contract, **Prop** proposed.

| Area | What exists (Java) | What exists (wire v1) | Accepted contract | Proposed | Missing |
|---|---|---|---|---|---|
| 1. Cluster lifecycle, ownership, cleanup | I: `BackendRegistry` (owner of sessions and processes, bounded close, retry), `KestrelBootstrap.openCluster`, sealed `ClusterOpening`, `ClusterHandle` (idempotent `close`, `Closed` after). Sidecar lifecycle: stdin-EOF orphan prevention, staged stop. | I: client-chosen idempotent session ids, `CloseSession` valid in any state, closed ids never reused, sessions owned by the creating control connection and released when it ends. | ADR-0010, 0011, 0014 | none | `ResetCluster` is a stub with no implementer [verified]. No explicit lifecycle-state query. Handle thread-safety is unstated. JUnit adapter cannot inject a handle. Hard-killed owner untested in the spike. |
| 2. Brokers, endpoints, topics, partitions, mutations | I: `ClusterSpecification` (brokers, topics with configs, endpoints, auto-create), mutations `CreateTopic`, `DeleteTopic`, `AddBroker`, `RemoveBroker`, `MoveLeader`. | I: same, via `ClusterSpec` and `ExecuteMutation`. | ADR-0011 | `ApplyMutation` (#57), more kinds, broker availability (#91), expand-partitions (#90) | No topology queries (brokers, leaders, coordinators). `AddBroker` returns no assigned id. One advertised host serves one vantage point (spike). `ClusterMutationPort` returns no effect evidence. |
| 3. Scenario definition, execution, cancellation, results | I: `Scenario` (steps, assertions, variants, premises, deadline), `StepScenarioRunner`, typed `ScenarioOutcome` (7 kinds), `ScenarioResult` with variant evidence. | A: scenario execution is not on the wire at all. | ADR-0004, 0007, 0012 | non-JVM scenario definition (declarative or by reference, #54), fragments (#93) | Remote execution, cancellation and result transport. `WorkloadObservations` is an empty marker. Cancellation is thread interrupt only. |
| 4. Matching, fault scheduling, phases, holds, releases | I: `FaultRule` = selector + phase + action; `arm`/`disarm`; `ArmedRule(id, replayCursor)`. Faults proven for Produce only. | I: `ArmRule`, `DisarmRule`. | ADR-0003, 0005, 0011, 0013 | typed predicates, `WithholdResponse`, `HoldRequest` (#125), `PatchResponse`, handles and leases (#68), mechanism/origin (ADR-0015) | No rule listing, status or hit count. No typed handle. No hold/release. No fault beyond Produce. No `BEFORE_SEND`. `acks` not selectable or observable. |
| 5. Events, correlation, sync, evidence loss | I: strict replay, gap-free sequence, backpressure, `ObservationLost`, three-valued `EventTrace`, typed optional fields. | I: `Observe` bidi stream with credit, `Subscribed`, `OBSERVATION_LOST`. | ADR-0006, 0013 | `ResponseWithheld/Released`, processing-completed, `OperationApplied`, connection id (#120) | No public await/barrier on the handle (`WaitFor` is a scenario step only). No public trace-collection or resubscribe helper. `ConnectionClosed(PEER)` carries no request or connection id. |
| 6. Broker-state inspection and witnesses | P: `StateInspectionPort` exists on the SPI; `StateQuery`/`StateSnapshot` are empty markers. Not on `ClusterHandle` [verified]. | A: v1 carries no state queries; adapter never advertises `state.inspection`. | ADR-0010 (stated absent) | typed witnesses with provenance (#62) | Everything. Also undecided: when assertions may read state (ADR-0012 closes the session first). |
| 7. Capability discovery and negotiation | I: derived requirements, `Preflight`, runtime recheck, `Unsupported(PREFLIGHT/RUNTIME)`, honesty check, Kafka-compat gate. | I: `GetCapabilities`, `Preflight`, `ResolveCompatibility`. | ADR-0004, 0007 | `fault.match.*`, evidence-gated advertisement | Handle path throws `CapabilityMissing` where the scenario path turns the same event into `InfrastructureError`; not stated for handle users. |
| 8. Errors, outcomes, diagnostics, concurrency | I: sealed `BackendError` (6 kinds), `ScenarioOutcome`, `ClusterOpening`, JUnit mapping. | P: `ControlError` kinds mirror `BackendError`; gRPC status carries finer distinctions. | ADR-0004, 0008, 0010 | none | No typed kinds for not-found, already-exists, invalid-argument, resource-exhausted: the Java adapter collapses them to `TransportFailure`. A duplicate rule id surfaces as a generic transport failure. Concurrency contract unstated. |
| 9. Versioning, compatibility, serialization, transport | I: `Negotiate` (integer range), additive-field rule, enum-zero-is-unspecified, unknown values are violations. Four versions kept apart. | I: v1 only. | ADR-0008, 0010 | control API versioning (#54) | No remote-consumer forward-compatibility rule (unknown event/action). No authentication or TLS. Sealed-hierarchy break policy after 1.0 vs ADR-0015's "additive". |

**Key observations behind the table**

- The Java side is the more complete surface: 1, 3, 7 and most of 5 are implemented and tested. The wire exposes only the backend half (no scenario execution).
- The consumer-facing gaps are concentrated in: awaiting, handles and status of rules, state, reset, topology, typed errors, and handle ergonomics.
- ADR-0015 is proposal only; nothing in it exists in code or protocol.

## 4. Defects and contradictions found

None of these is fixed or ticketed by this document. Each has a suggested owner.

| # | Finding | Evidence | Suggested owner |
|---|---|---|---|
| D1 | Design/hardening input, **not a vulnerability claim**: on the backend wire only `StartSession` checks which control connection owns a session; the other RPCs rely on knowing the id. The control plane is deliberately loopback-only and unauthenticated (ADR-0010, ADR-0014). Matters for the remote API, whose ownership and authorisation model must be designed separately (E2). | audit of `server.go`, `registry.go` [`open` uses `Lookup` only: verified] | #54 design |
| D2 | Error taxonomy too coarse for a remote consumer (see area 8). | audit of `ControlErrors` | #54 design |
| D3 | ADR-0010 still lists releasing sessions of a dead connection as open; ADR-0011 and the code implement it. ADR-0010 also describes per-demand relay, since replaced by credit. | ADR text | doc fix |
| D4 | `ConnectionCloseReason.BROKER_REMOVED` exists but ADR-0006 and ADR-0013 list three reasons. | ADRs vs code | doc fix |
| D5 | ADR-0003's per-request order still names `ResponseDelivered` (superseded by `ResponseWritten`). | ADR text | doc fix |
| D6 | `ArmRuleResponse.replay_cursor` is documented as optional; the sidecar always sets it. The `Preflight` comment says only some RPCs are session-scoped but also exempts `Preflight` and `ResolveCompatibility`. | proto vs server | doc fix |
| D7 | `ResetCluster` is a public-package stub with no implementation and no accepted semantics, while a session close is final and ids are never reused. | [verified] | #68 (decide: implement or remove) |
| D8 | A tension, not a present contradiction: ADR-0015 can call a new `RuleAction`/event variant additive *before* stable release, while ADR-0008 classes the same change as breaking after 1.0. The version context must be explicit. | ADR-0008 vs 0015 | API design (decision E10) |
| D9 | Handle `CapabilityMissing` versus scenario-path `InfrastructureError` for the same condition. | ADR-0004 vs 0014 | API design |
| D10 | `FaultApplied.action_kind` is an untyped string in an otherwise typed event set; for `acks=0` it records "disconnect" (to change under ADR-0015 section 8, #56). | proto, `session.go` | #56 / API design |
| D11 | Thread-safety and callback-executor of the handle ports are unstated. | audit of javadoc | API design |
| D12 | **Accepted inconsistency with an open alignment question** (not a new defect): JUnit `Inapplicable` fails by default while `SuitePolicy.failsBuild` skips; ADR-0008 records and preserves this. | ADR-0008 | API design |

## 5. Contract inventory

### 5.1 Normative (accepted): the design must honour these

- **Layering and surface** (ADR-0001, 0008): dependencies point inward; domain is JDK-only; no gRPC, protobuf, kfake, sidecar or launcher type in any public signature (enforced by `PublicApiBoundary`).
- **No remote orchestration in the request path** (ADR-0003): rules are self-describing, armed ahead, executed atomically inside the backend. "Observing a request and then sending a separate command is a race."
- **Sessions** (ADR-0003, 0010, 0011, 0014): every backend operation is session-scoped; client-chosen idempotent ids; close valid in any state; closed ids never reused; process, session and handle lifetimes are separate; orphan prevention by stdin EOF; control plane loopback-only; no auth/TLS in v1.
- **Handle** (ADR-0014): `bootstrapEndpoints()` never rewritten; unsupported operations throw `CapabilityMissing`, never no-op; the handle runs no steps and completes no trace; "never happened" needs a completed trace.
- **Identity** (ADR-0003, 0005, 0006): `eventId`, `ruleId`, `requestId`, `causedBy` are distinct; `sequence` starts at 1, gap-free, observation order only; request ids are session-scoped; capability ids are open strings with numeric Kafka ids (`api-N`, `code-N`).
- **Observation** (ADR-0006, 0013): strict replay; loss fails only that subscription and is never "did not happen"; completion never conceals a gap; typed fields are read, never inferred, and absence is not a default; `ResponseWritten` is not receipt.
- **Capabilities** (ADR-0004, 0007): fail closed; derived, not trusted; preflight before provisioning; runtime recheck; a capability cannot be advertised before its contract; compatibility is a separate axis.
- **Outcomes** (ADR-0004, 0007, 0008, 0012): only `Passed` passes; seven outcome kinds stay distinct; after negotiation `CapabilityMissing` is `InfrastructureError`.
- **Versioning** (ADR-0008, 0010): four versions never merged; additive protocol changes are optional fields and capability-gated; unknown enums and oneofs are violations.
- **Execution semantics** (ADR-0005, 0011, 0012): occurrence counts requests; one acting fault per request; `WaitFor` is observation-only; one trace per run.

### 5.2 Proposed (ADR-0015, not accepted): the API would depend on these

Mechanism versus error origin; phase guarantees; `WithholdResponse` (never / signal / bound), `HoldRequest` (#125), `PatchResponse`; typed predicates `fault.match.*`; evidence records (processing completed, `OperationApplied`, `ResponseWithheld/Released`); one acting rule per request regardless of phase; the `acks=0` change (non-additive to ADR-0011); a release handle with bounded wait on the arming result (#68). ADR-0015 is merged but its status is **Proposed**: acceptance is pending, and the API design should state which of its parts it assumes.

### 5.3 Requirements already stated by issues for the consumer surface

From #54, #55, #62, #68, #118 and the spike: external workload readiness and barriers; host- and container-reachable endpoints; arm/hold/release/mutate; trace and state retrieval; cancellation and cleanup; typed outcome and evidence preserved over the wire; process lifecycle including orphan detection; absent-stays-absent for every typed field; a bounded race-safe wait that also succeeds when the event preceded the call; handle/lease model with automatic restoration on failure, cancellation and deadline (#68); no arbitrary closures in the API (#56, #59).

## 6. Proposed design principles

Proposed for review; each ties to evidence above. Principle wording was tightened after the first review (changes noted).

1. **One semantic contract, two consumer projections.** KESTREL's *behaviour* is canonical, stated as an independently testable semantic specification (identities, lifecycle, outcomes, evidence rules). Java is the primary implementation and orchestration language (ADR-0002), but incidental Java object structures are not normative for remote consumers. The remote API projects the same semantics; not every Java class is exposed. A shared conformance suite, not shared code, keeps both consistent.
2. **Four surfaces kept apart.** Java consumer API, remote consumer API, backend SPI and backend wire do not leak into each other (section 2).
3. **Every resource has an owner, a lifetime and a bounded release.** Clusters, sessions, processes, subscriptions, rules and holds each state who owns them, what ends them and what a late call receives. Distinguish *local process death*, *remote client disconnection*, *session expiry* and *lease expiry*: they need not terminate the same resources. Cleanup is automatic on failure, cancellation and deadline.
4. **Fail closed, with typed, distinguishable failures.** Failure kinds survive every projection and no weaker behaviour is silently substituted. Distinguish **command-level failures** (an operation could not be performed: invalid, not found, already exists, closed, timeout, cancelled, lost evidence, infrastructure) from **terminal scenario outcomes** (`Passed`, `Failed`, `Unsupported`, `Inapplicable`, `Invalid`, `Cancelled`, `InfrastructureError`). `Inapplicable` is an outcome, not necessarily an operational error.
5. **Evidence over inference.** Events say what the backend observed; state witnesses say what is now true; neither substitutes for the other. Every answer states what it rests on. Absent stays absent. A completed trace supports a negative claim ("never happened") only **within its defined observation scope and coverage guarantees**; lost evidence is reported, never hidden.
6. **Declarative, self-describing control; synchronisation by position, not by polling.** Rules are data armed ahead of traffic (ADR-0003). Waiting means "from this position, until this condition, within this bound" and times out with a typed result. Two things stay separate: **replay of historical events** (a late subscriber can see an existing match) and **prospective rule matching** (arming a new rule never retroactively matches requests already handled).
7. **Capability-gated and honest.** Optional or parameterised behaviour is a negotiated capability with a contract, decided before provisioning; the vocabulary grows by ids, not schema. **Baseline semantics are mandatory and versioned**; capabilities do not substitute for versioned API contracts.
8. **Identity with a defined scope.** Every identifier states who assigns it, its scope (session, cluster, process), whether it is reused and how it round-trips. For the remote API this includes **operation identity** (see principle 14).
9. **Concurrency and resource bounds are part of the contract.** Beyond thread-safety: define the **linearisation point** of each operation and the outcomes of races between operations (for example cancellation versus hold release, close versus arm). State callback executors, ordering, backpressure, retention and subscription limits.
10. **Explicit evolution.** Additive by default; the four versions (library, protocol, capabilities, Kafka compatibility) stay separate. ADR-0008's rule stands unless explicitly amended: after 1.0, adding a variant to a sealed Java hierarchy is breaking. Remote compatibility (unknown events or actions) is designed separately.
11. **Backend-independent and consumer-neutral.** No kfake, Go, ORKA or Docker concepts in the semantic model. Transport-specific endpoint configuration may exist at the adapter boundary without entering the model. ORKA notions (BoundaryResidue, trace adapter, Docker probes) stay in ORKA.
12. **Common tasks are short.** Tracing, awaiting a fault, collecting a completed trace and resubscribing are part of the API. **Resubscription never silently repairs lost evidence**: a historical gap can be irrecoverable and must be reported as such.
13. **Design whole, build in slices.** Each capability family names the API areas it extends and adds no public abstraction outside the reviewed design. Each implementation slice carries its BDD acceptance contracts.
14. **Retry-safe remote operations** (new). Every mutating remote operation defines idempotency, correlation and **ambiguous-outcome** semantics. A client that times out or disconnects while arming a rule must have a safe way to learn whether the rule was installed, rather than risk installing it twice.
15. **Direct usability** (added after the remote-control review). The external control API is safe and practical to consume **directly through standard generated gRPC bindings**, in any language. Client libraries may improve ergonomics but must not be required to implement correctness-critical protocol machinery; internal concurrency control (admission, fencing, conflict locks) stays on the server and is not the public protocol. Tested with plain bindings in at least two languages (ADR-0017).

## 7. Decision register

### 7.1 Normative: settled, constrain the design

See 5.1. Changing any of these requires a new ADR that supersedes or amends the accepted one. Two qualifications: (a) **ADR-0012 closes the session before the trace completes and assertions run**, so live broker-state assertions (E6) would change that sequencing and need an explicit ADR amendment or a distinct execution contract; (b) **ADR-0008 already fixes the break policy for sealed Java types after 1.0**, so E10 asks whether to change it and how to define remote compatibility, not whether a policy exists.

### 7.2 Proposed, awaiting acceptance (assumed unless the review says otherwise)

| ID | Proposal | Source | Needed by |
|---|---|---|---|
| P1 | ADR-0015 used as a **provisional semantic baseline, pending acceptance** (acceptance stays an explicit, separate decision) | #119 | fault-control API |
| P2 | Mechanism / error-origin classification on `FaultApplied` | ADR-0015 section 5 | events on both surfaces |
| P3 | Processing-completed / `OperationApplied` / witness distinction | ADR-0015 section 6 | observations, state |
| P4 | Existing single acting-fault behaviour is established (ADR-0011); the cross-phase selection and earliest-armed precedence are ADR-0015 proposals | ADR-0011, ADR-0015 section 8 | fault control |
| P5 | `ReturnError` on `acks=0`: refuse at arming when invalidity is known; otherwise a runtime infrastructure failure when discovered at match. Never a disconnect | ADR-0015 section 8, #56 | outcomes, errors |
| P6 | `HoldRequest` distinct from `WithholdResponse` | ADR-0015 section 3, #125 | fault control |

### 7.3 Exploratory: open, to be resolved by the design review

All remain open. "Binding constraint" is what accepted contracts already fix; the workflows (A8) are meant to force the distinctions, not to be pre-empted by speculation.

| ID | Question | Binding constraint or guidance | How to resolve |
|---|---|---|---|
| E1 | Host and transport of the remote API (process, protocol, event streaming) | Java owns orchestration; the backend wire is not the consumer protocol; JRE prerequisite (#122) | Workflows; no prototype until chosen |
| E2 | Ownership and authorization (D1); multiple clients | The connection-ownership model belongs to the *backend wire*; it does not automatically apply to the remote API | Workflows separating concurrent authorised clients from an unauthorised caller that knows an id |
| E3 | Remote scenario definition: declarative, by reference, or remote step calls | Java closures cannot be a supported remote contract | Workflows; compare `kestrel-adapters/scenario-yaml` |
| E4 | Rule handle/lease model, states, auto-restoration, status | Observable fault evidence must stay independent of resource status | Workflows; principle 5 |
| E5 | Await primitives (filters, cursor, typed timeout) | ADR-0006 replay and loss semantics | Workflows; principle 6 |
| E6 | State model; when assertions may read state | ADR-0012 sequencing (see 7.1) | Workflows with state assertions |
| E7 | Isolation and repeatability across executions: new session, reset or reusable cluster | No accepted reset contract; do not presume reset must exist | Specify the desired isolation in workflows, then compare models |
| E8 | Endpoint model for more than one vantage point | Preserve bootstrap and session identity semantics | Workflows with a Docker-hosted and a host-side client |
| E9 | Error taxonomy and mapping to outcomes on both surfaces | Existing outcome taxonomy stays; operation errors are distinct from outcomes (principle 4) | Enumerate failures across workflows |
| E10 | Remote forward-compatibility (unknown events/actions) | ADR-0008 sealed-type break policy is binding unless amended | Versioning rules and a compatibility test plan |
| E11 | Topology and coordinator queries | Backend inspection stays distinct from what a Kafka client observes | Workflows needing leaders and coordinators |
| E12 | Linearisation points, race outcomes, callback executors, cancellation tokens | Registry ownership and shutdown serialisation fixed by ADR-0014 | Review against implementations |
| E13 | JUnit adapter: handle injection and ownership | Outcome mappings are accepted; handle injection is not | After the Java API is settled |
| E14 | Distribution of the remote host and version coupling | ADR-0008 distribution and version coordination | With E1 |
| E15 | Remote operation identity and ambiguous completion: idempotency keys, reconnects, retries, status lookup, whether a failed request may already have changed state | Principle 14 | Workflow where the acknowledgment of a successful command is lost |

## 8. Next steps

1. Review this document: principles first, then the decision register (confirm what is normative, what is assumed, what is open).
2. The BDD consumer workflows (A8) are drafted in `docs/design/api-workflows.md`; each tagged with the areas and decisions it exercises. Minimum set: single-fault Produce loss; multi-broker coordinator change with a held response; await-then-act with a late subscriber; observation loss and resubscribe (loss reported, not repaired); a negative assertion over an incomplete history; two clients versus an unauthorised caller that knows an id, and a crashing owner; unsupported capability at open; cancellation and deadline; concurrent cancellation and hold release; a remote command that succeeds server-side while its acknowledgment is lost; repeated executions against a persistent cluster (specify the desired isolation and repeatability, then compare new-session, reset and reusable-cluster models; do not assume `reset()`); Docker-hosted plus host-side client.
3. Propose Java interfaces and the control API against those workflows (A9), including an explicit compatibility-consequence list for every change to existing public types.
4. Gap analysis against that proposal, tradeoffs, unresolved decisions and the staged implementation plan.

Follow-up design work is tracked in #130 (operation admission), #131 (remote-control ADR comparison), #132 (Java and SPI compatibility), #133 (ADR-0012 and ADR-0006 amendment drafts) and #134 (backend-wire error taxonomy); the proposed resource-model ADR-0016 is draft PR #129. All design directions in these documents are **provisional**; merging them does not accept any ADR, settle any signature or endpoint, or authorise implementation.

Nothing here changes code or accepted ADRs.
