# KESTREL: the Java to remote mapping for the foundation slice

**Status:** Foundation accepted at G2; the remote surface it maps is accepted by ADR-0017 (#54, #134). At the G2 review of 2026-11-19 the **foundation decisions** in this document were accepted: the outcome kinds and the rule that an unrecognised item is never a pass (section 1.2, as tier 2 of section 3); the failure taxonomy of section 2.1 as the set of additive error kinds, including `BackendError.Unresolved` (section 2.2) and the rule that an admitted run's `invalid-argument` defaults to `InfrastructureError` (section 2.1); the fail-closed requirement on `ControlErrors.toStatus` (section 2.4); the tiered rule for unknown received items, which replaces one sentence of ADR-0017 (section 3); and the vocabulary of section 5. Those decisions are recorded in the ADRs ([ADR-0010](../adr/0010-control-protocol.md), [ADR-0014](../adr/0014-cluster-handle.md), [ADR-0016](../adr/0016-resource-model.md), [ADR-0017](../adr/0017-remote-control-api.md)); where this document and an ADR differ, the ADR decides. On 2026-11-23 ADR-0017 accepted the whole remote surface (Experimental, pre-1.0), which the mapping below describes. That acceptance does not decide what this document leaves open: the semantic-equivalence table, its executable form and its owner (section 4, open question 1) stay **Proposed**, and the out-of-scope list of section 7 is a statement of scope, not a decision to build. On 2026-11-27 the owner accepted the 51 later extension rows (C139 to C171, C200 to C217) as extensions of the same Experimental surface (#264, #280); section 8 maps them. It answers items (5) and (6) of [API_DESIGN.md](../policy/API_DESIGN.md) for the foundation slice (typed backend errors, **B0**, and a minimal remote host, **B1**), and item (8) for the whole proposal (section 7). It implements nothing. **Implemented in code as drafted (B0, #160):** the typed `BackendError` kinds, `Unresolved`, the fail-closed mapping and the Java handle's refusal of a conflicting mutation after `Unresolved`; the rest of this document stays as the status above says.

**Reads with:** [ADR-0004](../adr/0004-capability-negotiation-and-no-silent-pass.md) (outcomes), [ADR-0008](../adr/0008-consumer-api-distribution-release.md) (compatibility), [ADR-0010](../adr/0010-control-protocol.md) (the backend wire), [ADR-0012](../adr/0012-scenario-runner.md), [ADR-0014](../adr/0014-cluster-handle.md), [ADR-0016](../adr/0016-resource-model.md) and [ADR-0017](../adr/0017-remote-control-api.md) (both Accepted; the later extensions of ADR-0017 were accepted on 2026-11-27, section 8) and [remote-control-foundation.md](remote-control-foundation.md).

**Principle (API_DESIGN.md, ADR-0016 section 1).** Behaviour is canonical; the Java object model is not normative for remote consumers, and a remote id never has to image a Java object. What must be identical across the two surfaces is the **kind**: the outcome kind, the lifecycle end state and the failure kind. Messages, field spellings and exception types may differ.

## 1. Outcomes

### 1.1 The seven kinds and their details

`ScenarioOutcome` (domain) has seven kinds; `ReportStatus` is a derived label, not a second taxonomy. The remote result carries the same seven kinds as members of a `oneof`, with the same details. Only `Passed` is a pass.

| Kind (Java) | Remote member | Details carried (Java to remote) | Pass? | Fails the build by policy |
|---|---|---|---|---|
| `Passed` | `passed` | `assertions: [AssertionResult]` (all passed; an empty or failing list is not constructible in Java and is invalid remotely) | yes | n/a |
| `Failed` | `failed` | `reason` (`ASSERTION_FAILED`, `DEADLINE_EXCEEDED`), `assertions` (the verdict), `detail` | no | always |
| `Unsupported` | `unsupported` | `missing: [capability id]`, `stage` (`PREFLIGHT`, `RUNTIME`), `detail` | no | `SuitePolicy` |
| `Inapplicable` | `inapplicable` | `detail`, `evidence: [RequirementVerdict]` | no | `InapplicablePolicy` |
| `Invalid` | `invalid` | `detail` | no | always |
| `Cancelled` | `cancelled` | `detail`; additively `diagnostic_assertions` (#205: what had been decided, never a verdict; empty when nothing had) | no | the caller's decision (a cancellation is not a verdict) |
| `InfrastructureError` | `infrastructure_error` | `detail`; additively, the failure kind of section 2 that caused it, and `diagnostic_assertions` (#205, as for `Cancelled`) | no | always |

Remote status labels are derived from the member, never the other way round (`ReportStatus.ERROR` is the label of `infrastructure_error`). Policies (`SuitePolicy`, `InapplicablePolicy`) are consumer decisions about the build and are **not** part of the wire result; the host reports the kind and the consumer applies its policy, as the JUnit adapter does. A result that carries the optional resolution value proposed for #33 and #93 (selected variant, premise verdicts) adds it beside the oneof; absent means not evaluated.

### 1.2 The unrecognised rule

1. **A pass is asserted positively.** A consumer treats a result as passed only if it recognises the `passed` member. An unset oneof, a zero or `UNSPECIFIED` enum value, a member number it does not know, an absent result on a terminal execution and a status that cannot be decoded are **never a pass**.
2. The generated bindings of a consumer older than the host will meet members they do not know. Such a result is the **remote-only kind `unrecognised`**: a non-pass, carrying the raw member number and the host's `detail` when it can be read, and the same build effect as `infrastructure_error`. It is a client-side classification, not a value the host sends; a host never sends `unrecognised`.
3. The same holds for every terminal state a consumer reads (operation `state`, session end state, execution end state, hold resolution): an unrecognised terminal state is not success and is not failure; it is **unrecognised** and the consumer treats the effect of a mutation as unknown (section 2, `unresolved`).
4. Java: adding a `ScenarioOutcome` member is a source break for consumers that switch exhaustively; it is allowed pre-1.0 only as ADR-0008 allows, and every Java dispatch site keeps its fail-closed `else` (a pass only for `instanceof Passed`). A new outcome is never added as a variant that could be mistaken for a pass.

## 2. Failures

Command-level failures (an operation could not be performed) are distinct from terminal scenario outcomes, and their kinds survive every projection (ADR-0016 section 5). The single place a failure becomes an outcome is `ClusterGate.failed`: `CapabilityMissing` becomes `Unsupported` (at preflight or start) or an `InfrastructureError` (after negotiation), `Cancelled` becomes `Cancelled`, and **every other kind, including a kind added later, becomes `InfrastructureError`** (the default branch fails closed). The proposal keeps that: a new failure kind needs no change there to be safe, and needs one only to become something other than `InfrastructureError`.

### 2.1 The taxonomy (shared kinds)

Each row is an additive pre-1.0 `BackendError` subtype and an additive `ControlError.Kind`; **every one of them is implemented (#160)**, and `BackendError.kind()` is the name in the first column. All additions are new members of a sealed hierarchy and an enum; every existing dispatch site keeps its fail-closed branch. The receiving side adds one client-side Java kind with no remote counterpart, `Unrecognised(wireKind, detail)`: an error kind this side does not know (section 1.2 for outcomes; section 2.4 for errors).

| Kind | Java type (`BackendError`) | Control-protocol kind (ADR-0010) | Remote error kind | Outcome when it ends a scenario or an opening |
|---|---|---|---|---|
| capability-missing | `CapabilityMissing(missing ids)` (exists) | `KIND_CAPABILITY_MISSING` (exists) | `unsupported` (with the missing ids; refused **before any change**) | `Unsupported(PREFLIGHT\|RUNTIME)` during negotiation; `InfrastructureError` after it succeeded (ADR-0004) |
| timeout | `Timeout` (exists) | `KIND_TIMEOUT` (exists) | `timeout` | `InfrastructureError` (a backend timeout is never the scenario's `Failed(DEADLINE_EXCEEDED)`) |
| cancelled | `Cancelled` (exists) | `KIND_CANCELLED` (exists) | `cancelled` | `Cancelled` |
| closed | `Closed` (exists) | `KIND_CLOSED` (implemented) | `session-ended` (or `host-restarted` when the instance changed) | `InfrastructureError`; `Cancelled` only when registry shutdown began (AGENTS.md: such a run can only end `Cancelled` or as an infrastructure error) |
| observation-lost | `ObservationLost(requested, oldestRetained)` (exists) | `KIND_OBSERVATION_LOST` (exists) | `observation-lost` (requested and oldest **cursor**) | `InfrastructureError` |
| transport-failure | `TransportFailure` (exists) | none: synthesised by the receiver when the backend cannot be reached or breaks the protocol; `KIND_INTERNAL` is what a backend *sends* for its own internal failure and is received as `TransportFailure` | `infrastructure` | `InfrastructureError` |
| not-found | `NotFound` | `KIND_NOT_FOUND` | `not-found` (indistinguishable from `forbidden` to an unauthorised caller: no existence oracle, ADR-0017 AC-13) | `InfrastructureError` |
| already-exists | `AlreadyExists` | `KIND_ALREADY_EXISTS` (was a bare gRPC `ALREADY_EXISTS`, which `fromStatus` reads as `TransportFailure`) | `already-exists`; with a different request under the same key, `key-reused-with-different-request` | `InfrastructureError` |
| invalid-argument | `InvalidArgument` | `KIND_INVALID_ARGUMENT` (was a bare status) | `invalid-argument` | `InfrastructureError` by default, `Invalid` only when KESTREL can establish that the scenario itself is invalid (section 2.2a) |
| resource-exhausted | `ResourceExhausted` | `KIND_RESOURCE_EXHAUSTED` (was a bare status) | `resource-exhausted` (names the bound; per-host-lifetime hint for the creation cap) | `InfrastructureError` |
| **effect-unknown** | `Unresolved` (section 2.2) | `KIND_UNRESOLVED` | operation `state = unresolved`, and `unresolved-conflict` for a command refused because of it | `InfrastructureError`; **never** `Passed` and never `Failed` (the effect is not known to have happened or not) |

Remote kinds with no `BackendError` counterpart arise at host admission, not at the backend, and so have no Java type: `busy` (retry with the same key), `forbidden`, `unauthenticated`, `revoked`, `expired`, `host-restarted`, `inapplicable` (an opening that settles to `Inapplicable` is a *result*, section 2.3), and the client-side `unrecognised` of section 1.2. Each is **additive**: a consumer that does not know an error kind treats it as a failure of unknown cause and, for a mutation, reconciles by `Operation.Get` and never assumes the effect did not happen.

### 2.2 The effect-unknown case: `BackendError.Unresolved`

**Problem (B5).** A synchronous Java mutation (`ClusterMutationPort.execute`, rule arming, a hold release) that ends in a timeout or a broken connection leaves the effect unknown. Remote, the same situation is the operation state `unresolved` (ADR-0017 section 6). Java has `Timeout` and `TransportFailure`, which do not say whether the call may have taken effect: a `Timeout` is also what a read or a refused-before-sent call raises, where no effect is possible.

**Decision (G2).** Add `BackendError.Unresolved` (additive, pre-1.0): *a mutating call was sent, and the backend or the connection could not say whether it took effect.*

- It is thrown **only** by a mutating call, and only when the request may have left the caller; a failure known to be before sending stays `TransportFailure` or `Timeout`. A read never throws it.
- It carries the operation reference (the rule id, mutation kind and target) and the cause kind (`TIMEOUT`, `TRANSPORT`, `BACKEND_REPORTED`, `UNRECOGNISED_ERROR_KIND`). An unrecognised error kind on a mutating call is `Unresolved`, never `TransportFailure` (the effect of an unknown failure is unknown).
- The reconciliation a Java caller has is evidence, not a retry key: the trace (the `FaultApplied`, `RuleArmed` or similar event, ADR-0006) and, where offered, a state witness. Java mutations carry no idempotency key and the host does not deduplicate them; the document states it.
- Outcome: `InfrastructureError` (the `ClusterGate.failed` default). Remote: the operation state `unresolved`; a remote consumer reconciles with `Operation.Get`.

**Alternative: document `Timeout` and `TransportFailure` instead.** Rejected for the foundation slice because (a) the distinction is exactly what a caller must act on (retrying a non-idempotent mutation versus inspecting), (b) without it the Java and remote surfaces diverge on the one case ADR-0017 makes explicit (a Java caller could not satisfy the equivalence test of section 4 for the lost-acknowledgment contract), and (c) the type is cheap. Cost: the adapter must decide "may have left the caller" per call, which is a B0 task and needs a contract per mutating port. If a reviewer prefers the alternative, the equivalence test for the lost-acknowledgment row must be marked `remote-only` with the reason, so the divergence is recorded rather than hidden.

**Decided (G2):** the Java handle **refuses a conflicting mutation, on the same conflict boundary, after `Unresolved` until the effect is reconciled or the session ends**, as the remote host does (`unresolved-conflict`); recorded in ADR-0014, amendment P7. The Java reconciliation mechanism and the type of the refusal are chosen with B0 and the first implementing slice.

### 2.2a `invalid-argument` during an admitted run

A backend-reported `invalid-argument` during a run that was already admitted ends as `InfrastructureError` (the `ClusterGate.failed` default), **unless KESTREL itself has established that the scenario is invalid**: only established scenario invalidity produces `Invalid`. A backend cannot always tell the difference, and an unknown cause is never promoted to `Invalid`: the default fails closed and always fails the build.

**Implemented (#160):** the gRPC adapter reports a failed mutating call (arm, disarm, execute) that does not say whether it took effect as `Unresolved` (cause `TIMEOUT`, `TRANSPORT`, `BACKEND_REPORTED` or `UNRECOGNISED_ERROR_KIND`), keeps a definite refusal as its own kind, and leaves a backend that does not speak the protocol (`UNIMPLEMENTED`) a `TransportFailure`; a read is never `Unresolved`. A cancellation on a mutating call is `Cancelled` only when the backend reported `KIND_CANCELLED` (the sidecar reports it from the call's context, which a mutating handler uses to open the session, before any session method that applies a change, so nothing applied); a gRPC `CANCELLED` the backend did not answer (a client cancel, an interrupt, a lost connection) may follow a sent and applied request and is `Unresolved` (cause `TRANSPORT`). The handle reserves a conflict boundary for the whole of a mutating call: a conflicting mutation while one is in flight is refused at once (`IllegalStateException`, before it is sent, nothing changed, the caller may retry), never made to wait, and an unknown effect is recorded in the same step that releases the reservation; mutations on other boundaries run concurrently. `ClusterHandle` refuses a later mutation on the same boundary (a topic, or the set of brokers) with an `IllegalStateException`, before it is sent, until the session ends: Java has no operation to reconcile with, so the guard cannot lift itself (the remote `unresolved-conflict`, which `Operation.Get` can lift, is B1). It is a guard in the handle's mutation port, not a new public type.

### 2.3 Negative answers are results, not errors

ADR-0010 keeps one rule: a successful response never encodes a failure, except where a negative answer is the answer. Opening a cluster returns a sealed `ClusterOpening` in Java. The remote create-session operation therefore **succeeds** with a result `opening` oneof (`opened`, `unsupported`, `inapplicable`, `cancelled`, `infrastructure_error`), and carries an error detail only when the command itself could not be performed. A mutation that needs a missing capability is the other case: Java throws `CapabilityMissing`, remote returns the error kind `unsupported`.

### 2.4 `ControlErrors.toStatus` must fail closed

The issue #132 verification found that `ControlErrors.toStatus` maps every `BackendError` it does not list (today `TransportFailure` and `Closed`, and every kind added later) to `KIND_INTERNAL` and `Status.INTERNAL` without saying so, unlike the other dispatch sites that keep a fail-closed branch. The Java host of the protocol (test code) and any future host would hide new kinds. Decided at G2 for B0 (implementation Planned):

1. A test enumerates `BackendError.class.getPermittedSubclasses()` and fails if any has no explicit mapping in `toStatus` and in `typed` (a new kind cannot be added silently).
2. The fall-through still produces a non-pass (`KIND_INTERNAL`), but marks the detail as *unmapped kind* with the class name, so it is visible and not read as a deliberate internal error.
3. The receiving side keeps its fail-closed default: an unknown or `UNSPECIFIED` `ControlError.Kind` is a failure, never a success and never a retry (section 2.2 for mutations).

**Implemented (#160):** `ControlErrors.toStatus` and `typed` map every kind explicitly; `ControlErrorsTest` fails the build when a permitted subclass of `BackendError` has no sample and mapping; an unmapped or unforwardable kind is sent as `KIND_INTERNAL` with a message naming it; a received unknown or `UNSPECIFIED` kind is `BackendError.Unrecognised` (`Unresolved(UNRECOGNISED_ERROR_KIND)` on a mutating call).

### 2.5 The ADR-0010 sentence this section follows

ADR-0010 states, in "Failures" (line 54): *"Unknown enum values, unset `oneof`s, absent messages the domain needs ... are protocol violations (`TransportFailure`), never defaults."* That sentence is about the **backend** wire and is accepted. It is the model for this section: it is fail-closed, and it is the reason the extension of error kinds is additive on the backend wire only because both ends are negotiated (`Negotiate`, protocol version) before anything else.

## 3. The tiered rule for unknown received items

**Where it conflicts.** ADR-0017 section 3 says *"an unknown *received* event is ignorable"* (repeated in the foundation record, constraint C9 and acceptance contract AC-16). Read literally it applies to every event of a subscription. That conflicts with:

- **ADR-0010, "Failures" (line 54):** an unknown enum value or unset `oneof` is a protocol violation, never a default. A subscription-ending or terminal message that a consumer ignores *is* a default (treated as nothing). The two ADRs differ in what an old reader does on an unknown received message, and the remote text is the weaker.
- **API_DESIGN.md:** "make unsupported and unknown states representable; do not use permissive defaults that hide incomplete support", and PROJECT_PRINCIPLES.md principle 1 ("never convert uncertainty into a passing test").
- **ADR-0006 / ADR-0010 observation:** "resubscription never repairs lost evidence", a gap fails the subscription. An ignored `observation-lost`, `completed` or revocation signal that an old client does not know would end the stream or lose evidence silently, and a later "never happened" claim would pass.

**Rule (decided at G2; replaces the blanket sentence).** Unknown items are classified by what they can affect:

| Tier | Items | Reader of an older schema must |
|---|---|---|
| 1. Informational | event bodies of an unknown **observation event type**, unknown fields of a known message, unknown enum values *inside* an informational body | **ignore**, but still **count and advance the cursor** (so it is neither a gap nor a loss), and expose the count as `unrecognisedEvents` on the trace. A negative ("never") claim over a trace is **undecided** for any filter that an unrecognised event could satisfy; it is never silently true (three-valued, ADR-0006). |
| 2. Fail closed | **subscription-ending signals** (`completed`, `lost`/`observation-lost`, revoked, expired, session ended), **terminal states** (operation, session, execution, hold resolution), **outcome kinds**, **error kinds** | treat as a **non-pass, non-success** unrecognised item (section 1.2): end the subscription or the wait with a typed unrecognised failure, never continue as if nothing happened, never retry a mutation on it |
| 3. Refuse before change | an **unsupported requested** action, phase or field of a request | the host refuses `unsupported` before any change (as in ADR-0017); a client states the features it requires and the host refuses any it does not implement, because protobuf drops unknown request fields silently: an unknown request field must never silently bypass this validation |

Which tier a new message belongs to is declared in the schema (a naming and a comment convention, enforced by a schema review check), and a schema change that adds a tier-2 item is a **minor** version change that old clients fail closed on, not silently ignore. ADR-0017 AC-16 then reads: an unknown *informational* event is ignored and counted and the subscription continues; an unknown subscription-ending signal or terminal state ends the consumer's wait with a typed unrecognised result.

This replaces only the quoted sentence of ADR-0017 section 3 and the matching words of AC-16 and C9 (done in ADR-0017); it does not touch ADR-0010, which is the stricter model. How a client states required features on the wire is a schema matter of the B1 sketch (an every-request field, as the sketch now shows, or a header); the rule is decided, the encoding is not.

## 4. The semantic-equivalence acceptance test

**Rule.** For every shared behavioural contract id (the AC-nn contracts of ADR-0017, and the backend contracts that both surfaces exercise), the Java surface and the remote surface are run through the same scenario and a **normalised triple** is asserted equal:

1. **Outcome kind** (one of the seven, section 1) or, for a command, `succeeded`, `failed` or `unresolved`.
2. **Lifecycle end state** of the resource the contract is about (for example session `closed`, hold resolution, subscription `completed` or `lost`).
3. **Failure kind** from the taxonomy of section 2.1, where there is one.

Never compared: message text, exception or status-code spelling, field order, event interleaving that the contract does not promise, identifiers.

**Rows that need an explicit mapping, because the surfaces differ by design** (the equivalence test records the mapped expectation):

| Contract situation | Java | Remote | Normalised |
|---|---|---|---|
| close fails and the handle stays open | `close()` throws, handle open | close not acknowledged; `Operation.Get` shows the established state | end state `open`, failure kind per cause |
| lost acknowledgment of a mutation | `Unresolved` (or `Timeout`, if the alternative of 2.2 is chosen: then `remote-only`) | operation `unresolved` after `Operation.Get` | failure kind `unresolved` |
| mutation in flight | blocking call, no `pending` | `pending` observable | Java has no `pending`; the test asserts the **settled** state only |
| negative answer to an opening | `ClusterOpening.Unsupported` value | `succeeded` with result `opening.unsupported` | kind `Unsupported` |
| unrecognised item | not reachable in-process | `unrecognised` | remote-only row, asserted in the Go and Python suites |
| concurrent calls | thread-safety contract (ADR-0014 amendment, P3) | linearised per conflict boundary | same observable end state, no global order |
| a scenario run (D9) | `ExecuteScenario.run(Scenario)` blocks and returns a `ScenarioResult`; the backend is chosen by the `OpenCluster`/registry the caller uses, never by the scenario | `CreateRun` (the definition plus a mandatory `ExecutionTarget`, #205: backend, options, endpoints, security) returns at once with a `run_id`, and a lost acknowledgment is read with `Operations.Get` and `run_creation_scope`; the run is read with `GetRun`, which is `RUNNING` and later `TERMINAL` with a `RunOutcome` | outcome kind (the seven) and the assertion names and verdicts, asserted equal by the Java suite for the same scenario run both ways (row C81); the remote run's intermediate states have no Java counterpart |
| a run's workload (D9) | a `WorkloadDriver` the caller supplies, run in the process | `workload` other than `none`: the host publishes the bootstrap servers and waits for `SignalRun`; the signal is a synchronization claim, never evidence | the same engine judges the same complete trace; the signal is remote-only |
| cancelling a run (D9) | interrupting the thread that runs it | `CancelRun`, returning the `Run` once it is terminal (bounded wait); a terminal run is returned unchanged | outcome kind `Cancelled` for an active run, the recorded outcome for a terminal one (row C77) |

**Owner.** Proposed: the **normative table** (sections 1 and 2.1) is proposed to be owned by ADR-0017 (the vocabulary by ADR-0016); their acceptance as foundation does not by itself assign that ownership, so until it is decided the document owns it; the **executable form** (a machine-readable table keyed by contract id) is owned by the shared contract suite that holds those ids, which is the module that hosts the Java and remote contract tests of foundation section 8.1. A change to any kind updates both in the same change, and a test fails if a `BackendError` permitted subclass, a `ScenarioOutcome` member or a remote error kind has no row. **Which module and which role owns the executable table is a human decision** (open question 1).

## 5. Vocabulary

Three different things are called a connection in the existing text. New text uses only these terms, and a bare "connection" is not used where the three could be confused.

| Term | What it is | Identity | Lifetime |
|---|---|---|---|
| **data-plane connection** | a TCP connection from a Kafka client to a broker endpoint a session advertises; carries Kafka protocol requests (`ConnectionEvent`, `ConnectionClosed`) | `ConnectionId` (B2): assigned by the backend, session-scoped, never reused, opaque (ADR-0016 section 3) | until either end closes or a fault closes it; **not** a consumer-control concept |
| **consumer control connection** | the gRPC channel between a remote consumer and the host | none exposed | transient; its loss never destroys a session (ADR-0016 section 4) |
| **backend control connection** | the gRPC channel between the host and a backend sidecar (ADR-0010, ADR-0011) | none exposed | a sidecar session belongs to it (backend-wire ownership only, not authorisation) |

A held request is discarded when its **data-plane connection** is lost (ADR-0015 section 3a, Accepted): never when a control connection is. A fault or event that names a connection names a data-plane connection.

## 6. Questions: decided at G2, and still open

Decided at the G2 review of 2026-11-19:

- **2.** `Unresolved` is accepted (section 2.2); the lost-acknowledgment equivalence row is therefore not `remote-only`.
- **3.** An admitted run's backend-reported `invalid-argument` is `InfrastructureError` unless KESTREL can establish that the scenario is invalid (section 2.2a).
- **4.** The Java handle refuses conflicting mutations after `Unresolved` until reconciled or session end (section 2.2).
- **5.** The client states required features and the host refuses unknown ones (section 3, tier 3); the wire encoding is for the schema review.
- **6.** An `await` in flight when the session closes returns a typed result (`Awaited.Closed`); an `await` started after close throws `BackendError.Closed` (ADR-0014, amendment P4).

Still open, needing a human:

1. Which module and role owns the executable equivalence table (section 4). *B1 placed its executable form, the catalogue `kestrel-tests/remote-go/contracts/contracts.tsv`, with the Go module (where a Go consumer finds it), read by path by the Java suite; the role that owns it remains a human decision.*
2. The Java reconciliation mechanism after `Unresolved`, and the type of the refusal (with B0).

## 7. Explicitly out of scope for the whole API proposal (API_DESIGN.md item 8)

Gathered from ADR-0008, ADR-0014 to ADR-0017, the foundation record (9.3), AGENTS.md and the design record. Nothing here is decided by listing it; each item needs its own design before any surface for it is added.

**Remote host and transport.** HTTP/JSON gateway; durable operation logs or durable terminal records across a host restart (a host crash loses KESTREL-owned state by design); exactly-once guarantees; TLS certificate management beyond "required for a non-loopback listener"; authenticated principals with grants, and the provisioning format of shared-mode principals; the numeric record cap and the lifetime session-creation cap (provisional benchmarks only); lease, grace and retention parameters; a required client library or SDK; multi-tenant hosting beyond a local or CI test host.

**Execution and scenarios.** Remote scenario definition and the portable assertion vocabulary (#144; a first cut is implemented and accepted by ADR-0017 "Decisions for review (D9 scenario runs)": `Scenarios`, a closed versioned definition, two protocol assertions, runs with immutable outcomes; what stays out is durable recovery; the definition carries no backend since #205, which is the `ExecutionTarget` of the run, and the evidence export is the run report, a summary and not the evidence); workload coordination and barriers for a remote workload; borrowed (externally owned) sessions; isolation models beyond a session per execution; the CLI and scenario-file adapters (ADR-0008); a scenario catalog, YAML; the result-resolution value of #33 and #93 beyond the additive optional field named in section 1.1.

**Cluster, faults and evidence.** Topology and endpoint resources beyond today's `ClusterSpecification`; fault, hold and witness resource shapes beyond those accepted in ADR-0015 and ADR-0017; the typed response patches beyond the closed set that exists; composition of rules beyond the single pair of ADR-0015 section 8 (arbitrary overlap and the strict conflict-rejecting mode, #275); multi-fault conflict policy; a state witness record and its consistency guarantees (ADR-0016 section 7, #62; the remote projection of what B4 built is implemented in B4b and accepted by ADR-0017, see "Decisions for review (B4b)"); `expand-partitions` on kfake, unavailable brokers and broker restarts (ADR-0011); state inspection on the control protocol v1 (`StateQuery` and `StateSnapshot` carry no content).

**Compatibility and conformance.** Real-Kafka conformance and any claim of backend parity (ADR-0009, #26); the matrix of initial Kafka targets; a second simulator backend.

**Java surface.** A fixed signature for any handle addition (the ADR-0014 amendment is accepted but its names and signatures are illustrative); asynchronous (`CompletionStage`) variants of `await`; a terminal outcome classification by the handle (it classifies nothing); changing the meaning of `acks=0` or any accepted fault behaviour without an accepted ADR.

**Distribution.** Publishing or tagging any release, and the host as a published artifact until its verification entry exists (ADR-0008, ADR-0017 "Changes it needs").

## 8. The extensions of rows C139 to C171 and C200 to C217 (accepted 2026-11-27, #264, #280)

ADR-0017 ("Extensions since the first acceptance") decides them and carries the per-row domain decision, features, refusals, lifecycle, tier and evidence; this section is the Java to remote mapping of the same 51 rows. The principle of the document holds: the surfaces must agree on the kind (the outcome, the lifecycle end state, the failure kind), not on spelling. The mapping rules that recur are these.

- **Not set is not a value.** A remote scalar that can legitimately be 0, false or empty is `optional`, and a request that does not state it is `INVALID_ARGUMENT` before any record. Where a Java value has an in-band "none" the remote surface maps it to not set: an empty advertised host (restore) is a host that is not set, and an empty remote `host` is refused; a ceiling with no maximum is a `max_version` that is not set; a broker-less ceiling is a `broker_id` that is not set. The Java `Optional<Integer>` of a selector is a `broker_id` or `include_pending` that is not set.
- **A mutation is one message in two places.** The Java `ClusterMutation` record and the remote `MutateStep` member are the same thing, used by `ExecuteMutation`, by a scenario's `MutateStep` and by `FaultAction.apply_mutation` (rows C202, C203), so what changes is stated once. A secret-bearing mutation (C164) is not accepted as a rule's action or in a portable definition.
- **A feature is not a capability.** The remote feature (`....v1`) says the host speaks the field; the capability cell is what the backend advertises (`capability.Advertised()`); a request needing a cell that is missing is refused `UNSUPPORTED` naming it, which is Java's `CapabilityMissing`.
- **Events and readers.** A new event or enum value follows the tiers of section 3: an unknown event body is counted and the cursor advances (tier 1); an unknown close reason, delivery outcome or terminal state is unrecognised and fails closed (tier 2); a backend and a host never send `unrecognised`.

| Rows | Java | Remote | Note |
|---|---|---|---|
| C139 to C141 | `ClusterMutation.SetBrokerAvailability(broker, AVAILABLE \| UNAVAILABLE \| CRASHED)` through `ClusterMutationPort.execute` | `ExecuteMutation` with `SetBrokerAvailabilityMutation { optional broker_id; availability }`; `BrokerAvailability` enum | `BROKER_AVAILABILITY_UNSPECIFIED` is refused, never AVAILABLE; a Java caller has no idempotency key and the host does not deduplicate it (section 2.2) |
| C142, C143 | `ConnectionCloseReason.BROKER_UNAVAILABLE`, `BROKER_CRASHED`; the `connection-stats` witness | `ConnectionCloseReason` values 6 and 7; `ConnectionStatsQuery` and `ConnectionStatsValue` | the reason is a cause, never the shape of the socket close |
| C144 | `BackendError.Unresolved` on a mutating call, and the handle's refusal of a conflicting mutation (section 2.2) | operation `state = unresolved`; `unresolved-conflict` | the Java handle also holds one boundary for the set of brokers |
| C145, C146, C209, C210 | `RuleAction.ReturnPartitionError(code)` with a `RequestSelector` naming the partition, or the group (API 9) | `ReturnPartitionErrorAction`; `FaultSelector.group` (7) | the unit counted is still the request; the scope is the entity (partition or group) |
| C147, C148 | `ClusterMutation.SetApiVersionCeiling(broker?, api, maxVersion?)`; `ReturnError` on ApiVersions | `SetApiVersionCeilingMutation { optional broker_id; optional api_key; optional max_version }`; `ReturnErrorAction` | advertised, never enforced |
| C149 | `Occurrence(nth, scope, times)`; `Occurrence.PERSISTENT` is -1 | `occurrence_times` on the rule | 1 is once; 0 or below -1 is invalid on both sides |
| C150, C158, C160, C200, C201, C213, C214, C217 | `RuleAction.PatchResponse(patches)` over the closed set of `ResponsePatch` records; `CorruptFrame(mode)` and `truncateKeeping(n)`; `SetControllerId` | `PatchResponseAction` with `ResponsePatchSpec` members (typed, one message per operation), `FrameCorruptionPatch { mode; keep_bytes }`, `set_controller_id` (20) | at before-send only; a patched answer reports, the cluster is unchanged |
| C151 | `ClusterMutation.SetAdvertisedHost(broker, host)` | `SetAdvertisedHostMutation { optional broker_id; optional host }` | empty Java host is a remote host that is not set |
| C152 | `ResponsePatch.CorruptFrame(mode)` | `FrameCorruptionPatch.mode` | the only patch of its rule |
| C153, C154 | `ClusterMutation.SetFollowers(partition, followers)`, `CompactLogs()` | `SetFollowersMutation { partition; follower_ids }`, `CompactLogsMutation {}` | no id restores the leader alone |
| C155, C156 | the transaction-state witness query and value | `TransactionStateQuery`, `TransactionStateValue` | a read: no operation record; not set is not zero |
| C157 | `ConnectionRule` actions `FragmentOutput`, `ThrottleOutput` | the connection-rule ledger (`ArmConnectionRule`) | an unscoped `DisarmAllFaults` never covers a connection rule (C251 for a scope that does) |
| C251 | `FaultLifecycle.disarmAll(Scope)` over `REQUEST_RULES`, `CONNECTION_RULES`, `ALL`; `armed(Scope)`; `ConnectionRuleHandle` (`arm(ConnectionRule)`, `disarm()`, `waitRefused`); `HoldHandle` (`awaitHeld`, `release()`, `waitResolved`) | `DisarmAllFaultsRequest.scope` (5, `FaultScope`; feature `fault.disarm-scope.v1`); `ArmConnectionRule`, `DisarmConnectionRule`, `GetConnectionRule`, `WaitConnectionRule`; `ReleaseHold`, `WaitFault` (`RESOLVED`) | not set is request rules only, as before the field; a scope the caller did not require is `UNSUPPORTED` and an unknown one `INVALID_ARGUMENT`; the remote hold is named by its rule, the Java `HoldHandle` adds the request and the hold id the trace reported; there is no abort on either side (the backend contract has a release and a discard) |
| C159 | `ClusterMutation.SetController(broker)` | `SetControllerMutation { optional broker_id }` | selection, not an election |
| C161, C215 | `ConnectionRule` `StopReading`, `ConnectionSelector.includingOpen()`; `ScenarioEvent.ConnectionStalled` | `ConnectionSelectorSpec.include_open` (3); the `connection-stalled` event | evidence only of the backend's own stall |
| C162 | `ClusterMutation.AcquireResponseSnapshot` and the event `ResponseSnapshotAcquired` | `AcquireResponseSnapshotMutation` and the event | explicit; arming puts no request to the cluster |
| C163 | `ClusterMutation.SetControllerForwarding(enabled)` and `ControllerRequestDelegated` | `SetControllerForwardingMutation { optional bool enabled }` and the event | delegation is not Kafka forwarding |
| C164, C165 | `ClusterMutation.ChangeScramCredential`, `ReplaceTlsCertificate` (secrets redacted in `toString`) | `ChangeScramCredentialMutation`, `ReplaceTlsCertificateMutation`; keyed digest in the identity | refused in a portable definition |
| C166 to C168 | `ClusterMutation.CloseBrokerConnections(broker)`; `ConnectionCloseReason.CONNECTIONS_CLOSED` | `CloseBrokerConnectionsMutation`; close reason 8 | the broker stays a member and available |
| C169, C170 | `ScenarioEvent.RequestObserved.details()` (`RequestDetails.NONE` when nothing is reported), `produceAcks()` | `RequestObserved.details` (14) `RequestDetails`, `produce_acks` (13) | field 4 of `RequestDetails` reserved; absent is not reported |
| C171 | `RuleAction.ReturnError` at `AFTER_APPLY_BEFORE_RESPONSE` | `ReturnErrorAction` at the after-apply phase | an answer with a substituted code, never a lost connection |
| C202, C203 | `RuleAction.ApplyMutation(ClusterMutation)`; `MoveGroupCoordinator`, `MoveTransactionCoordinator` | `FaultAction.apply_mutation` (9); `MoveGroupCoordinatorMutation`, `MoveTransactionCoordinatorMutation` | completion barrier: `FaultApplied` after the mutation |
| C204 | the composition of a `ReturnError` at before-apply and a `PatchResponse` | no new field | exactly one pair; every other overlap is the earliest armed alone |
| C205 | `RequestSelector.onBroker(id)` | `FaultSelector.broker_id` (8) | 0 is a real broker |
| C206 to C208 | `WithholdResponse.retainingOnPeerClose(Duration)`; `ResponseDelivery` on `HoldOutcome` and `ResponseReleased` | `WithholdResponseAction.retain_on_peer_close_millis` (3); `ResponseDelivery` (5) | `WRITTEN` is a hand-off to the socket, never receipt |
| C211 | `RequestSelector.includingPending()` | `FaultSelector.include_pending` (9) | not set is false |
| C212 | `HoldRequest.answeringWith(error)` | `HoldRequestAction.answer_on_release_error_code` (2) | 0 is a real code |
| C216 | `ClusterMutation.AddBroker(id?, newEndpoint)`; `ScenarioEvent.ControllerMoved` | `AddBrokerMutation.new_endpoint` (2); `ObservedEvent.controller_moved` (22) | a deterministic selection, never an election |

<a id="prepared-scenario-observations-proposed-contract"></a>

### Prepared scenario observations

| Java step | Remote `ScenarioStep` | Contract |
|---|---|---|
| `Step.PrepareObservation(RuleId, RequestSelector)` | `prepare_observation` (12) | Acknowledged observe-only rule, shared rule id namespace |
| `Step.AwaitObservation(RuleId)` | `await_observation` (13) | Non-consuming read of that rule’s matched event, from its acknowledged cursor |

Former field 1 / `wait_for` is reserved. Both operations participate in definition validation and fingerprinting. Required feature: `scenario.prepared-observation.v1`. See ADR-0012 and ADR-0017.

<a id="explicit-workload-lifecycle-proposed-contract"></a>

### Explicit workload lifecycle

| Java step | Remote `ScenarioStep` | Contract |
|---|---|---|
| `Step.StartWorkload()` | `start_workload` (14) | Only activation point, publishes endpoints for an external workload |
| `Step.AwaitWorkload()` | `await_workload` (15) | Waits for the workload report, within the scenario deadline |

The explicit pair is required if and only if a workload is supplied. Both steps participate in semantic fingerprinting. Feature: `scenario.explicit-workload.v1`. See ADR-0012 and ADR-0017.


<a id="cooperative-workload-checkpoint-mapping-proposed-contract"></a>

### Cooperative workload checkpoint mapping

| Java | Remote | Semantics |
|---|---|---|
| `Step.AwaitWorkloadCheckpoint(name)` | `await_workload_checkpoint` (16) | Wait for the next mandatory quiescent arrival |
| `Step.ResumeWorkload(name)` | `resume_workload` (17) | Grant permission after intervening steps complete |
| `WorkloadDriver.Cooperative` and `Checkpoints.checkpoint(name)` | `SignalRun.checkpoint_arrival` plus `Run.resumed_workload_checkpoints` | A claim and a grant, not backend evidence |
| `Checkpoints.names()` | `Run.workload_checkpoints` | Selected variant's ordered checkpoints |

See [the shared contract](cooperative-workload-phases.md). Feature `scenario.workload-checkpoint.v1`; no backend SPI change. Both representations use the same domain validator and run-owned controller.

<a id="mutation-timing-and-composition-proposed-contract"></a>

### Mutation timing and composition

| Java | Remote | Semantics |
|---|---|---|
| `Step.Mutate(mutation)` / `MutationTiming.QUIESCENT` | `mutate` (11) | Before workload activation, at a cooperative checkpoint, or after awaiting completion |
| `Step.Mutate(mutation, MutationTiming.DURING_WORKLOAD)` | `mutate_during_workload` (18) | Explicit active-lifecycle overlap; no request-relative ordering or physical liveness guarantee |
| `Step.JoinPolicy.WAIT_ALL` | `JOIN_POLICY_WAIT_ALL` (2) | Collect the branches' actual outcomes; legacy name and wire value 1 reserved |

Both mutation representations derive the same backend capabilities, participate in the same causal conflict checks, and have different fingerprints and progress kinds. Clients using active overlap request `scenario.mutate-during-workload.v1`. The mutation payload and direct mutation RPC are unchanged. Both APIs reject definitions exceeding 50,000 expanded step instances. See [deterministic execution design](deterministic-execution.md) and ADR-0012/0017; the contract changes are accepted under ADR-0012/0017 in the #316 alpha.3 review.


## Catalogue extension (issue #316)

The [catalogue contract](remote-catalogue.md) defines the owner-directed extension. The topology recovery and workload v2 extensions are accepted under ADR-0017; the owner reported native qualification for both. The same `Catalogue.Entry` owns Java `Scenario`, parameter declarations, canonical arguments and workload phases; `CatalogueScenario` is the remote representation, not a new engine. `Kestrel.catalogue().instantiate(Reference, Arguments)` maps to `InstantiateScenario` (no arguments takes every default); `ListScenarios` and `DescribeScenario` and the Java `list`/`get`/`bind` are removed (#525, S10, below). `Kestrel.catalogue().descriptors()` and `describe(Reference)` map to `ListScenarioDescriptors` and `DescribeScenarioDescriptor` (feature `scenario.catalogue.descriptors.v1`; `Catalogue.Descriptor` to `CatalogueDescriptor`, `WorkloadForm` to `CatalogueWorkloadForm`, parameters to `ParameterDecl`); Capabilities an author states explicitly (`Scenario.requirements`, for example `cluster.security.authorisation` on `authorization.scoped-topic-batch`) map to `ScenarioDefinition.stated_capability_ids` (feature `scenario.stated-requirements.v1`, a set, additive to the derived requirements), so remote validation reports the same union as Java inspection. `ScenarioValidation.compose` and `ScenarioExtension` map to `ComposeScenario` (`scenario.additive-composition.v1`); the Java managed API (`actorExecutor`, `managedExecutors`, `validateManaged`, `startManaged`) maps to `ListManagedExecutors`, `ValidateManagedRun` and `CreateManagedRun` (`scenario.managed-execution.v1`); `ClusterHandle.mutations().executeWithResult` maps to `ExecuteMutationWithResult` (`cluster.mutation.results.v1`); `FaultApplied.mechanism` and `errorOrigin` map to the optional fields of `ObservedEvent.FaultApplied`. Java `ScenarioValidation.inspect` produces the capability union and per-variant sets that `ValidateScenarioResponse` reports. Java `Catalogue.Operation`, `Phase`, and `RecordInput` map to `CatalogueOperation`, `CataloguePhase`, and `CatalogueRecordInput`; unknown operations are non-pass for a consumer. Java `OffsetCommitRetryOracle` maps to the `ScenarioAssertion.offset_commit_retry` alternative; the ordinary scenario validation and execution path derives capability requirements and evaluates it. Feature negotiation requires `scenario.catalogue.instantiate.v1`, `scenario.catalogue.workload.v2`, and `scenario.assert.offset-commit-retry.v1` when used. Workload v2 replaces the old boolean readback field (reserved) with an optional explicit readback message and adds key presence. Java `Catalogue.Readback` and `ExpectedRecord` map to `CatalogueReadback` and `CatalogueExpectedRecord`; absent key is null and a present empty key is empty. This is a coordinated pre-release source/schema break limited to the workload surface. No Java-to-sidecar wire change or language-specific SDK is introduced.

`TopologyRecoveryOracle` maps to `ScenarioAssertion.topology_recovery` (16), feature `scenario.assert.topology-recovery.v1`. Its `partition`, optional group and three named topology witnesses map directly to the remote fields; omitted group selects leader/Produce, present group selects coordinator/OffsetCommit. The existing `mutate` and topology witness alternatives represent the quiescent moves. No client-side interpretation or extra run service is required. See the [topology recovery contract](remote-catalogue.md#quiescent-topology-recovery).

## Run provenance: one identity on both surfaces (issue #525, O3 and D10)

A run states what it is a run of and what it ran on, and the two surfaces state it the same way.

| Java (`RunHandle.provenance()`, `RunProvenance`) | Remote (`Run.provenance`, `Run.execution`) | Rule |
| --- | --- | --- |
| `definitionDigest` | `DefinitionProvenance.digest` | The canonical `definition/v1` digest as `sha-256:<hex>`, computed by one shared codec (`kestrel-definition`: `DefinitionDigest` in Java, the same encoder and digest in the host). One definition has one digest on both surfaces, proven over every catalogue revision (`DefinitionDigestParityTest`) and through the host's catalogue and run reads. A catalogue entry's digest is of the entry's own definition (its revision and bound arguments are part of it); an authored or composed definition has its own name and no revision. Empty in Java when the definition has none: a native definition (it holds a callback), or one the canonical vocabulary does not carry. It never differs because of the execution target. |
| `implementationVersion` | `ExecutionProvenance.implementation_version` | The version the backend that runs the run reports (`ClusterBackend.implementationVersion()`: the sidecar's own version from the negotiation; the broker release a real cluster is started with; unknown for a double). Empty in Java and not set remotely when the backend states that it does not know it, and until the run has created its backend; never invented, never blank. Every backend states it, so none can leave it unconsidered. |
| `backend`, `managedExecutor` | `ExecutionProvenance.backend`, `managed_executor` | Unchanged: the backend the target named, and the provider descriptor fixed at admission. |

Digests of the catalogue's immutable revisions are pinned by a checked-in baseline (`definition-digests.golden`), so moving the codec or changing the wire form never changes one silently.


## Run synchronization (issue #525, D8)

A consumer waits for a run through the run's own events and the arrival it makes, on both surfaces; neither owns a wait loop and there is **no wait RPC** (`StreamRunEvents` is already the right primitive: a cursor, a bounded replay window and a terminal event that is always last). Feature `scenario.run-sync.v1` covers the three event bodies, so a client that relies on them is refused by a host that lacks them instead of being left to poll; the resume wait is a field of the arrival of `SignalRun` (feature `scenario.signals.v1`, below).

| Java (`Run`, `ExternalRun`) | Remote | Rule |
| --- | --- | --- |
| `Run.events()` (`RunEvents.after`, `next`), `RunEvent` | `StreamRunEvents` and `RunEvent` | The same gap-free sequence from 1 in a bounded window; a cursor older than the window is `RunEvents.ObservationLost` and `OBSERVATION_LOST` (never a silent skip), one beyond the last event is `IllegalArgumentException` and `INVALID_ARGUMENT`; nothing follows the terminal event. |
| `RunEvent.StateChanged`, `StepChanged`, `BarrierSignalled`, `Terminal` | `state_changed`, `step_changed`, `barrier_signalled`, `terminal` | Unchanged bodies. |
| `RunEvent.CheckpointArrived`, `CheckpointResumed` | `workload_checkpoint_changed` (`resumed` false or true) | One remote body is two Java records: an arrival is the caller's claim, a resume is the engine's grant. |
| `RunEvent.EndpointsPublished`, `ExternalRun.awaitEndpoints(bound)` | `endpoints_published` (7), `GetRun.bootstrap_servers` | Recorded in the same critical section that publishes the addresses, so a reader that has seen the event finds them on a `GetRun` taken after it (while the run is `RUNNING`), and a reader that connects later replays it. `RUNNING` does not imply it. Not announced by a run that ends first; `awaitEndpoints` then throws `RunEndedException` carrying the result, and a remote reader reads the terminal event. |
| `RunEvent.CompletionAccepted` | `completion_accepted` (8) | Once, when the completion claim is admitted; an identical replay is not announced again. |
| `RunEvent.InterventionRecorded` | `intervention_recorded` (9) | Once per checkpoint, after the arrival's own event, when its receipt is recorded. |
| `ExternalRun.arriveAndAwaitResume(checkpoint, receipt, bound)` | `SignalRun.checkpoint_arrival` with `CheckpointArrival.await_resume_millis` | The host answers when the engine grants resume, the run ends or cancellation is admitted, or the time is up, with the run as it stands. State based: a timeout is an ordinary answer (Java: `TimeoutException`; the arrival stands in both), a repeat only waits again. Over `Limits.max_await_millis` is `INVALID_ARGUMENT` (a wait on anything but an arrival cannot be written: the field exists only in `CheckpointArrival`); a `SignalRun` that does not list `scenario.signals.v1` is `UNSUPPORTED`. |
| `Run.awaitCondition(RunCondition, bound)`, `AwaitResult` | none | A condition is a fact in the event sequence, so a remote reader evaluates it on the stream. Terminal-first and cancelled return at once (`TERMINAL_FIRST`, `CANCELLED`); a timeout is `TIMED_OUT` and is not cancellation. |
| `Run.cancel()` | `CancelRun` | Never rewrites a result already recorded. |

Rows C223 (the endpoints event), C224 (the completion and intervention events) and C225 (the arrival that waits) and C226 (a pending wait ended by the run's own deadline) are implemented in both suites. Java names a checkpoint by its name; a typed `CheckpointRef` arrives with the portable model revision, and `readbackObligations()` with it.

## Signals and preflight (issue #525, D3, D4; S4)

`SignalWorkload` and `ValidateManagedRun` are replaced, with no shim, by two calls under new names: an old host answers a new name `UNIMPLEMENTED`, and a new host answers an old name the same way, so an old-shaped request can never be read as a different one (the old flat signal meant "the workload has finished" when it was empty).

### `SignalRun` (feature `scenario.signals.v1`)

A signal is exactly one variant of a `oneof`; none set is `INVALID_ARGUMENT`. It is a claim of the workload about its own traffic, never evidence, and it is idempotent by state: the response says whether this call changed the run (`ADMITTED`) or the run already stood as the signal says (`REPLAYED`), so a client that lost a response replays it and learns which, also after the run ended.

| Java (`ExternalRun`) | Remote `SignalRun` variant | Rule |
| --- | --- | --- |
| `signalBarrier(name)` | `barrier` | `name` is nonempty and one the definition awaits; allowed before the workload is active; given once and for good (a repeat is `REPLAYED`). |
| `arrive(checkpoint)`, `arriveAndAwaitResume(checkpoint, bound)` | `checkpoint_arrival` without `receipt` | The next selected checkpoint with the workload active; refused when the binding bound an intervention there. `await_resume_millis` is a field of the arrival. |
| `arrive(checkpoint, receipt)`, `arriveAndAwaitResume(checkpoint, receipt, bound)` | `checkpoint_arrival` with `receipt` | The receipt must equal the binding's explicit choice for that checkpoint and rides only with its arrival (it has no meaning alone); needs `scenario.actor-report.v1`. |
| `complete(ExternalRun.Legacy)` | `legacy_completion` | A definition with no typed plan and an assertion that reads the workload report; the report holds a record or a readback. A different report after the first is `ALREADY_EXISTS`. |
| `complete(ExternalRun.Actors)` | `actor_completion` | A definition with a typed plan and a bound actor binding; the receipts are validated against the plan; needs `scenario.actor-report.v1`. |
| `complete(ExternalRun.Bare)` | `bare_completion` | Accepted as a claim even when the definition requires a report: the run then ends `Invalid` at judgment, it is not refused at signal time. |

The disposition is decided inside the one serialized admission that makes the change (the lane's own answer to "was this newly admitted"), never by comparing run state before and after, so identical signals sent together admit exactly one and replay the rest (C235). A checkpoint arrival that asks to wait also carries `resume_wait`, decided in the same moment: `RESUME_GRANTED` is the only value that lets the workload continue, and `WAIT_EXPIRED`, `RUN_ENDED` (the run's own end, not the wait's bound), `CANCELLED` and `WAIT_INTERRUPTED` are each distinguishable and are never a grant. When a wait could end for more than one reason the order is fixed and decided from the facts inside the run's critical section, never by which a waiter woke to first: a grant, then an admitted cancellation (a cancel that reached the run while it was live), then the run's end, then the bound; `RUN_ENDED` is therefore only a run that ended with no cancellation admitted, and a cancel that arrives after the run's terminal state never rewrites it (the Java `RunEndedException` carries the same distinction as `AwaitResult.Kind.CANCELLED` or `TERMINAL_FIRST`) (Java: `arriveAndAwaitResume` returns normally only on a grant, throws `TimeoutException` on expiry and `RunEndedException` when the run ended first); `NOT_REQUESTED` says nothing was waited for. A successful call alone is never permission to resume. A managed run, a run with no external workload and a refused signal change nothing (`INVALID_ARGUMENT`); a client that does not list `scenario.signals.v1` is `UNSUPPORTED` before any change. Rows C230 to C232 are implemented in both suites.

### `PreflightRun` (feature `scenario.preflight.v1`)

`Preflight` is one structured answer on both surfaces: per part (`DEFINITION`, `BINDING`, `EXECUTOR`, `TARGET`) a status (`ESTABLISHED`, `REFUSED`, `UNDETERMINABLE`) and diagnostics (a stable code, a severity and the capabilities missing), the definition's requirements and digest, the remote features the request needs and the depth that was asked. The host answers through the Java admission itself (`Kestrel.ScenarioAccess#preflight`), so the two cannot judge a definition differently; `PreflightEquivalenceTest` proves it over every catalogue revision, on every lane, at both depths.

| Java | Remote | Rule |
| --- | --- | --- |
| `preflight(request)` (`Depth.STRUCTURAL`) | `PreflightRun` without a `target` | No I/O: the definition, the binding and the executor. A requirement decided on the negotiated target (a broker requirement or a variant's applicability) is `UNDETERMINABLE` (`target.negotiated`), never a refusal. |
| `preflight(request, Depth.TARGET)` | `PreflightRun` with a `target` | Also the actual backend registry and the backend's own static answer: is the backend registered (`target.backend-unknown`), does it accept the options (`target.backend-refused`), can it present the Kafka target and variant the definition needs (`target.kafka-inapplicable`), does it support every capability, fault and state read it requires (`target.capability-missing`, naming them). It may start the backend's sidecar and never opens a cluster. The same question, through the same gates, a run asks before it provisions (`TargetAdmission`), so a refusal is the outcome a start ends with. |
| `ExecutionRequest.unbound()`, `.managed(ref)`, `.external(binding)` | `binding`: `none`, `managed_executor`, `external` | The lane is part of the question; there is no default lane. |
| `Preflight.refusal()` | `refusal`, `refusal_kind` | `INVALID`, `UNSUPPORTED` (at `PREFLIGHT`, naming the capabilities) or, at target depth, `INAPPLICABLE`. |
| `Preflight.requiredRemoteFeatures()` | `required_feature_ids` | The definition-derived features plus the lane's (`scenario.managed-execution.v1`, `scenario.actor-report.v1` for a typed external binding). |
| `NoSuchElementException` for an unknown executor | `NOT_FOUND` | The only refusal that is a transport error besides an undecodable definition (`INVALID_ARGUMENT`) and an unlisted feature (`UNSUPPORTED`). |

`ESTABLISHED` is never a verdict and never qualification: at target depth it carries the notice `target.static-only`, because a started session's runtime capabilities and effective compatibility are checked only when a run starts (a run can still end `Unsupported` at `RUNTIME`). One divergence is deliberate and a limit of the remote host, not of any plan: a plan whose completion receipts the host cannot export is refused by the host's managed lane (`executor.host-export`), while the Java facade, which exports nothing, admits it. Rows C227 to C229 are implemented in both suites.

### Lane safety and reconciliation

There is no mode field on `CreateRun`: the managed lane is `CreateManagedRun`, so an old host answers `UNIMPLEMENTED` and can never ignore a mode and start the wrong lane; a request's fingerprint includes its lane, so one key used on one lane and replayed on the other is `KEY_REUSED_WITH_DIFFERENT_REQUEST`, never a second run (C233). After a lost response a consumer reconciles each mutation without a duplicate effect: a creation by replaying its key (or reading it with `Operations.Get` and the run creation scope), a signal by replaying it and reading its disposition (C234).

## The portable model revision (issue #525, S5)

A typed plan names its actions, and a definition states its workload as one value. Both surfaces use the same model and the same
canonical encoding, so one definition has one digest wherever it is computed.

| Java | Remote | Notes |
| --- | --- | --- |
| `ActionId` (in `domain.identity`, with the other typed references; a name `[a-z][a-z0-9-]{0,63}`, or the reserved legacy form `#<n>`), `PlannedAction(id, action)`, `ActorWorkload.actions()` is a `List<PlannedAction>` | `ActorAction.id` (200), the id form | `ActionId.named` refuses `#<n>`; the legacy form is made only by `PlanBuilder.addLegacy`, by decoding the legacy-ordinal form and by freezing. |
| `ActionRef(id)` in actions and oracles (`ActionReferences`: `references()` and `inPlanOrder()`) | `ActionRef { oneof ref { string id; uint32 ordinal } }` | A reference resolves when the plan and the definition are built: an unknown id, a reference that is not an earlier action, and an action of the wrong kind (`AwaitRawProduce.start` naming a `Produce`) are refused with the same message in Java (`IllegalArgumentException`) and over the wire (`INVALID_ARGUMENT`). |
| `PlanBuilder.add(id, action)` returns the `ActionRef` later actions and oracles hold; `scoped(prefix)` gives a reusable sequence its own namespace; `addLegacy`/`legacy(...)` assign `#1..#N` | the id form, or the legacy-ordinal form when the ids are exactly `#1..#N` | Inserting an action never re-points a reference, because a reference does not say where an action is. |
| `WorkloadContract` (`None`, `Untyped`, `ActorPlan`), `PortableScenario(scenario, workload)` | `WorkloadContract { none, untyped, actor_plan }` in `ScenarioDefinition.workload` (19) | `external_workload` (9) and `actor_workload` (17) are reserved. Unset is `INVALID_ARGUMENT`. |
| Receipts (`*Report.Receipt.action()` is an `ActionId`), `ActorReportContract.Completion.completedActions` is a `List<ActionId>`, `OperationBinding.Session.execute(ActionId, Action)` | `ActionRef` in every receipt and `ActorCompletionReport.completed` | A receipt is admitted against the plan's action of that id; the completion list must equal the plan's ids in plan order. |
| `WitnessRef<Q>`, `CheckpointRef`, `ActorRef`, `ObservationRef`, `Arguments` | strings and `map<string,string>` | The kind is a property of the Java type and of the validator (an assertion that reads a witness as a log is refused when the step that takes it asks for another kind). |

**Two wire forms, one canonical encoding.** A plan whose ids are exactly `#1..#N` in plan order and which has no named id is published in
the legacy-ordinal form (no action has an `id`, every reference is an `ordinal`); every other plan, including a frozen composite that keeps
literal `#n` ids beside named ones, is published in the id form (every action has an `id`, every reference is an `id`). Mixed forms and
non-canonical encodings are `INVALID_ARGUMENT`, so a second digest for one definition cannot exist; receipts and completion are in the plan's
own form. Decoding a legacy-ordinal plan assigns `#<n>` by position, so the domain only ever sees `ActionRef`.

**Digest.** `definition/v1` hashes the legacy-ordinal form exactly as the encoder did before this revision: the workload union hashes as the
pair it replaced (`none` is `external: no`, `untyped` and a plan are `external: yes`), and every message that holds an `ActionRef` is printed
with the original field name and number (the `legacy_ordinal` field option), so the bytes are unchanged. The id form is hashed under the same
domain with the ids included. The checked-in baseline (`kestrel-host/src/test/resources/golden/definition-digests.golden`) is compared with
the changed encoder in `DefinitionDigestGoldenTest`, and rows C236 to C239 check the forms, the union, the receipts and the baseline through
the remote surface in both suites.

**Features.** `scenario.workload-contract.v1` is derived from every definition and `scenario.action-ids.v1` from every typed plan. A request
that submits a definition lists them in `required_features`, so a host without them refuses it before any change, and a client that forgets
is refused too.

## Composition: slots, insertions, derivation and lineage (issue #525, S6)

An additive extension keeps the base's obligations **and** its execution contract; a deliberate change is a derived definition. Java and the host share one transformation
(`ScenarioComposition` in the application layer), so a composition has the same canonical definition and the same `definition/v1` digest whichever surface made it
(`ComposeScenarioTest` and `ComposeWorkflowTest` require it).

| Java | Remote | Semantics |
|---|---|---|
| `Effect`, `Footprint`, `ActionEffects.classify(action, topic)`, `StepEffects.classify(step)` | none (the classification is the host's, applied to the request) | Every action and step has an effect and an interference footprint (API keys, topics and partitions, an existing client, a connection, time). `ActionEffectsTest` fails for an action with no classification. Only `NONE` and `READ_ONLY` are considered for insertion, and being in that set is never sufficient. |
| `InsertionSlot` (anchor: an action and a position, or a checkpoint; `covers`; `fixture`), `PortableScenario.slots()` | `ScenarioDefinition.insertion_slots` (20), `InsertionSlot`, `ActionSlotAnchor`, `InterferenceFootprint`; feature `scenario.insertion-slots.v1` | A slot is data in the definition and part of its digest. It is a contract its author declares and the named fixture exercises, never a proof of noninterference. A slot that contradicts the definition (no such anchor, declared twice, covering what a fault selector matches, or time in a plan that measures a bounded window) is refused when the definition is built. |
| `ScenarioExtension(name, checkpoints, actions, assertions)`, `ScenarioExtension.ActionInsertion(anchor, position, actions)`, `ScenarioAccess.compose(base, extension)` and `compose(Catalogue.Entry, extension)` | `ComposeScenarioRequest.extension` with `ScenarioExtension.actions` (4), `ActionInsertion`; features `scenario.additive-composition.v1` and, for inserted actions, `scenario.insertion-slots.v1` | An inserted action or step is accepted only with an empty footprint or one covered by a slot of the base at that anchor; otherwise `IllegalArgumentException` / `INVALID_ARGUMENT` "... cannot be established as experiment-neutral for this definition; use a derived definition". A declared product intervention is never neutral. Inserted actions are named (the legacy `#<n>` form is reserved) and may refer to base actions by id. A plan-derived read or wire obligation is re-derived, so the base's expectations stay and the new ones are added. |
| `Derivation.from(base \| entry).renamed(n).restate(..).restateAll().atCheckpoint(..).insertActions(..).assertThat(..).declareSlot(..).build()`, `ScenarioAccess.derive(derivation)` | `ComposeScenarioRequest.derive` (5), `DeriveScenario`; feature `scenario.derivation.v1` | Anything may change; nothing is inherited: it must be renamed, base assertions are judged only if restated, base slots are not inherited. |
| `Lineage(kind, baseDigest)`, `PortableScenario.lineage()`, `RunProvenance.lineage()` | `ScenarioDefinition.lineage` (21), `DefinitionLineage`; `DefinitionProvenance.derived_from_digest` (7) and `lineage_kind` (8); feature `scenario.derivation.v1` | Part of the definition and of its digest: a composed definition never has its base's identity, and a derived one is never presented as the original. The base digest is the entry's own for a catalogue entry (`compose(Catalogue.Entry, ..)`), and the digest of the submitted definition remotely. |

**A frozen composite.** A legacy-shaped base (every action `#<n>`) that gains a named action is published in the id form: every action has an `id`, the base's keep their
literal `#<n>`, every reference and every slot anchor is an `id`, and the composite round-trips with a stable digest. A slot anchored in the other form is refused, so a
definition still has exactly one encoding.

**Features.** `scenario.insertion-slots.v1` is derived from every definition that declares a slot and required by a request that inserts actions; `scenario.derivation.v1` from every
definition that carries a lineage and by a `derive` request. A request lists them, so a host without them refuses it `UNSUPPORTED` before composing and never ignores an insertion or a
derivation. A composition's output carries a lineage, so submitting it also needs `scenario.derivation.v1`. Rows C240 to C243 are implemented by both suites.

## Catalogue consolidation (issue #525, S10)

The catalogue has one vocabulary on both surfaces, with no shim: unbound descriptors, and instantiation of an exact revision. Row C252 is implemented in both suites.

| Java (`Kestrel.catalogue()`) | Remote (`Catalogue`) | Rule |
| --- | --- | --- |
| `descriptors()` (renamed from `listDescriptors`) | `ListScenarioDescriptors` (`scenario.catalogue.descriptors.v1`) | A complete deterministic snapshot of every registered exact revision, never filtered by feature, capability or hold and never truncated. |
| `describe(Reference)` | `DescribeScenarioDescriptor` (`scenario.catalogue.descriptors.v1`) | One exact reference; unknown is `NoSuchElementException` in Java and `NOT_FOUND` remotely, `latest` is never a revision. |
| `instantiate(Reference, Arguments)` (`Arguments.none()` takes every default) | `InstantiateScenario` (`scenario.catalogue.instantiate.v1`) | The only call that binds. The request lists every feature the instantiated definition needs or is refused `UNSUPPORTED` naming them. |
| `list()`, `get(id, revision)`, `bind(id, revision, Map)` removed | `ListScenarios`, `DescribeScenario` and the feature `scenario.catalogue.v1` removed | `ListScenarios` bound every registered entry with its defaults in one unbounded answer and left out, instead of refusing, an entry whose features the request did not list; the two Java twins did the same without the feature check. A caller who wants every default instance lists the descriptors and instantiates each. The registry `Catalogue.list()` remains the domain's own, not a consumer entry point. |

An old host answers the removed names `UNIMPLEMENTED`, and a new host answers a call to them the same way, so a call in an old shape is never read as another. `DescribeScenarioRequest` is kept: it is the exact-reference request of `DescribeScenarioDescriptor`, and its field numbers did not change.

## Operation bindings (issue #525, S7 and S7b)

The binding contract of consolidation design section 8 is implemented on both surfaces. Java passes an `OperationBinding` inline; a remote consumer registers its operations and is invoked by the host over a session it opens. The host's `RemoteOperationBinding` is that same `OperationBinding.Session` seen through the stream, so the one engine, the one admission, the one cleanup order and the one judgement serve both: there is no remote-specific runner. Rows C244 to C250 are implemented by both suites.

| Java | Remote | Status and rule |
| --- | --- | --- |
| `OperationBinding` (`capabilities()`, pure `unsupported(...)`, `open`, `Session.execute(ActionId, Action)`, `reports()`, `Session.intervene`), `Draft.Portable.operations(binding, interventions...)` | `CreateBoundRun`, `OpenBindingSession`, `BindingDeclaration` (feature `scenario.binding-session.v1`), `PreflightRun.remote_binding` | Same contract on both surfaces. The declaration is the registration: its `operations` are the `ActorAction` kinds the consumer performs and its `interventions` are the explicit choice for every checkpoint the definition declares. `PreflightRun` judges it by the Java admission itself (`ManagedActorExecution.validateConsumer`), so a Java and a remote caller get the same parts, codes and refusal. Equivalence is asserted by `RemoteBindingEquivalenceTest` (Java) and `workflows/equivalence_test.go` (Go) against one checked-in fixture per experiment (`contracts/equivalence`): the same definition digest, outcome, assertions judged, lane story and receipts, and a defective implementation fails identically. |
| `ClientOperationReport` (`Produced`, `Seeded`; `ClientOperationAdmission`), the receipt of `Produce` and `SeedRecord` (S13) | `ActorCompletionReport.operation_receipts` (`ActorClientOperationReceipt`, `ActorProduceReceipt`, `ActorSeedReceipt`, `ActorSentRecord`), `ClientOperationAssertion` (judgment), feature `scenario.client-operation-receipts.v1`, contract rows C253 and C255 | One admission and one judgment on both surfaces: exactly one receipt per such action, from its actor, for exactly its records in order (topic, partition, key, value); an offset exactly when acknowledged and an error exactly when not; no receipt is a skipped operation (`Invalid`); a failed acknowledgement is admitted as an observation (the managed executor reports one exactly as a consumer's binding does). Judgment is distinct from admission: `ClientOperationOracle` / `ClientOperationAssertion` states per send action `ACKNOWLEDGED` or `FAILED`, an outcome that differs is `Failed`, a missing receipt `Invalid`, and a definition whose plan sends records without stating exactly one such assertion naming exactly its sends is refused. The host derives the feature for any definition with such an action. |
| `ClientOperationReport` (`Began`, `Ended`, `Abandoned`, `Identity`; `ClientOperationAdmission`), the receipt of `BeginTransaction`, `EndTransaction` and `AbandonTransaction` (S14) | `ActorClientOperationReceipt` `begin` / `end` / `abandon` (`ActorBeginReceipt`, `ActorEndReceipt`, `ActorAbandonReceipt`, `ActorHeldIdentity`), `ClientOperationAssertion` (judgment, the same assertion as the sends), feature `scenario.transaction-receipts.v1`, contract rows C258 to C260 | One admission and one judgment on both surfaces: one receipt per such action from its actor; an end reports the resolution the action asked for and an abandon the abort policy the action declared; an end that completed only on a transaction the client began; one producer id per client and an epoch that never goes back; an error exactly when the transition did not complete, and then no identity; the identity is optional (a client that does not expose it reports none, never a producer id of zero); no receipt is a skipped operation (`Invalid`); a failed transition is admitted as an observation and judged (`ACKNOWLEDGED`: completed as the action says, `FAILED`: the client saw an error; an abandonment is always a disposal, its abort attempt observed and never judged). A binding may declare `begin_transaction`, `end_transaction` and `abandon_transaction` and is handed them as inputs only. The host derives the feature for any definition with such an action. |
| `TopicRef` (`primary()`, `named(String)`; `ActorWorkload.topicOf`), the optional `topic` of `Produce`, `WireProduce`, `WireAcksProduce`, `WireListOffset`, `WirePartitionRead` and `NoCommittedRecords` (S17) | the optional `topic` field of `ActorProduce` (`produce` only), `ActorWireProduce`, `ActorWireAcksProduce`, `ActorWireListOffset`, `ActorWirePartitionRead` and `ActorNoCommittedRecords`, feature `scenario.topic-addressing.v1`, contract rows C261 and C262 | One rule on both surfaces: the topic an action addresses is a field of the action (a request, never of its receipt); the empty string is the primary topic and is never written, so a definition that addresses only its primary topic has the digest it always had. A named topic must be declared by the cluster and must not be the primary topic's own name (one spelling), a bound partition names a partition of the primary topic, and each named topic's partition bound is its own. A queued Produce, the keyed producer and the other actions without the field address the primary topic. The receipt of a send (`ClientOperationReport.Ack` has always carried its topic) is admitted only for the topic its action addressed, so evidence of one topic never stands in for another's; the host derives the feature for a definition that names another topic and a client that does not list it is refused `UNSUPPORTED` before any change. A binding is handed the topic as an input of the `produce` it is invoked with. |
| `StateInvariant.CoordinatorIs`, `CoordinatorChanged`, `TransactionResolved` and `GroupMembers` (S18, S19; `StateInvariantOracle.requires()` adds each invariant's own backend capabilities) | the `StateInvariantSpec` members `coordinator_is` (10), `coordinator_changed` (11), `transaction_resolved` (12, with a `TransactionResolution` of closed, aborted or committed) and `group_members` (13), feature `scenario.state-invariants.v1`, contract rows C263 and C264 | One mechanism on both surfaces: a fact over a witness is an invariant the one `StateInvariantOracle` evaluates, not a recipe-specific oracle. Each kind reads only the witnesses it names, needs the weakest ordering it can decide with, and fails closed: a fact the state shows passes, one it does not show fails that assertion, and a missing, unanswered, wrong-kind or wrongly ordered witness (or a transactional id with no state) ends the run `INVALID`. A claim that omits what it states (a broker, a count, a resolution) is refused, never read as zero or as closed. The specialised oracles these generalise (the coordinator placement, transaction placement, coordinator moved, transaction closed and group membership oracles) are removed in S19 and their assertion members (`group_membership` 21, `coordinator_moved` 36, `group_placement` 38, `transaction_placement` 40, `transaction_closed` 55) are reserved: a message that still carries one is an assertion of no kind, refused `INVALID_ARGUMENT` (C264). |
| `ExactWireVersions` (the `CompatibilityRequirement.ApiVersions` a plan implies, one per distinct API and version of `WireProduce`, `WireBatchProduce`, `WireAcksProduce`, `WireListOffset`, `WirePartitionRead`, `WireMetadata`, `WireInitProducerId` and `LookupCoordinator`), carried in `ScenarioCompatibility.exactWire` and judged by `CompatibilityGate` (S20) | no field: the existing `version` of `ActorWireProduce`, `ActorWireBatchProduce`, `ActorWireAcksProduce`, `ActorWireListOffset`, `ActorWirePartitionRead`, `ActorWireMetadata`, `ActorWireInitProducerId` and `ActorLookupCoordinator`, feature `scenario.exact-wire-versions.v1`, contract rows C270 and C271 | One rule on both surfaces: an action states the version it exchanges and holds no list of legal versions (only a value that cannot be a protocol version, outside the non-negative int16, is malformed); the target is the judge, at preflight (`INAPPLICABLE`, nothing provisioned) where the registry or the backend states its ranges and when the session starts otherwise (`UNSUPPORTED` at runtime), and never another version in its place. The requirements are derived from the plan, not authored, so they are not in the definition's digest. |
| `ElapsedIntervals` (`WaitInterval`, `NoAcks`, `NoCommittedRecords`, `ReadValuesWindow`), `IntervalReport` (the engine's measurement), `WorkloadDriver.Checkpoints.time()` (S16) | no field: the host measures on its own clock; contract rows C256 and C257 | One rule on both surfaces: a bare `ActorWaitInterval` is performed by the engine and never appears in a `BindingInvoke` (the declaration needs no operation for it); an observation interval a binding performs (`no_acks`) is measured by the engine around the invocation and a binding that returns early ends the run `INVALID`; a completion a consumer reports whole (`SignalRun` with an actor completion) is refused `INVALID_ARGUMENT`, the run unchanged, until the intervals of the plan have passed since activation. `IntervalReport` is engine evidence and has no wire form: a consumer cannot report one, and the export of a managed completion omits it. The elapsed time inside a client's own receipt (`ActorQuietCallbacks.elapsed_nanos`, `ActorReadObservation.elapsed_millis`) stays the client's account. |
| `ActionInputs.of(WireMetadata)` (the request without `expectedTopicError`, partitions and absent brokers) | `BindingInvoke.request.wire_metadata` with `expected_topic_error` unset, no `partitions`, no `absent_brokers` (contract row C254) | The consumer reports the answer it received (`ActorObservation.wire_metadata`); the engine judges it against the expectation it kept (`ProtocolExchangeAdmission`), and no answer is `Invalid`. |
| the managed executor (`KafkaActorExecutor`) is an `OperationBinding` with `Capabilities.OPERATIONS_ONLY` | `CreateManagedRun` with an installed provider | Same contract on both surfaces: the host's managed lane and the Java `managed(ref)` request run the one `ManagedActorExecution` admission and driver. |
| a consumer's binding is handed `ActionInputs.of(action)` (the action with its embedded expectation removed; an action with no inputs-only form is `Unsupported` at `PREFLIGHT`, code `executor.no-inputs-only-form`) | `BindingInvoke.request` carries the same projection (constraint C3) | The projection is defined in `kestrel-domain` so both surfaces use one. A contract test (`InputsOnlyInvocationTest`) walks every kind of `ActorAction`: a kind a consumer can be handed has no field that states an expectation (a readback's records are cleared), and every kind that embeds one cannot be registered. The managed executor, installed by the operator, is still handed the whole action until S21 removes the embedded `expected*` fields; the engine judges its receipts as it judges a consumer's. |
| `Session.execute` returns once the operation has met its contract; `reports()` after the last action | `BindingReceipt` (`done` or the typed receipt of that one action, in the `ActorCompletionReport` envelope: `control_receipts`, `reads`, `operation_receipts`, and for an exact Metadata request the `wire_metadata` observation of its actor) | The receipt is admitted incrementally by `ActorReportContract.admit(plan, action, reports)` over the prefix of the plan, then the whole completion by the same validator the Java run uses. A family that cannot be admitted one action at a time (`admitsIncrementally`) is not handed to a binding. |
| intervention lifecycle: `HostedBinding.Operations.interventions` (one explicit choice per declared checkpoint), `Session.intervene` called at most once at the checkpoint, `RunEvent.InterventionRecorded` | `BindingIntervene` / `InterventionReceipt` over the session; `intervention_recorded` | A hosted run has no control lane, so `DIRECT_CONTROL` is `Unsupported` for a hosted binding; a plan that awaits an external barrier is `Unsupported` for every binding (code `executor.barriers-unsupported`), so `BindingBarrierReached` is refused. |
| a thrown exception is `InfrastructureError`; a hung binding is bounded by the run deadline | `BindingFailure`, a lost session, an overrun (`deadline_millis`), an attach that never comes | Binding transport faults have no Java counterpart (a JVM call cannot drop): session loss, redelivery and fencing are an **intentional divergence**, equivalence is asserted on evidence and verdicts and not on transport events. |

**The session.** One state machine per run (`BindingMachine`), a pure function of the events it is given and mutated only on the run's single event lane, so every race has one result that a test can fix. States: `AWAITING_BINDING`, `OPENING`, `READY`, `INVOKED`, `ACKED`, `INTERVENING`, `INTERVENING_ACKED`, `FINISHING`, `CANCELLING`, `TERMINAL`; a lost stream is a flag on a state, not a state. Messages, host to consumer: `Attached` (bounds, and whether a `Resume` is expected), `Open`, `Invoke`, `Intervene`, `Ping`, `Cancel`, `Finish`, `Fence`; consumer to host: `Attach`, `DeliveryAck`, `Opened`, `Receipt`, `InterventionReceipt`, `Failure`, `Pong`, `Resume`, `Closed`, `Detach`, `BarrierReached`. The epoch is the consumer's: the first attach claims any epoch of at least 1, a reattach a strictly higher one; a lower epoch is fenced (the host sends `Fence` and ends the stream) and an equal one of a live session is `ALREADY_EXISTS`.

- **One outstanding invocation, one invocation id (`<run id>/<action id>`), never a different invocation for one action.**
- **Redelivery (D1 to D4).** The host records the highest `DeliveryAck` per subject. After a reattach the consumer's `Resume` says `NOT_SEEN`, `RECEIVED_NOT_STARTED`, `STARTED`, `COMPLETED` (with the stored receipt), `UNKNOWN` or `OPEN_DONE`, about the latest delivery it holds (a consumer that holds none names none). A delivery that was **not acknowledged** is redelivered only when the same consumer instance that holds the journal attests `NOT_SEEN` or `RECEIVED_NOT_STARTED`; an **acknowledged** delivery is never redelivered; a fresh process cannot attest and its `UNKNOWN`, a missing `Resume` and a contradiction are all `UNKNOWN_OUTCOME`, which ends the run as an infrastructure error with `invocation_unknown` recorded, the action never repeated and no receipt fabricated. A `Resume` that names the latest delivery the host has already settled holds nothing newer than that.
- **Races, each decided by lane order and each with a test row in both orders** (`BindingMachineRaceTest`, injected scheduler, no sleep): cancel against receipt (a receipt after the cancel is `receipt_late`; the cancel wins; a cancel after the outcome changes nothing), reattach against completion, deadline against a late receipt (the event enqueued first wins; at one instant the test fixes which was armed first), reattach against reattach (the higher epoch fences), heartbeat loss against a receipt, disconnect against `DeliveryAck`, and the reattach bound against the run's deadline (two distinct outcomes).
- **The generated disconnect matrix** (`BindingDisconnectMatrixTest`) runs every state against a drop before and after the host's last message and against a reattach of the same instance, of a fresh one and none, with a stub consumer that has a journal and counts what its product performed: an effect is performed at most once on every path, a state added to the table without a row fails the build, and a stub that performs the effect and drops without acknowledging is the negative control (a host that redelivered on the missing acknowledgement would be caught by the same check).
- **A different process cannot replace a stateful session.** Transport reconnection is not replacement of the implementation: once the consumer has opened its clients the session holds state (producer identity and epoch, pending sends, transactions, assignments, the product's own state) that only the process that opened them has, and no outstanding invocation does not mean none is needed. A reconnect by the same consumer instance is served as above; an attach by another instance is refused `UNRESOLVED_CONFLICT`, a live session is left alone, and if the session that held the state is lost the run ends as an infrastructure error (`unknown outcome` when an invocation was outstanding), never a pass, and nothing re-opens clients on the stranger's behalf. A takeover before the clients were opened is allowed.
- **The consumer's own discipline** (asserted on the reference binding without a host): what an operation observes is journaled at once and written only when the new stream's handshake is complete (the host refuses application messages before it has heard `Resume`); `Closed` is sent only when the clients were released, otherwise `Failure`; every way serving ends (cancellation, fencing, refusal) releases once, within a bound.
- **Bounds** are host constants advertised in `Attached` (`HostMain --binding-*-millis`): attach, reattach, heartbeat interval and miss budget, open, cleanup and per-action; the host's own scheduler (`BindingTimers`) is the only clock, replaced in tests.
- **Attribution.** `Open.client_id_prefix` is the host-issued prefix; the consumer's client for actor `a` uses `<prefix>.a`, which is how the broker-side evidence of its own traffic is attributed. A consumer that does not use it leaves attribution-dependent oracles without their evidence, and the run is `Invalid`, never `Passed`.
- **Provenance.** `ExecutionProvenance.binding` carries `kind = REMOTE_SESSION`, the host's digest of the declaration, and the implementation's self-reported name and version, labelled as the consumer's own words.

**Divergences from the sketch of design 8.6 to 8.8 (interpretations, recorded so a reviewer can disagree).** `CreateBoundRun` returns an `Operation` like the other two creation rpcs (the design sketched `CreateRunResponse`) and also carries `evidence_policy`. The session messages are prefixed `Binding` (`Opened` already names a session result). `InterventionChoice` is the existing `InterventionBinding`. `Receipt.body` carries the `ActorCompletionReport` envelope (only that action's families) instead of a bare `ActorObservation`, because the read and control families live there. `Open` carries `topic` (what an in-process binding is given as `plan.topic()`). `Attached` carries `resume_expected`, so a fresh process that takes a session over knows it owes a `Resume`. A stale epoch is fenced in-band with `Fence` (there is no `FAILED_PRECONDITION` kind in the taxonomy). The host sends no acknowledgement of `Closed`: it ends the stream, and the verdict is `Run.outcome`.
