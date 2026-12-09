# KESTREL consumer workflows (A8)

**Status:** the consumer acceptance workflows of the API design (#54). They were written before the API existed and are kept as the intent the Java and remote surfaces were designed against; ADR-0016 and ADR-0017 and the shared contract catalogue (`kestrel-tests/remote-go/contracts/contracts.tsv`) decide what is built. Each workflow is classified in section 5 as a foundational contract, a remote-architecture driver or an advanced capability acceptance contract; *future implementation* is never *future design*. Design only. These workflows are written in **consumer intent**: they use the concepts of ADR-0016 (cluster, session, rule, position, trace, witness, outcome) and deliberately **do not fix any interface signature**. Each workflow is a test of the future API: "does the proposed surface express this naturally?" Anything a workflow cannot say with today's concepts is recorded as a **demand** (section 3), not answered here.

**Conventions**
- *Consumer* means either a JVM test author (Java surface) or a non-JVM test author (remote surface); a workflow states which it exercises. Unless stated, the scenario must be expressible on **both**, with the same observable semantics.
- Faults use the ADR-0015 vocabulary as an **accepted baseline** (ADR-0015, 2026-11-19; not implemented): phases, `WithholdResponse`, `HoldRequest` (#125), mechanism versus error origin.
- "Capability" lines name what the workflow would need advertised; they are not claims that kfake provides it.
- Tags: **Areas** are the nine areas of the audit (1 lifecycle, 2 topology, 3 scenario, 4 fault control, 5 events/sync, 6 state, 7 capabilities, 8 errors/concurrency, 9 versioning/transport). **Decisions** are E1-E15 and P1-P6. **Principles** are 1-15.

## 1. Workflows

### W1. Lost acknowledgment of an applied Produce (the baseline)
*Areas 1, 4, 5, 6, 7. Decisions P3, E4, E5, E6. Principles 3, 5, 6. Both surfaces. Foundational.*

- **Given** a one-broker cluster opened with explicit endpoints (bind and advertised host, base port) and a topic, with **replayable observation negotiated** (the arming position below depends on it), and the consumer has been told the capabilities it got.
- **And** the consumer arms a rule for the first Produce on one partition, at the point after the effect is applied and before the response, that withholds the response forever and closes the connection; arming returns only once the rule is active, with a position from which its own arming can be replayed.
- **When** a **controlled idempotent workload** produces one record, retries after the connection loss, then produces another.
- **Then** the consumer can wait for "the fault fired" from that position (the wait would succeed even if it fired before the call), within a bound, and learns a typed result either way.
- **And** the trace shows, for the lost request: observed, matched, applied, no response written, connection closed by the fault; the retry carries the same producer identity and base sequence.
- **And** the consumer can prove the record was applied exactly once with **evidence of the right kind**, and is told which kind it got (R17).
- **Negative control:** with nothing armed, the wait times out (typed) and the *controlled workload* shows no retry. The claim is about that workload, not about every Kafka client.
- **Failure cases:** the required capability is missing at open (typed refusal, nothing provisioned); the witness is not offered (typed refusal, never an inferred answer).

### W2. Hold a response, then change the topology
*Areas 2, 4, 5. Decisions P6, E4, E5, E11, E12. Principles 5, 6, 9. Both surfaces. Advanced capability.*

- **Given** a three-broker cluster, a consumer group with one member, and a response-phase rule that holds the **third** `OffsetCommit` response until the consumer releases it. **The hold is established (reported "held") before the topology change is triggered.**
- **When** the consumer triggers the change it intends (for example moving a partition leader, or moving the group's coordinator where the backend can do that in isolation; these are different mutations and the workflow names which it uses), waits for the mutation to complete, then releases the hold.
- **Then** the consumer can establish, with evidence of the **specific** relationships it needs: the mutation completed; the topology afterwards (R6); the hold and release events; and which happened before which. **No global total order across independent requests and topology changes is promised** (ADR-0003, ADR-0006); a relationship the backend cannot substantiate is reported as undecided.
- **And** the group's resulting committed offset can be verified by a witness.
- **Failure and concurrency cases:** (a) release twice: the second call returns the already-established result, not an error (R3); (b) release after the client disconnected; (c) the session closes while the response is held; (d) a second request on the **same connection** is blocked behind the held response and the consumer is told this up front (capability characteristic, R5).
- **Demand:** the consumer learns from the cluster, not by guessing, who the coordinator is now (R6).

### W3. Hold a request before apply
*Areas 4, 5, 6. Decisions P6, E4, E6. Principles 5, 6, 9. Advanced capability.*

- Same shape as W2 but with `HoldRequest`: the broker has not acted. The workflow names the **specific state change being withheld** (for example the commit of an offset), and the witness taken during the hold and the one taken after release have **comparable scope and a stated ordering guarantee** relative to the hold and release events; otherwise "old state, then new state" proves nothing.
- **Failure case:** the backend cannot guarantee that holding one request leaves unrelated requests unblocked: the capability is refused at open, never approximated.

### W4. Late subscriber, then act
*Areas 5. Decisions E5. Principles 5, 6, 12. Both surfaces.*

- **Given** a rule that fires immediately after arming.
- **When** the consumer subscribes only after the fault has fired, from the position its arming returned.
- **Then** the subscriber sees the match (historical replay). **But** a rule armed *after* a request was handled never matches that request (prospective matching): the workflow includes this contrast explicitly.

### W5. Observation loss
*Areas 5, 8. Decisions E5, E9. Principles 4, 5, 12.*

- **Given** a deliberately small retention and a consumer that falls behind.
- **When** the subscription ends with "lost".
- **Then** the failure names what was requested and what is the oldest retained position; the consumer may resubscribe from a later position, but the API **never reports the history as intact**, and any "never happened" claim over the lost range is refused.

### W6. A negative assertion over an incomplete or ambiguous history
*Areas 5, 3. Decisions E5, E6. Principles 5. Foundational.*

- **When** a consumer asks "no response was ever written for this request" against: (1) a live prefix; (2) a completed trace; (3) a trace whose retention evicted the start; (4) a completed trace in which the request was recorded with **`responseAttributionUnknown`**.
- **Then** the answers are respectively: undecided; decided **within the observation scope and coverage the trace declares**; refused; and **still undecided**, because a completed trace can be insufficient to decide one request's response. The consumer can ask what scope and attribution the trace carries.

### W7. Refusal at open: capability, compatibility and applicability
*Areas 7, 8. Decisions E9. Principles 4, 7. Foundational.*

Three different negotiation stages, which must not be conflated:

- **Backend capability refusal:** the consumer requires a capability the backend lacks: typed `Unsupported` with the missing ids; nothing provisioned.
- **Compatibility profile not presentable:** the backend cannot present a required Kafka compatibility profile: also `Unsupported`, raised in the compatibility stage, before provisioning (ADR-0007).
- **Applicability (scenarios only, see W15):** variants are established not to apply to the target: `Inapplicable` with evidence. Opening a bare cluster has no variants.
- Neither is a pass or an infrastructure error. An unsupported *platform* or a missing sidecar is an infrastructure error, never `Unsupported`.

### W8. Termination, cleanup and ownership
*Areas 1, 3, 4, 8. Decisions E4, E12. Principles 3, 9. Foundational.*

The workflow separates five things; "everything is gone" is not a requirement.

- **Scenario termination:** a run whose status is known ends with exactly one definitive outcome under the accepted precedence (cancelled, then deadline exceeded, then the assertions' verdict). When the **consumer process dies**, the execution status may not be knowable by anyone who survives: it inherits W14's handling, so a survivor recovers status by execution identity where the host still holds it and otherwise gets an explicit **indeterminate** result, never a fabricated outcome.
- **Session cleanup:** the rules, holds, listeners and other **resources owned by that session** are disposed of, and the consumer can verify that.
- **Registry shutdown:** processes owned by the registry stop when the registry closes, not when a session or the last handle closes. A reusable or externally supplied backend process surviving is **not** a cleanup failure.
- **Remote client disappearance:** what it owns is reclaimed according to an explicit ownership contract (after how long, by what trigger); not necessarily immediately.
- **Uncooperative workloads:** a workload that ignores interruption can outlive its scenario; that incomplete termination is **reported**, not hidden.
- **Given** an armed rule, a held response and a running workload; **when** the scenario is cancelled, its deadline passes, or the consumer's process dies; **then** each ends with the defined outcome (or, for process death, the W14 indeterminate result when status cannot be recovered) and the above holds.
- **Concurrency case:** cancellation races a hold release. The API states the linearisation point; the call that linearises second receives the already-established result, not an error unless one is warranted (R16).

### W9. Repeated executions
*Areas 1, 3, 4, 6. Decisions E7. Principles 3, 13. Foundational.*

- **Intent (not a mechanism):** execution *N+1* must not be affected by faults, topics, rules, positions or state left by execution *N*, and its trace starts clean.
- Three kinds of reuse are kept apart: **process reuse** (one backend process serving many sessions, already permitted by ADR-0003/0014), **session/cluster reuse** and **execution reuse**.
- **When** the consumer runs many executions in sequence on one long-lived process, and again in parallel.
- **Then** the consumer states the isolation scope and level it needs. A consumer that requires **guaranteed** isolation either receives that guarantee or a refusal; **best effort** is given only when the consumer explicitly allows it (R11). The workflow is the test for comparing a new session per execution, an explicit reset, or a reusable cluster; it must not assume a `reset()` exists.

### W10. Two authorised clients, an unauthorised caller, and a crash
*Areas 1, 8. Decisions E2, E15. Principles 3, 8. Foundational.*

- **Given** a session owned by a test process and a second authorised client (for example a monitoring client).
- **When** both observe and one arms a rule; then a process that merely **knows the session id** tries to arm and close.
- **Then** the authorised clients have **defined, different rights**; the unauthorised caller is refused with a typed error; the **ownership scope** of each right is stated.
- **Crash:** when the owner dies, what it owns is reclaimed. The workflow states **when detection is guaranteed** (for example on a closed connection) and when it is only eventual (a hung but live process); immediate reclamation is not presumed.
- The first two clients are concurrent authorised clients; the third is a distinct behavioural requirement.

### W11. A command that succeeds but whose acknowledgment is lost
*Areas 4, 8, 9. Decisions E15. Principles 8, 14. Remote surface. Foundational.*

- **When** a client arms a rule, the server installs it, and the acknowledgment never reaches the client; the client reconnects.
- **Then** the client can learn, without installing a second copy, whether its rule exists. The same holds for a mutation (add a broker) and for a close.
- **Scope and durability of deduplication are part of the contract:** how long an operation's record is kept, and whether it survives a **host restart**. If the record is lost, an absent record proves neither that the operation happened nor that it did not; the API must then return an explicit **indeterminate** result and say how to resolve it (inspect the cluster state, or start a new session), **not** guess. Whether to provide durable operation history or explicitly bounded retry guarantees is a decision for A9 (E15).
- **Failure case:** the host restarted in between and the session is gone: a typed "session unknown or ended", not silence.

### W12. Docker-hosted plus host-side client
*Areas 2, 9. Decisions E8. Principles 8, 11. Remote architecture driver.*

- **Given** a data plane that must be reachable from a container network and from the host.
- **Then** the consumer is told **which address is configured for which vantage point**, distinguished from **whether reachability has been independently verified** (KESTREL may not be able to verify from every vantage point). The consumer is also told that a wildcard bind is wider than the container network.

### W13. Version skew
*Areas 9. Decisions E10, E14. Principles 10. Foundational.*

Two directions, which differ:

- **Unknown event received by a client:** an older remote client receives an event it does not know. Specified behaviour: it preserves what it cannot interpret, fails the specific subscription, or the host refuses the older client at connect. No unknown value becomes a default; absent stays absent.
- **Unknown action requested by a client:** a newer client asks an older host for an action or phase it does not support. The request is refused with a typed error that names what is unsupported, before anything is changed.

### W14. Scenario run from a non-JVM consumer
*Areas 3, 8, 9. Decisions E1, E3, E9, E15. Principles 1, 4, 14. Remote architecture driver.*

Three concerns, kept separate: **workload orchestration**, **execution status** and **transport reconciliation**.

- **Workload:** the non-JVM consumer supplies and coordinates its own workload; the Java host does not execute arbitrary foreign-language code. How start, readiness and barriers are signalled between them is a design question (E3).
- **Known result:** when the execution result is known, the consumer receives the **same typed outcome and evidence** a JVM consumer would, including variant selection and the premises checked (R18).
- **Disconnection:** losing the connection is **not** proof the scenario failed. The scenario may have completed, failed, continued or been interrupted by a host crash. The consumer recovers execution status through a **stable execution identity** when possible (running, completed, failed). If it cannot be determined, the control operation returns an explicit **indeterminate** result. **A fabricated `ScenarioOutcome` is never returned, and never `Passed`.** One recovery model serves W11 and this workflow (R9, R15).

### W15. Scenario variants, compatibility and runtime premises
*Areas 3, 7, 9. Decisions E3, E9, E10. Principles 4, 7. Both surfaces. Foundational.*

- **Given** a scenario with alternative protocol-specific variants, executed against different Kafka compatibility targets.
- **Then** only an **unambiguous** applicable variant is selected; capability requirements derive from the **selected** variant; the result explains the selection (variant, verdicts, provenance).
- **Cases:** overlapping applicable variants: `Invalid`; no applicable variant: `Inapplicable`; unresolved compatibility: `Unsupported`; a runtime premise violated on the completed trace: `Invalid`.
- The same selection, reasoning and premise validation are available to a remote consumer (R18).

### W16. Overlapping rules and deterministic fault selection
*Areas 4, 5. Decisions P4, E4. Principles 5, 6. Advanced capability.*

- **Given** several rules matching one request at different phases and occurrence scopes.
- **Then** every qualifying match is observed, but only the fault action permitted by the selection contract executes; the trace names which rule executed and which did not. Typed selectors the backend cannot honour are refused **before traffic starts**. (Selection semantics are the ADR-0015 proposal pending acceptance.)

### W17. Topology administration and mutation results
*Areas 2, 4, 8. Decisions E11, E15. Principles 3, 8, 14. Advanced capability.*

- **Given** a cluster with active clients, the consumer creates and deletes topics, expands partitions, adds and removes brokers and changes partition leadership.
- **Then** mutations return **usable identities and effect evidence**; queries distinguish **intended** topology from **observed or authoritative** topology; invalid and concurrent modifications have defined outcomes. Some mutations are refused as unsupported (for example partition expansion, controller removal, restart), never simulated.

### W18. Synthetic versus broker-origin errors
*Areas 4, 5, 7. Decisions P2, P3. Principles 5, 7. Advanced capability.*

- Two runs yield the **same Kafka error code**: one by synthetic response injection, one by a broker-state mutation that makes the broker produce the error.
- **Then** the runs report **distinct mechanisms and evidence**, and an unavailable broker-state mutation can never be silently replaced by a synthetic error. (Future extension: response patching and connection faults after `ResponseWritten`, which have distinct interception and attribution guarantees.)

### W19. Request and connection attribution under ambiguity
*Areas 5. Decisions E5, P3. Principles 5. Foundational.*

- **Given** concurrent, byte-identical requests on different connections.
- **Then** the consumer correlates observations **where the backend has sufficient evidence**; where attribution is ambiguous the API says so explicitly and refuses request-specific conclusions that depend on it. This directly feeds W6 case 4 and the connection-identity work (#120).

### W20. Independently orchestrated SUT recovery
*Areas 1, 4, 5, 6, 7. Decisions P3, E4, E6. Principles 3, 5, 6, 15. Both surfaces, subject to their lifecycle models. Foundational. Design and acceptance intent: not a claim that any of it is implemented today.*

- **Given** a customer payment service that consumes payment requests with **manual offset commits and automatic commits disabled**, in a known consumer group, and a mock payment provider that records charges. The harness owns the service and the provider; KESTREL owns the Kafka session and the fault; the service has no KESTREL dependency and never touches the control plane.
- **And** KESTREL has armed a rule that **holds** the first matching `OffsetCommit` request of that group before it is applied; arming returns only once the rule is active.
- **When** the harness submits a payment and waits for KESTREL's confirmation that the commit is **held**, it crashes the service, and the held operation is discarded **without applying the offset**. The harness then restarts the service with the same group.
- **Then** the payment request is redelivered, the service processes it without a duplicate charge (the mock provider shows one charge), and then processes a further payment.
- **And** each claim is made only on the evidence that supports it:
  - *Fault evidence (KESTREL):* the matched `OffsetCommit` was held and discarded before application. This proves that **one request** was not applied, not that no other request advanced the group's offset.
  - *Broker-state evidence (KESTREL, only if offered and actually verified):* the group's committed offset did not advance, read through a backend witness or a Kafka `OffsetFetch` observation. A backend that offers neither leaves this claim unmade and refuses the witness with a typed answer; it is never inferred from the redelivery.
  - *Application evidence (customer):* the restarted service received the payment again and behaved correctly.
  W20 stays useful without broker-state evidence, but then claims only the fault and application evidence.
- **Capability contract:** the scenario requires a hold on `OffsetCommit` before application **and** a defined resolution of a hold whose client has gone (discarded, never applied). A backend that cannot guarantee both is refused at open or preflight (`Unsupported`), never run with weaker behaviour. A failed commit that the service could retry, or a hold that outlives the crashed connection and is applied later, is a different scenario and is not W20.
- **Ownership:** "charged exactly once" and "recovered and continued" are the customer's assertions over the provider and the service's telemetry; "the fault occurred" and "the offset was not committed" are KESTREL's, with evidence of the matching kind (see the assertion ownership table in `docs/ARCHITECTURE.md`).
- **Java, externally orchestrated:** `openCluster`, arm the rule through the handle, drive the service from the test, assert with ordinary test code, read observations from the handle (a live prefix: "never committed" is not concludable from an open handle). **Java, scenario runner:** the `WorkloadDriver` is the adapter that coordinates the service and returns `WorkloadObservations` (charges recorded); an `ApplicationAssertion` states "no duplicate charge". **Remote:** the first model only, through generated bindings; the second needs declarative assertions over reported observations (ADR-0017, not accepted).
- **Negative control:** with nothing armed the harness cannot wait for a hold that never occurs. It instead establishes that the commit was applied with a **verified committed offset** (a backend witness or an `OffsetFetch` observation); consumer progress is not evidence of a commit, since records can be processed without their offsets being committed. If neither is available the test does not claim the commit succeeded. The restarted service then receives only the next payment. A claim that redelivery *never* occurred needs a completed observation window, which an open handle does not give. **Failure cases:** the required capability is missing at open (typed refusal, nothing provisioned); the witness is not offered (typed refusal).

## 2. Coverage matrix

| Workflow | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | Failure | Concurrency |
|---|---|---|---|---|---|---|---|---|---|---|---|
| W1 baseline loss | x |  |  | x | x | x | x |  |  | x |  |
| W2 hold + coordinator | | x |  | x | x |  |  |  |  | x | x |
| W3 hold request | | | | x | x | x |  |  |  | x |  |
| W4 late subscriber | | | | | x |  |  |  |  |  |  |
| W5 loss | | | | | x |  |  | x |  | x |  |
| W6 negative claim | | | x | | x | |  |  |  | x |  |
| W7 unsupported | | | | | | | x | x |  | x |  |
| W8 cancel / deadline | x | | x | x | | | | x |  | x | x |
| W9 repeated runs | x | | x | x | | x | | |  |  | x |
| W10 clients | x | | | | | | | x |  | x | x |
| W11 lost ack | | | | x | | | | x | x | x | x |
| W12 vantage | | x | | | | | | | x |  |  |
| W13 version skew | | | | | | | | | x | x |  |
| W14 remote scenario | | | x | | | | | x | x | x |  |
| W15 variants | | | x | | | | x |  | x | x |  |
| W16 overlapping rules | | | | x | x | | | | | x |  |
| W17 topology admin | | x | | x | | | | x | | x | x |
| W18 synthetic vs broker | | | | x | x | | x | | | x |  |
| W19 attribution | | | | | x | | | | | x | x |
| W20 SUT recovery | x | | | x | x | x | x | | | x | |

## 3. Demands the workflows place on the API

These are **requirements on the design**, derived from the workflows. They are not proposals for signatures.

| ID | Demand | Seen in | Related decision |
|---|---|---|---|
| R1 | **Rule installation and lifetime** have stable identities and observable status. **Individual matches, applications and holds** have independently correlated state and evidence. The lifetime of a rule is never conflated with the lifetime of an effect it causes. (Whether these become separate Java types or remote resources is open.) | W1, W2, W8, W11 | E4 |
| R2 | A **bounded wait** for "event matching a filter, from a position" that succeeds when the event already occurred and returns a typed timeout | W1, W2, W4 | E5 |
| R3 | An explicit **release/cancel** of a hold with a determinable final state; a repeated or racing call receives the **already-established result**, not necessarily an error; defined behaviour when the client, request or session has gone | W2, W3, W8 | E4, E12 |
| R4 | **Witness requests** that say what kind of evidence they return and fail closed when unsupported | W1, W3, W6 | E6 |
| R5 | Capability **characteristics**, not just presence (for example same-connection blocking, non-blocking of unrelated requests) | W2, W3 | P6 |
| R6 | A way to read the **current topology** (coordinators, leaders, brokers) from the cluster | W2 | E11 |
| R7 | A trace that **declares its scope and completeness**; negative claims are answered or refused accordingly | W5, W6 | E5, principle 5 |
| R8 | **Typed command-level failures** distinct from terminal outcomes, preserved on both surfaces | W5, W7, W10, W11 | E9 |
| R9 | **Operation identity** for remote mutations: idempotency and a way to resolve ambiguous completion | W11 | E15 |
| R10 | **Ownership and rights** per resource, with authorised-but-different clients and refusal of the merely informed | W10 | E2 |
| R11 | Isolation has an explicit **scope and guarantee level**. A consumer requiring guaranteed isolation receives it or a refusal; best effort only when explicitly allowed | W9 | E7 |
| R12 | **Endpoints per vantage point**, and honest statement of exposure | W12 | E8 |
| R13 | Remote **unknown-value policy** and compatibility negotiation at connect | W13 | E10 |
| R14 | **Cleanup of resources owned by the terminated execution or session is observable**; shared backend processes are out of scope. Terminal resource records stay queryable for a stated period so cleanup can be verified | W8, W10 | principle 3 |
| R15 | **Equivalent domain outcomes and evidence when a remote execution's result is known**, plus an explicit **recovery protocol** for learning whether it is still running, completed, failed or **cannot be determined**. Loss of connectivity is not proof of failure; an indeterminate result is never a `ScenarioOutcome` | W14 | E1, E3, E15 |
| R16 | Each operation has a defined **linearisation point**; racing operations yield a determinable final state and unambiguous results for both callers, without requiring an error from the one that linearises second | W2, W8 | E12 |
| R17 | Distinguish a **successfully acknowledged command**, an **observed effect** and an **authoritative state witness**; each has its own evidence and temporal guarantees | W1, W3, W17 | E6 |
| R18 | **Variant selection, compatibility reasoning and runtime premise validation** are preserved consistently across Java and remote execution | W7, W14, W15 | E3, E10 |
| R19 | **Request, connection, rule and per-application correlation**, with explicit indeterminate attribution and deterministic rule-conflict semantics where supported | W6, W16, W19 | E5, P4 |

## 4. How these workflows will be used

1. Review: do the workflows capture what KESTREL consumers must be able to do? Add, remove or sharpen. Reviewers may also tag any workflow as *future* (beyond the first implementation slice) without removing it.
2. For each decision E1-E15, record which workflows constrain it and what the options are; resolve decisions by their fit to the workflows, not by preference.
3. Only then propose Java interfaces and the control API (A9), checking each against W1-W20 and listing compatibility consequences for existing public types.

Each workflow becomes, in its own slice, an **acceptance contract** (BDD, per AGENTS.md): written as a failing test against the intended public surface before the capability behind it is built.

## 5. Classification

| Workflows | Treatment |
|---|---|
| W1, W4-W11, W13, W15, W19, W20 | **Foundational contracts.** Must influence the initial architecture, even where their full capabilities are unavailable. Contracts specify supported, unsupported and indeterminate cases so incomplete backends stay honest. |
| W12, W14 | **Remote API architecture drivers.** Designed before #54 implementation; W14's execution and workload model especially. |
| W2, W3, W16, W17, W18 | **Advanced capability acceptance contracts.** Designed now, implemented incrementally as backend features become available. |

### 5.1 Coverage by issue and ADR

Where each workflow is tracked, the ADR that governs it and how far it exists. "Remote" means the ADR-0017 surface, which is not implemented for any workflow. ADR-0015 is Accepted; ADR-0016 and ADR-0017 were accepted as the foundation at the G2 review of 2026-11-19, and ADR-0017 accepted the whole Experimental remote surface on 2026-11-23 and its extensions on 2026-11-27; the tracking table below is the original plan, not the current status. Status was checked against the ADR index and the open issues when this table was written; the issues and the ADR index are authoritative. A tracking issue may cover only part of a workflow (for example #54 covers remote delivery, not every Java capability).

| Workflow | Tracking issues | Governing ADRs | Status |
|---|---|---|---|
| W1 lost acknowledgment | #7, #62 | 0011, 0013, 0015 | Java and kfake implemented (experimental); witness and remote planned |
| W2 hold response, then topology | #58, #57, #64 | 0015 | Planned |
| W3 hold request before apply | #125 | 0015 | Planned, with an open decision on connection loss |
| W4 late subscriber | #143 | 0006, 0014 | Replay exists at the port; handle await and remote planned |
| W5 observation loss | #54 | 0006 | Java verified; remote planned |
| W6 negative claim | #143, #120 | 0006, 0014 | Completed-trace rule exists; handle trace finisher and connection identity planned |
| W7 refusal at open | #54 | 0004, 0007, 0014 | Java implemented; remote planned |
| W8 termination and cleanup | #54, #68 | 0011, 0014 | Java implemented; execution cancel and remote planned |
| W9 repeated executions | #68, #93 | 0016 | Planned |
| W10 two clients, unauthorised caller, crash | #131, #54 | 0016, 0017 | Design proposed |
| W11 lost command acknowledgment | #130, #54 | 0017 | Design proposed, validated on a reference model |
| W12 Docker host and host-side client | #55, #54 | 0011, 0017 | Endpoints implemented; remote planned |
| W13 version skew | #54, #134 | 0010, 0017 | Backend wire negotiated; remote planned |
| W14 non-JVM scenario | #144, #54 | 0012, 0017 | Design not yet decided |
| W15 variants and premises | #33, #144 | 0007, 0012 | Java implemented; remote planned |
| W16 overlapping rules | #68 | 0015 | Planned |
| W17 topology administration | #90, #91, #57 | 0011, 0014 | Partly implemented (create, delete, add and remove broker); the rest planned |
| W18 synthetic versus broker errors | #56, #57 | 0015 | Planned |
| W19 attribution under ambiguity | #120 | 0006, 0013 | Fails closed today; connection identity planned |
| **W20 independently orchestrated SUT recovery** | #54 (acceptance), #143, #125 (depends on #68, #120), #62 (committed-offset witness; a typed `OffsetFetch` offset observation would need separate ownership if kept as an alternative, since ADR-0006 extracts only `OffsetFetch` error codes) | 0014, 0015, 0016, 0017 | **Required customer acceptance workflow**; planned, needs the #125 decision |

W10 and W11 are not deferred because the remote API does not exist yet: authorisation and retry ambiguity are foundational properties of a remotely accessible control service.

## 6. Not covered here (deliberately)

- Consumer-product-specific concepts (a trace adapter, product residue checks, container lifecycle): they stay in the consumer.
- Security of the remote API beyond W10 (transport protection, credentials): to be decided with E1 and E2.
- Fault families beyond the ADR-0015 baseline (TLS/SASL, protocol-version faults): they would reuse the same workflow shapes.
