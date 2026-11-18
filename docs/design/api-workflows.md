# KESTREL consumer workflows (A8)

**Status:** working draft for review (#54). Design only. These workflows are written in **consumer intent**: they use the *concepts* of `docs/design/api-audit-and-principles.md` (cluster, session, rule, position, trace, witness, outcome) and deliberately **do not fix any interface signature**. Each workflow is a test of the future API: "does the proposed surface express this naturally?" Anything a workflow cannot say with today's concepts is recorded as a **demand** (section 3), not answered here.

**Conventions**
- *Consumer* means either a JVM test author (Java surface) or a non-JVM test author (remote surface); a workflow states which it exercises. Unless stated, the scenario must be expressible on **both**, with the same observable semantics.
- Faults use the ADR-0015 vocabulary as a **provisional baseline** (pending acceptance): phases, `WithholdResponse`, `HoldRequest` (#125), mechanism versus error origin.
- "Capability" lines name what the workflow would need advertised; they are not claims that kfake provides it.
- Tags: **Areas** are the nine areas of the audit (1 lifecycle, 2 topology, 3 scenario, 4 fault control, 5 events/sync, 6 state, 7 capabilities, 8 errors/concurrency, 9 versioning/transport). **Decisions** are E1-E15 and P1-P6. **Principles** are 1-14.

## 1. Workflows

### W1. Lost acknowledgment of an applied Produce (the baseline)
*Areas 1, 4, 5, 6, 7. Decisions P3, E4, E5, E6. Principles 3, 5, 6. Both surfaces.*

- **Given** a one-broker cluster opened with explicit endpoints (bind and advertised host, base port) and a topic, and the consumer has been told the capabilities it got.
- **And** the consumer arms a rule for the first Produce on one partition, at the point after the effect is applied and before the response, that withholds the response forever and closes the connection; arming returns only once the rule is active, with a position from which its own arming can be replayed.
- **When** an unmodified idempotent client produces one record, retries after the connection loss, then produces another.
- **Then** the consumer can wait for "the fault fired" from that position (the wait would succeed even if it fired before the call), within a bound, and learns a typed result either way.
- **And** the trace shows, for the lost request: observed, matched, applied, no response written, connection closed by the fault; the retry carries the same producer identity and base sequence.
- **And** the consumer can prove the record was applied exactly once with **evidence of the right kind** (a state witness of the log; an offset observation from a Kafka client is accepted but labelled as weaker), and is told which kind it got.
- **Negative control:** with nothing armed, the wait times out (typed) and no retry occurs.
- **Failure cases:** the required capability is missing at open (typed `Unsupported`, nothing provisioned); the witness is not offered (a typed refusal, never an inferred answer).

### W2. Multi-broker coordinator change with a held response
*Areas 2, 4, 5. Decisions P6, E4, E5, E11, E12. Principles 6, 9. Both surfaces.*

- **Given** a three-broker cluster, a consumer group with one member, and a rule that holds the **third** `OffsetCommit` response (response-phase hold, released on a signal the consumer controls).
- **When** the consumer triggers a coordinator change, then waits until the rule reports "held", observes the change event, and releases the hold.
- **Then** both the hold and the coordinator change are observable in a defined order relative to each other, the release is acknowledged, and the group's resulting committed offset can be verified by a witness.
- **Failure and concurrency cases:** (a) release called twice; (b) release called while the client has already disconnected; (c) the session closes while the response is held; (d) a second request on the **same connection** is blocked behind the held response and the consumer is told this limit up front (capability characteristic), not by a mysterious timeout.
- **Demand:** the consumer must learn from the cluster, not by guessing, who the coordinator is now (E11).

### W3. Hold a request before apply
*Areas 4, 5. Decisions P6, E4. Principles 6, 9.*

- Same shape as W2 but with `HoldRequest`: the broker has not acted, so a state witness taken during the hold shows the old state and one taken after release shows the new.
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

### W6. A negative assertion over an incomplete history
*Areas 5, 3. Decisions E5, E6. Principles 5.*

- **When** a consumer asks "no response was ever written for this request" against a live prefix, and again against a completed trace, and again against a trace whose retention evicted the start.
- **Then** the answers are respectively: undecided; decided, **within the observation scope and coverage the trace declares**; and refused. The consumer can ask what the scope is.

### W7. Unsupported at open
*Areas 7, 8. Decisions E9. Principles 4, 7.*

- **When** a consumer opens a cluster requiring a capability the backend lacks, and again one requiring a Kafka compatibility the target cannot meet.
- **Then** the results are typed and distinct (`Unsupported` with the missing ids; `Inapplicable` with evidence), nothing is provisioned, and neither is reported as a pass or an infrastructure error.
- **Cross-check:** an unsupported *platform* or a missing sidecar is an infrastructure error, never an `Unsupported`.

### W8. Cancellation, deadline and automatic restoration
*Areas 1, 3, 4, 8. Decisions E4, E12. Principles 3, 9.*

- **Given** an armed rule and a held response, and a workload running.
- **When** the scenario is cancelled, or its deadline passes, or the consumer's process dies.
- **Then** each case ends with a defined outcome, the hold is released or discarded, the rule is removed, and no session, listener or process remains, **verified by the consumer** (not just claimed).
- **Concurrency case:** cancellation and a hold release race. The API states which wins, and the loser receives a typed result.

### W9. Repeated executions against a persistent cluster
*Areas 1, 3, 4, 6. Decisions E7. Principles 3, 13.*

- **Intent (not a mechanism):** scenario *N+1* must not be affected by faults, topics, rules, positions or state left by scenario *N*, and its trace must start clean.
- **When** the consumer runs many scenarios in sequence on one long-lived process, and again in parallel.
- **Then** the consumer states the isolation it needs once and the API tells it whether it is **guaranteed**, **best effort** or **unsupported**. This workflow is the test for choosing between a new session per scenario, an explicit reset, or a reusable cluster; it must not assume a `reset()` exists.

### W10. Two authorised clients, and an unauthorised caller
*Areas 1, 8. Decisions E2, E15. Principles 3, 8.*

- **Given** a session owned by a test process and a second authorised client (for example a monitoring client).
- **When** both observe and one arms a rule; then a process that merely **knows the session id** tries to arm and close.
- **Then** the authorised clients have defined, different rights; the unauthorised caller is refused with a typed error; and the owner's crash releases what is owned by it and only that.
- **Note:** the first and second are concurrent authorised clients; the third is a distinct behavioural requirement.

### W11. A command that succeeds but whose acknowledgment is lost
*Areas 4, 8, 9. Decisions E15. Principles 8, 14. Remote surface.*

- **When** a client arms a rule, the server installs it, and the acknowledgment never reaches the client; the client reconnects.
- **Then** the client can learn, without installing a second copy, whether its rule exists, and the answer is unambiguous. The same holds for a mutation (add a broker) and for a close.
- **Failure case:** the server was restarted in between; the client gets a typed "session unknown or ended", not silence.

### W12. Docker-hosted plus host-side client
*Areas 2, 9. Decisions E8. Principles 8, 11.*

- **Given** a data plane that must be reachable from a container network and from the host.
- **Then** the consumer is told **which address works from which vantage point**, not one address that works from one of them; and told that a wildcard bind is wider than the container network.

### W13. Version skew
*Areas 9. Decisions E10, E14. Principles 10.*

- **When** a remote client built for an older API version talks to a newer host that emits an event or action it does not know.
- **Then** the client's behaviour is specified: it preserves what it does not understand, fails the specific subscription, or the host refuses the older client at connect; absent stays absent, and no unknown value is silently treated as a default.

### W14. Scenario run from a non-JVM consumer
*Areas 3, 8, 9. Decisions E1, E3, E9. Principles 1, 4.*

- **When** a non-JVM consumer asks for a scenario to be executed (by definition or by reference) with a workload it supplies, and receives progress.
- **Then** it receives the **same typed outcome and evidence** a JVM consumer would, including variant selection and which premises were checked; a lost host connection mid-run yields a typed outcome, never a hang or a pass.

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

## 3. Demands the workflows place on the API

These are **requirements on the design**, derived from the workflows. They are not proposals for signatures.

| ID | Demand | Seen in | Related decision |
|---|---|---|---|
| R1 | Arming returns a position and a stable rule identity; a rule can be asked for its **status** (armed, matched, held, released, restored, failed) with evidence | W1, W2, W8, W11 | E4 |
| R2 | A **bounded wait** for "event matching a filter, from a position" that succeeds when the event already occurred and returns a typed timeout | W1, W2, W4 | E5 |
| R3 | An explicit **release/cancel** of a hold, idempotent, with defined behaviour when the client, request or session has gone | W2, W3, W8 | E4, E12 |
| R4 | **Witness requests** that say what kind of evidence they return and fail closed when unsupported | W1, W3, W6 | E6 |
| R5 | Capability **characteristics**, not just presence (for example same-connection blocking, non-blocking of unrelated requests) | W2, W3 | P6 |
| R6 | A way to read the **current topology** (coordinators, leaders, brokers) from the cluster | W2 | E11 |
| R7 | A trace that **declares its scope and completeness**; negative claims are answered or refused accordingly | W5, W6 | E5, principle 5 |
| R8 | **Typed command-level failures** distinct from terminal outcomes, preserved on both surfaces | W5, W7, W10, W11 | E9 |
| R9 | **Operation identity** for remote mutations: idempotency and a way to resolve ambiguous completion | W11 | E15 |
| R10 | **Ownership and rights** per resource, with authorised-but-different clients and refusal of the merely informed | W10 | E2 |
| R11 | A statement of **isolation and repeatability** a consumer can request and be told is guaranteed, best effort or unsupported | W9 | E7 |
| R12 | **Endpoints per vantage point**, and honest statement of exposure | W12 | E8 |
| R13 | Remote **unknown-value policy** and compatibility negotiation at connect | W13 | E10 |
| R14 | **Cleanup is observable**: the consumer can verify no session, listener, hold or process remains | W8, W10 | principle 3 |
| R15 | A remote execution of a scenario yields the same **typed outcome and evidence** as a Java one; connection loss mid-run is a typed outcome | W14 | E1, E3 |
| R16 | Linearisation of racing operations is **documented** and loser results are typed | W2, W8 | E12 |

## 4. How these workflows will be used

1. Review: do the workflows capture what KESTREL consumers must be able to do? Add, remove or sharpen. Reviewers may also tag any workflow as *future* (beyond the first implementation slice) without removing it.
2. For each decision E1-E15, record which workflows constrain it and what the options are; resolve decisions by their fit to the workflows, not by preference.
3. Only then propose Java interfaces and the control API (A9), checking each against W1-W14 and listing compatibility consequences for existing public types.

Each workflow becomes, in its own slice, an **acceptance contract** (BDD, per AGENTS.md): written as a failing test against the intended public surface before the capability behind it is built.

## 5. Not covered here (deliberately)

- ORKA-specific concepts (trace adapter, BoundaryResidue, Docker lifecycle): they stay in ORKA.
- Security of the remote API beyond W10 (transport protection, credentials): to be decided with E1 and E2.
- Fault families beyond the ADR-0015 baseline (TLS/SASL, protocol-version faults): they would reuse the same workflow shapes.
