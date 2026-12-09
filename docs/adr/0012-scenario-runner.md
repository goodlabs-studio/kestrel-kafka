# ADR-0012: The scenario runner

**Status:** Accepted (#37); the #316 alpha.3 review (2026-12-01) accepts the observation, actor ownership, explicit workload, checkpoint, deadline, progress, cleanup and composition refinements below. It builds on ADR-0004 (capabilities and the no-silent-pass rule), ADR-0005 (occurrence counting) and ADR-0006 (observation), and uses the ports of ADR-0003.

**Implementation:** Verified for the supported runner contracts; the refinements below are accepted and implemented. The owner reported the nine-stage acceptance campaign passing at `e6e11337`. `StepScenarioRunner` runs scenarios end to end on the in-memory double and on the sidecar (`StepScenarioRunnerTest`, `FirstVerticalSliceTest`) with the faults, premises, evidence and completeness rules below. The #133 amendment (the `Witness` step, the evidence record, `EvidenceAssertion`, the failure mapping, close-before-drain; B4, #62, #69) is pinned by `WitnessRunnerTest` and `StateWitnessScenarioTest` on the real sidecar with an unmodified Kafka producer. Also verified: holds (`ReleaseHold`, the unresolved-hold judgement, `HoldLifecycleTest`), the fault lifecycle of #68 (`FaultLifecycleRunnerTest`), composition (S9: `CompositionTest`, `CompositionRunnerTest`), the oracles and the evidence summary and export (S8b: `StateOraclesTest`, `CountOracleTest`, `EvidenceExportTest`, `EvidenceRunnerTest`) and the aggregation of outcomes (`OutcomeAggregationTest`). Remote scenario execution is the `Scenarios` service of ADR-0017: it decodes a portable definition into these same steps and assertions and runs them through this runner, with an external workload that signals through `ExternalSignals` and a workload report for the client-reported oracles; it adds no runner semantics. The shared Java catalogue and externally authored portable definitions use this same runner (ADR-0017). A YAML adapter and a CLI are not implemented.

> **See the [amendment of #133](#amendment-133-accepted-g-b4-2026-11-19)** (accepted at the G-B4 review of 2026-11-19) in this ADR: a witness step and evidence record taken while the session is open, assertions evaluated after closure and drain, close-before-drain unchanged. Implemented by B4 (#62).

## Context

`ScenarioExecutionService` settled compatibility and capabilities and owned the session lifecycle, but handed execution to a `ScenarioRunner` that did not exist. Until a runner exists nothing proves that a step, a wait and an assertion work together, or that a run can end in each outcome without ever turning a non-pass into a pass. This ADR records how `StepScenarioRunner` executes a resolved scenario and what each decision protects.

## Decision

### Steps

Sequential steps run in declaration order on their executing actor; parallel branches execute as separate actors (see Composition below).

- **`Inject`** arms the rule and continues only once the backend acknowledges it. An acknowledgment for a different rule is an `InfrastructureError`. The shared causal validator refuses arming after possible workload startup unless an explicit cooperative checkpoint has established a pause: different request selectors alone do not prove traffic independence.
- **`Mutate`** applies the mutation through the mutation port and continues once it is applied.
- **`PrepareObservation(id, selector)`** arms a named observation-only rule (`RuleAction.Observe`, ADR-0005, ADR-0006) before workload startup or inside an established cooperative checkpoint. The acknowledgment must identify the rule and carry a replay cursor, or the result is `InfrastructureError`.
- **`AwaitObservation(id)`** waits for that preparation’s `RuleMatched` at or after its acknowledged cursor. The engine does not count occurrences, hold requests, rearm, consume the match or disarm at the await. An earlier match satisfies a later await, including repeated awaits. Every path to an await must certainly have prepared that id.

**Prepared observation contract:** `PrepareObservation` and `AwaitObservation` replace the former `WaitFor` operation in Java and the remote definition; there is no legacy execution path. Preparation is acknowledged before progress; awaits use retained evidence and are repeatable. Preparation inside a repetition, duplicate rule ids and unordered dependencies are invalid. Arming during the active workload lifecycle requires an established cooperative checkpoint. A prepared observation is not an injected acting fault and does not require `FaultApplied` in the final trace. Unused preparations are restored as well.

### Faults armed by the run are restored, and judged

The runner records every rule it arms (the scenario's `Inject` rules and its `PrepareObservation` rules) and **restores them on normal and exceptional exits** (#68), subject to the actor-termination safety boundary below: after the workload on the normal path, while the session is still open; on a failed step (a partial injection), a deadline or a cancellation, in last-armed-first order. The disarms run on a thread of their own and the run waits at most `cleanupTimeout` (default 5 seconds) for them, because the thread of a cancelled run is interrupted, which would fail a blocking port call at once, and a backend call that never returns must not hold the run for ever. The caller's interrupt is left as it was. A restore failure never masks the original failure: if the run ended by a thrown exception it is attached as suppressed, and if it ended with an outcome it is appended to that outcome's detail. A run that would otherwise have passed or failed on its assertions but whose rules could not be restored is an `InfrastructureError`: nothing is left armed silently.

On the complete trace, before the assertions, the runner checks what became of each rule the scenario injected. The mapping is recorded in ADR-0004 (the outcomes of a fault the scenario arms): a rule that matched without a recorded `FaultApplied` is an `InfrastructureError`; a premise that was violated is `Invalid` (as before); a rule that never matched, or that matched only where another acting rule executed, is `Invalid`; only then are the assertions evaluated, and failed recovery assertions are `Failed`. A lost, gapped or incomplete trace is an `InfrastructureError` before any of these, and the deadline and cancellation precedence is unchanged.

<a id="structured-actor-ownership-proposed-contract"></a>

### Structured actor ownership

The runner owns one work scope (workload and all nested parallel descendants) and a separate restoration scope. Register a whole launch batch before launching any actor; sealing a scope excludes later launches. `AwaitWorkload` establishes the report and joins its actor before returning. Root cancellation seals the work scope immediately, and a consumed interrupt does not authorize further scenario steps. On normal exit or failure, cancel and join all surviving work actors before restoring rules; there is one real watchdog for that join, independent of logical time. If any work actor survives, report `InfrastructureError` with its identity and the original outcome, withhold rule restoration, and allow the session owner to attempt closure. Do not claim that arbitrary Java code or an external application was reclaimed.

Restoration retains its own logical cleanup budget and remains reverse-arming-order on a separate actor. A timed-out restoration seals its scope and interrupts the actor; an already admitted backend call may still return, but no subsequent disarm is authorized. Join that scope under a real watchdog before the run returns. An unanswered cleanup call or a surviving actor is `InfrastructureError`, even after a scenario deadline or caller cancellation: retain the original outcome and assertion facts as diagnostics, not a behavioural verdict. A thrown exception remains primary with cleanup problems suppressed. An answered restoration error follows the existing diagnostic/aggregation contract. No backend protocol or consumer wire changes are required.

This ownership contract covers engine-created actors, not arbitrary threads created inside caller code, backend delivery actors, the host registry's owned subprocesses, or distributed traffic quiescence. An in-flight foreign operation that ignores cancellation can still race the owner's subsequent attempt to close the session; process isolation or stronger port contracts are needed for guaranteed reclamation. The internal readiness seam coordinates engine-owned waits and logical clock advancement in controlled runs. Physical termination and foreign synchronization remain separate boundaries; see [deterministic tests](../development/test-determinism.md).

### One trace per run, from the first event

The runner subscribes to the session's events before it arms anything, from sequence 1, and every wait and every assertion reads that one trace. A match therefore cannot be missed whatever the cursor, and a wait and an assertion cannot disagree about what happened. The runner also checks the sequence itself: a gap is a failure even though the port promises none, because a verdict must not rest on an unchecked promise.

### The workload, and when it starts

The workload is a `WorkloadDriver` supplied by the caller (a port, `port.out`). It is a caller-supplied integration adapter, not necessarily the application under test itself: it may drive an in-process Kafka client, or coordinate an external system that the caller's harness manages, and KESTREL implements no SUT-specific lifecycle or assertion either way. A test that runs its own system under test, stimuli and assertions without KESTREL running steps uses the cluster handle instead ([ADR-0014](0014-cluster-handle.md)); both modes are supported. The driver is given the bootstrap endpoints, drives ordinary Kafka client traffic, and returns what it observed as `WorkloadObservations`, which the scenario's `ApplicationAssertion`s read. The core knows nothing about the application; protocol assertions need none.

**Explicit workload lifecycle contract:** A supplied workload requires exactly one `StartWorkload` and one causally subsequent `AwaitWorkload` on mandatory paths; a workload-free scenario has neither. Only `StartWorkload` invokes the driver. `AwaitWorkload` waits for its non-null report within the run deadline, and subsequent steps may read state at that explicit boundary. Neither step may occur inside a repetition or conditional. Parallel markers require causal ordering with other non-commuting effects. `AwaitSignal` may occur before activation and never starts traffic. `AwaitObservation` and `ReleaseHold` require a causal predecessor `StartWorkload`. Rules for initial traffic must be armed before activation; see cooperative workload checkpoints for later arming. Deferred `AFTER_WORKLOAD` witnesses retain their existing end-of-steps semantics; ordinary `WHEN_REACHED` witnesses following `AwaitWorkload` provide an explicit boundary.

A rule counts occurrences from the moment it is armed (ADR-0005). Prepare all observation selectors before starting traffic; await their named matches later in any causally valid order. The backend, not the runner, determines each occurrence.

The workload's declared `ClientProfile` (ADR-0007) now has a home: the runner checks it against the profile the scenario's compatibility was settled with, and a mismatch is `Invalid`, because a requirement settled against one client says nothing about another. The profile is still a claim and not evidence.

<a id="cooperative-workload-checkpoints-proposed-contract"></a>

### Cooperative workload checkpoints

See [cooperative workload phases](../design/cooperative-workload-phases.md) for the shared Java/remote contract, positive and negative behaviours, and limits. `AwaitWorkloadCheckpoint(name)` waits for a run-owned checkpoint arrival; `ResumeWorkload(name)` grants permission only after all intervening steps finish. Pairs are unique, mandatory and top-level; while paused, faults and observations can be armed and existing state operations executed. No traffic-dependent wait or hold release may occur while paused. `WorkloadDriver.Cooperative` exposes the selected run's checkpoint names and a blocking checkpoint arrival. Noncooperative drivers cannot execute such definitions. Premature return, a wrong actor/name/order or duplicate arrival cannot yield a pass; a missing arrival expires at the run deadline, and failed or cancelled interventions do not grant permission. The caller must actually quiesce all traffic, including background actors: this synchronization claim is not backend evidence. All actual effects must still be verified by the normal trace and assertions. This does not replace deterministic scheduling, resource ownership or external-client cooperation requirements.

### A trace is complete only when the backend says so

Assertions are evaluated on a trace whose completeness is known. The observation port has one way to say a subscriber has everything: it completes after the session closed and every recorded event was delivered (ADR-0006). A subscription that is merely quiet proves nothing, because delivery lags the workload, most of all behind a control protocol.

So when the steps and the workload are done the runner **closes the session** and waits for the subscription to complete, up to a drain timeout. Closing it again, which the service does, is a no-op, and the session is not usable afterwards. A failure of the subscription, whether `ObservationLost` or a gap, or no completion within the timeout, is an `InfrastructureError`: an event that was lost is never read as an event that did not happen. State witnesses are taken while the session is open; assertions use their recorded answers after closure and drain (see the accepted #133 amendment).

### Outcomes

Every way a run ends is a distinct outcome, and nothing but an assertion verdict reached on a complete trace is `Passed`.

| Situation | Outcome |
|---|---|
| every assertion held on a complete trace | `Passed` |
| an assertion did not hold | `Failed(ASSERTION_FAILED)`, with every result |
| the deadline passed (steps, workload, evaluating the assertions) | `Failed(DEADLINE_EXCEEDED)`; with no results when it passed before the trace was complete, and with the results when it passed during evaluation |
| the run's thread was interrupted, including while an assertion ran | `Cancelled`, and the interrupt stays set |
| observation lost, a gap, no completion, a workload that threw or returned no observations, a backend contract violation | `InfrastructureError` |
| no assertions; a violated runtime premise (decided before any assertion); duplicate rule ids; an application assertion with no workload; an `AwaitObservation` with no workload to satisfy it; a workload whose client is not the settled one; an assertion that throws or returns nothing; a session with assertions but no observation | `Invalid` |

A scenario that asserts nothing proves nothing, so it cannot pass. An `AwaitObservation` with no workload could never be satisfied, so it is `Invalid` at once instead of a wait for the deadline. The runner never returns `Unsupported` or `Inapplicable`; both are settled first, and the service reports either from a runner as an `InfrastructureError` (ADR-0004). A `BackendError` thrown by a port keeps its kind through the service, subject to the cleanup-diagnostics contract below.

**The deadline and cancellation are enforced at operation boundaries.** Both are checked while waiting and after every step, after the trace completes and after the assertions are evaluated, so a run that took longer than its deadline, or whose thread was interrupted, never passes, whichever operation consumed the time or swallowed the interrupt. The interrupt is checked without clearing it. When several apply the precedence is: cancelled, then deadline exceeded, then the assertions' verdict; so a slow assertion's `Invalid` is reported as the deadline failure, which fails the build either way. A port call that blocks forever (`arm`, `execute`, `close`) cannot be bounded by looking at the clock afterwards, and the runner does not interrupt it; bounding a hung backend call is the adapter's job (its own timeouts, `BackendError.Timeout`).

**Definition-stage `Invalid` first, and diagnostics on a non-verdict (DEC-D16, M-D3; additive).** What is wrong with the definition itself (no assertions, duplicate rule ids, an await without definite preparation, a release of a non-hold, a rule armed during active traffic outside a cooperative checkpoint, a witness taken twice, an assertion that needs a workload when there is none, a client profile that is not the workload's) is decided by `ScenarioRunner.validate` before any backend is asked, so it takes precedence over `Inapplicable` and `Unsupported`, and no session is provisioned for it. `Cancelled` and `InfrastructureError` carry an `assertions` list that is a diagnostic only, never a verdict: a conclusive failure followed by cancellation stays `Cancelled` and keeps the failed assertion, and when every assertion held but the backend refused to take a rule away, the run still completes its trace, judges it, and ends `InfrastructureError` keeping the asserted facts (a cleanup call that never returns is still an immediate `InfrastructureError`). One table-driven test, `OutcomeAggregationTest`, pins the aggregation rows of the baseline.

**A workload that returns no observations is a contract violation** (`InfrastructureError`), so an assertion is never left to decide whether missing evidence is acceptable. Fault and prepared observation ids share one namespace; each id is armed at most once. The former generated `kestrel-wait-` prefix is no longer reserved.

**Cancellation is cooperative and run-owned.** See [structured actor ownership](#structured-actor-ownership-proposed-contract). Workload and parallel descendants are registered before launch; cancellation seals the work scope and interrupts its actors. The runner checks termination before restoring rules. Foreign Java code that ignores cancellation cannot be forcibly stopped safely; incomplete termination is an infrastructure error, not a behavioural verdict.

<a id="deadline-and-progress-commit-proposed-contract"></a>

### Deadline and progress commit

The scenario deadline is exclusive: completing an operation or evaluating evidence at or after the absolute deadline cannot yield a behavioural pass. A pending wait checks expiry before accepting its ready value. Already established infrastructure failure and cancellation are not converted into behavioural success. This is a Java-owned semantic change shared by the remote engine, not a wire format change.

A deferred `AFTER_WORKLOAD` witness is registered at its step but remains `RUNNING` until the actual backend state read at the end of the steps. Deferred reads run in structural declaration order, not concurrent registration order. A failure of the read or deadline is recorded on the witness step; an abandoned pending read is cancelled at terminal freeze. Parent composition steps still represent completion of their own branch/control work, not completion of the later deferred read.

`StepProgress` records status changes in commit order and freezes declarations, statuses and evidence on finish, including early refusal and exceptional exit. Concurrent or reentrant listeners are notified in commit order outside the state lock. Listeners may lag the authoritative journal; a runtime exception in a listener is logged and does not alter scenario evidence. The host drains the authoritative journal before publishing its terminal event (ADR-0017), so notification delays cannot publish step transitions after termination. The Java consumer and remote schemas are otherwise unchanged.

<a id="cleanup-diagnostics-at-the-execution-boundary-proposed-clarification"></a>

### Cleanup diagnostics at the execution boundary

The direct runner retains the original typed exception with restoration failures suppressed. When the execution service classifies a typed backend exception carrying suppressed cleanup failures, it reports `InfrastructureError` with original and suppressed diagnostic details, rather than a skippable cancellation/refusal. This does not replace the other outcome/restoration rules.

### What is deliberately not here

- **A separate premise trace.** Runtime premises (ADR-0007) are checked by the runner itself (#34), on the run's own complete trace, after the completeness proof and before any assertion: a violated premise is `Invalid`, and a lost, gapped or incomplete trace is an `InfrastructureError` before any premise is read. The run's window is the one private session from sequence 1 to its completion; attribution to the workload is by session ownership, since events carry no client identity. `ScenarioRunner.verifiesPremises()` lets the service refuse a scenario with premises for a runner that does not do this.
- A scenario catalog, YAML or a CLI: future capabilities, not built (the composition below is in the engine; the JUnit adapter exists, ADR-0008).
- Evaluating assertions while the run is in progress. They are decided once, at the end, on the complete trace.

## Alternatives considered

- **Evaluate on what has arrived once the workload returns.** Simple, and wrong: the trace is a prefix, so an assertion about absence passes on events that have not arrived. This is the silent pass the whole design exists to prevent.
- **Ask the backend for its latest sequence and read up to it.** Needs a new port operation, a protocol change and Go work; closing the session already gives a proof the contract defines.
- **Start the workload at the beginning of the run.** Traffic could then precede an `Inject`, which would make a scenario's order meaningless.
- **Implicit workload activation on arming or waiting.** This couples traffic to unrelated steps and cannot express a reliable preparation boundary. The explicit workload lifecycle separates activation, preparation, observation and completion.

## Consequences

- A fault, an observation wait and assertions run end to end against the in-memory double and against the production sidecar, with an unmodified Kafka client as the workload.
- The session is closed by the runner, so a runner that needs the cluster after the assertions would need a different completeness proof.
- An interrupted run leaves the interrupt set; a caller that interrupts a run must expect to see it.
- The kfake backend tests grew a scenario test; the application tests grew a scripted cluster that matches rules, delivers late and from another thread, and can lose events, skip a sequence number or never complete, so each rule above is shown to bite.

## Open questions

- Performance and resource bounds of the trace: `AwaitObservation` rescans the delivered events when it wakes, and the trace keeps every delivered event regardless of the backend's retention. Large workloads need incremental rule-match indexing and a configurable trace-size limit with an explicit failure outcome.
- Client or connection identity on `RequestObserved`, so a premise can be attributed to the workload rather than to the session. The producer identity of #61 (ADR-0006) narrows this for a Produce, since it names the producer, but a premise is still attributed to the workload by session ownership: connection identity (#120, ADR-0006) names a connection, which is not a client, so it does not change that.
- (Answered by the #133 amendment: the runner takes witnesses during the steps and does not keep the session open for assertions.)

## Amendment (#133, accepted, G-B4 2026-11-19)

> **Accepted at the G-B4 review of 2026-11-19.** The runner obtains **witnesses while the session is open during execution**; assertions evaluate them **after session closure and trace drain** (close-before-drain is unchanged); a frontier is **backend-supplied and optional**, and an absent frontier cannot establish event ordering; consistency guarantees are **explicit, capability-qualified and verifiable**, and a backend refuses guarantees it cannot substantiate; unsupported, unavailable or absent evidence never becomes a pass. [ADR-0015](0015-fault-model.md) and [ADR-0016](0016-resource-model.md) (foundation) are Accepted. Remote scenario execution is decided by ADR-0017. Owner: #133 (part of #54); the state model is owned by #62 and implemented by B4 (see the implemented vocabulary in [ADR-0006 section 7](0006-observation-contract.md)).
>
> **"As of the frontier" is conditional.** An assertion may speak about state *as of a frontier* only when the witness actually supplied a frontier **and** a guarantee strong enough to order the witness against the trace (`ATOMIC_AT_FRONTIER`, or `AT_LEAST_FRONTIER` for a claim that tolerates later events). A witness with no frontier, or whose guarantee is `UNORDERED`, is evidence of state at some unstated time during the run: it may support a claim that does not depend on order (for example, a final count after a quiesced workload), and never a claim placed against an event.

### What stays unchanged

- **Close-before-drain is preserved exactly.** The runner closes the session when the steps and the workload are done, waits for the subscription to complete, and only then evaluates assertions on the complete trace. A session is **not** kept open for assertions, and no assertion reads cluster state: assertions read the witness records the steps took. The open question "whether a run should be able to keep the cluster open for state assertions" is answered **no** for the scenario runner (witnesses are taken during the steps).
- The outcome table, the precedence (cancelled, then deadline, then verdict), the one-trace-from-sequence-1 rule, the premise checks, the reserved `kestrel-wait-` prefix, the workload start rule, and `Unsupported`/`Inapplicable` never coming from a runner.
- A step never runs after the session is closed, and no step runs while an assertion is evaluated.

### 1. A witness step and an evidence record

A new step kind, **`Witness`**, joins `Inject`, `Mutate`, `PrepareObservation` and `AwaitObservation`. It runs in order on the scenario's thread **while the session is open** (during the steps, never after the runner closes the session), asks the session's state port for one typed witness (the query vocabulary is #62's), and stores the answer in the run as an **evidence record**.

- **The record is run-owned evidence, not a backend event.** It carries what was asked, the backend's answer or typed refusal, the **provenance** (backend and mechanism), the **event frontier** the backend supplied (a sequence number in the backend's own sequence space) and an explicit **consistency and ordering guarantee** (the small stated set in the amendment of [ADR-0006](0006-observation-contract.md#amendment-133-accepted-g-b4-2026-11-19)). The runner places it against the trace by that frontier. It does not mint a frontier of its own from "the last event I happened to have delivered", because that would claim an ordering the backend did not give.
- **Assertions read the record only after the trace is complete**, exactly as they read events. A state witness is therefore a *snapshot taken during the steps*, evaluated after the drain. It states a state **as of its frontier** and says nothing about the state at close or afterwards. A scenario that needs state "at the end" takes a witness as its last step, before the session closes, and its assertion says "as of that frontier".
- **Unsupported fails closed.** A witness a session does not advertise throws `BackendError.CapabilityMissing` from the port, and is detected at preflight because the step derives a required capability (ADR-0004: `Scenario.requiredCapabilities()` would include the witness kind and the consistency asked for). After negotiation succeeded, a `CapabilityMissing` is an `InfrastructureError`, as today. A witness is never inferred from events, from a Kafka `ListOffsets` or `OffsetFetch` observation, or from workload progress, and a refused witness is never a pass.
- **Failure mapping (pinned by tests, `WitnessRunnerTest`).** The evidence assertion declares the witnesses it reads (name, kind, weakest ordering), and the runner checks them on the complete run before any assertion can pass: a witness the backend answers as `unavailable` is an `InfrastructureError` (the state could not be established); one it answers `unsupported`, one no step took, one of another kind, and one whose ordering is weaker than the assertion needs (including every witness without a frontier, when the assertion needs an ordering) are `Invalid`; an assertion that cannot decide throws `AssertionEvidenceException`, which is `Invalid`; a backend that answers another question than the step asked, or a weaker guarantee than it required, is an `InfrastructureError`; two steps with one name, or an assertion over the workload in a run without one, are `Invalid`. A scenario that needs a witness the backend does not advertise is `Unsupported(PREFLIGHT)`, derived from the step and from the assertion's declared witnesses, so an oracle cannot be run against a backend that cannot feed it. None of these is a pass.
- **Not part of completeness.** A witness does not count toward proving a trace complete, and a trace's completeness never depends on one.

#### How state is read given close-before-drain

Three ways were considered. The proposal takes the first and leaves the others to later decisions.

1. **Read during the steps, record, assert after the drain (taken).** It uses the open session, adds no ordering the backend does not state, and leaves ADR-0012's sequencing verbatim.
2. **Read through the cluster handle** ([ADR-0014](0014-cluster-handle.md)) in a test that orchestrates its own system. This needs no runner change: the handle keeps the session open and a caller reads a witness with ordinary test code. It is the other mode, not the scenario runner's, and what it reads carries the same provenance and frontier.
3. **Keep the session open until the assertions finish (not taken).** It changes a verified decision, weakens "assertions run on a trace the backend completed", and invites state changing under an assertion. If it is ever wanted it needs a different completeness proof and its own amendment.

### 2. Host-evaluated declarative assertions over provenance-labelled observations

A portable assertion subset may be evaluated **by the host** over the trace, the witness records and **client-reported observations**, with the same completeness rule and precedence as today's assertions. The boundary this proposal draws:

- A client-reported observation is **application evidence**. It keeps the label `client-reported` and is never presented as a broker witness or as a trace event. A declarative assertion names which kind of evidence it reads (see the table in the ADR-0006 amendment).
- `ApplicationAssertion` over `WorkloadObservations` stays Java-only and does not serialise; the declarative subset is separate and smaller.
- A missing report, an explicit completion with observations missing, a consumer disconnect and an indeterminate host failure map onto the precedence as ADR-0017 decides for runs (the workload report, `SignalWorkload`, the run outcomes).

**Remote workload coordination is decided by [ADR-0017](0017-remote-control-api.md)**: the signals, who receives them (the harness, which manages the system under test), the remote scenario definition and the portable assertion vocabulary, implemented as the portable assertions of its `Scenarios` service over the same runner. This amendment fixes only that host-evaluated assertions keep close-before-drain, the precedence and the provenance labels.

### Owner issues and the contract that would prove it

| Part | Owner | Proven by |
|---|---|---|
| `Witness` step, evidence record, capability derivation | #133 (drafting), #62 (state model, witness kinds) | A `StepScenarioRunnerTest` case on the scripted cluster: a witness step during the steps is recorded with its frontier; no state call is observed after `close()`; an unsupported witness is refused at preflight; a witness refused after negotiation is an `InfrastructureError`; an assertion never passes on a record the backend did not give. Plus the `state.inspection` capability contracts of #62 in `backend-contract`. |
| Close-before-drain unchanged | #133 | The existing `StepScenarioRunnerTest` cases stay green unchanged, plus one that fails if a state call is made after the session is closed. |
| Host-evaluated declarative assertions | #144 (vocabulary, remote), #133 (the boundary) | ADR-0017 and its catalogue rows C74 to C104; the domain assertions and oracles above. |

### What this amendment does NOT decide

- The witness query vocabulary, the consistency guarantees a backend can offer, or whether kfake can supply a frontier (#62, #121).
- Any change to when the session closes, or keeping a cluster open for assertions.
- The remote scenario definition, workload coordination signals, the portable assertion vocabulary, attachment permissions, or any wire or endpoint (ADR-0017).
- Hold events, connection identity and event-side fields (the ADR-0006 amendment).
- Capability id spelling; any id written above is illustrative.
- Compatibility consequences of adding a `Step` variant. `Step` is sealed, so a variant is additive before 1.0 and breaking after it (ADR-0008); `docs/design/api-validation.md` section 4.1 holds the working analysis, pending #132.

## Holds (C2, #125, #58)

`Step.ReleaseHold(rule)` releases a hold rule an earlier `Inject` armed with `HoldRequest` or `WithholdResponse` (a release of anything else is `Invalid` before anything is touched). It requires a causally preceding `StartWorkload`, then waits, bounded by the deadline, for the rule's `FaultApplied` (the hold is established), then releases on signal; it does not judge the outcome (a hold the connection already took is what the trace and the assertions say) and it is never retried. **A hold nobody releases** leaves the workload waiting for a response that never comes, so the run ends `Failed(DEADLINE_EXCEEDED)` like any wait that outlives its deadline; the rules are restored, which never releases or discards a hold already made, and the close that completes the trace **discards and records it** (`SESSION_CLOSED`). On the complete trace a hold whose `FaultApplied` has no recorded resolution (`RequestHoldResolved`, or `ResponseWithheld` then `ResponseReleased`) is an `InfrastructureError`: the backend broke its contract, and a verdict must not rest on a request whose fate is not known. A hold whose request was discarded is not itself a failure: the assertions decide what that means for the application.

## Composition (S9, #93, #33; D8-05 to D8-17)

The step list is no longer flat. The engine's own steps, which add nothing a backend must provide (ADR-0004: what the engine owns does not depend on a backend), are:

| Step | Meaning |
|---|---|
| `Parallel(name, branches, WAIT_ALL)` | two to 16 named branches on threads of their own, joined before the step ends; the run's deadline and cancellation reach every branch |
| `Conditional(name, condition, then, otherwise)` | one arm, chosen by a closed `Condition` over earlier witnesses (`WitnessAnswered`, `PartitionEndAtLeast`); a condition that cannot be decided (a witness missing, unsupported, unavailable or of another kind) never selects an arm: unavailable is an `InfrastructureError`, the rest `Invalid` |
| `Repeat(name, max, body, until)` | up to 100 iterations; with `until` it stops at the first iteration whose end satisfies it and using them all without that is `Failed(RETRIES_EXHAUSTED)`; a body arms no rule, releases no hold and defers no witness |
| `Barrier(name)` | at the top of every branch of one parallel step that names it (at least two); released when all have arrived, broken (the waiting branches are cancelled, induced) when a party ended without arriving |
| `AwaitSignal(name)` | waits for an external workload's named signal through `ExternalSignals`; a claim, never evidence; without a source of signals the scenario is `Invalid` |

`Steps.problem` refuses, before any backend is asked (`ScenarioRunner.validate`), what cannot mean one thing: nesting deeper than 8 or more than 500 steps; a rule armed twice or inside a repetition; a barrier outside a parallel step, nested below the top of its branch, repeated in a branch, reached by one branch, or participating in a cycle in the branches’ barrier order; a condition reading a witness no causal predecessor *certainly* took (an unordered sibling branch, a path that may not run and a witness deferred to the end of the workload never count); a hold released by a step not certainly after its arming; an observation awaited without definite prior preparation; a fault or observation rule armed after possible workload startup outside an established cooperative checkpoint; unordered parallel effects whose commutativity cannot be established, including mutation, immediate witness, release, arming and initial workload startup. Common barriers establish ordering. **Causal validation contract:** A barrier joins all its participants’ guaranteed predecessors: a sibling witness or hold can be used after a barrier that proves it was established, independent of branch declaration order. Nested parallel scopes own their own barriers. Witness names reserve `#` for iteration identity: `w#2#1` identifies outer iteration 2, inner iteration 1, including witnesses in parallel branches; `w` remains the latest snapshot. Independent reads and external-signal waits after startup are allowed; consumers remain responsible for cooperative ordering of externally controlled workload effects. Alternative arms of a conditional are not treated as sequential. The common definition checker applies these rules to Java and remote definitions. **Fragments and parameters** (`Fragment`, `Fragment.Parameter`) are expanded where invoked into plain steps with typed, constrained, defaulted string and integer arguments substituted into the text slots (names, rule ids, topics, groups); the engine has no variable. **Runtime bindings** (D8-14) are the named results of witness steps and nothing else: no global mutable variable exists.

**Aggregation of parallel branches is deterministic.** Interrupting siblings on the first failure selects a scheduler-dependent subset of outcomes. The legacy `FAIL_FAST` value was therefore rejected during definition validation. **Accepted alpha API change:** the Java enum value is removed; wire number 1 is reserved and rejected, and `WAIT_ALL` retains number 2. `WAIT_ALL` permits each branch to reach its own outcome. A branch ended because a barrier it waited at was left broken is not a failure of its own. Among the branches' own failures the step reports one by a fixed precedence (a cancellation, then infrastructure, then a failed scenario, then an invalid one; the branch listed first among equals), never by which ended first. A run's cancellation interrupts every branch and the join is bounded by the cleanup timeout. **Every step has a result** (`StepProgress`, `StepResult`, `ScenarioResult.steps`): the path (`3`, `3.fast.2`, `4.then.1`, `5.i2.1`), the kind and one status (`PENDING`, `RUNNING`, `COMPLETED`, `FAILED`, `CANCELLED`, `SKIPPED`, `NOT_REACHED`), readable while the run is in flight and final in the result. These are additive Java API. **Composition and mutation contract (breaking alpha changes):** an ordinary mutation requires PREPARING, PAUSED or COMPLETED; intentional overlap is explicit `Mutate(mutation, DURING_WORKLOAD)` and requires the active lifecycle, not a claim of request ordering or physical workload liveness. Both conditional arms and all possible repeated instances count towards a 50,000 expanded-step budget. Typed backend errors are classified for parallel aggregation and progress without replacing the original throwable; the selected exception propagates through restoration with suppressed cleanup failures before the execution service maps it to an outcome. Induced cancellation remains induced through nested aggregation. Final step snapshots follow the declaration tree; final witness summaries sort by stable witness identity, not read completion order. The live step journal still records actual commit order. See [deterministic execution design](../design/deterministic-execution.md).

## Oracles over state and the evidence summary (S8b, #69; D7-10, D7-13, D7-15, D7-18)

More oracles, all `EvidenceAssertion`s that declare the witnesses they read (kind and weakest ordering) and decide only on the complete trace, failing closed:

- **`StateInvariantOracle`** over a closed set of `StateInvariant`s (`EndOffset`, `CommittedOffset`, `CommittedAbsent`, `CommittedNotBeyondEnd`, `OffsetsNeverRegressed`): every violation is reported, a witness that does not cover the partition decides nothing, and an invariant that compares two witnesses needs both to carry a frontier that orders them (the later one at or after the earlier one) or it throws `AssertionEvidenceException` (the run is `Invalid`): "the later witness is smaller" is a regression only if it really was later. An absent commit is a fact, never zero.
- **`GroupRecoveryOracle`** on a group-state witness: the group exists, is stable, has the members required and every required partition is assigned to exactly one; with a witness taken before the fault it also requires a strictly higher epoch (a group that never rebalanced did not recover from anything), the two ordered by frontier. It judges what the backend holds, not what a member has acted on. A transaction visibility oracle (D7-16) is not written: it needs the transaction witness, which does not exist.
- **`CountOracle`**: requests or responses of an API, exactly, at least or at most, over the complete trace; a response is counted for the API of the request it answers and one that answers an unobserved request is undecidable.
- **The evidence summary and export.** `StepProgress` also carries an `EvidenceSummary` (a reference to the evidence, never its content: the trace's completeness, size, sequence span and a count per event type, and each witness's name, kind, answer, guarantee, frontier and provenance), recorded when the backend completes the trace and absent otherwise; `ScenarioResult.evidence()` returns it and `EvidenceExport.toJson` renders the result as deterministic JSON (schema `kestrel.run-report.v1`, named `kestrel.evidence.v1` until #205, a report and not the evidence) with the outcome, every assertion's reasoning, the diagnostic assertions of a `Cancelled` or `InfrastructureError` (never as a verdict), the steps, the variant, and `"evidence":null` for a run that never established a complete trace.

## Shared scenario catalogue and evidence

The domain owns built-in recipe semantics, parameter binding and workload obligations; the same validator and runner execute built-in and consumer-authored definitions. The catalogue is not a second engine or a registration boundary. The remote representation, explicit workload readback v2, retry-identity, exact-log, offset-commit retry and topology recovery assertions are accepted under ADR-0017 and [the catalogue contract](../design/remote-catalogue.md). Workload claims and external client readback remain distinct from backend evidence. The engine's terminal `StepProgress.onJudgedEvidence` callback supplies captured evidence, not a second verdict; callers own retention and must not block. Remote bounded retention is governed by ADR-0017. Neither catalogue execution nor retention changes the outcome taxonomy or the close-before-drain rule.

### Portable actor execution and receipt admission (#320)

[ADR-0022](0022-consumer-api-authoring.md) refines the workload boundary without changing the runner's existing fault, deadline, outcome or close-before-drain semantics. Portable definitions share structural validation and semantic actor/oracle bindings. Explicit external Java and remote execution share application-owned endpoint publication, checkpoint/barrier coordination and completion admission; the runner alone grants resume permission. Managed Java execution drives declared actions on the existing workload thread and uses the same checkpoint and evidence contracts. Native adapters report actual client observations; the engine retains typed claims separately from independent backend witnesses. For required named client-log comparisons, a complete scoped independent witness is required; missing or invalid evidence is Invalid, and a mismatch is Failed. Cancellation and cleanup cannot fabricate a successful completion. This is not a claim that every legacy ordinal-only operation has complete typed evidence or that every plan has a supporting native executor.
