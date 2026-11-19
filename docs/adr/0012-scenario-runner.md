# ADR-0012: The scenario runner

**Status:** Accepted (#37). It builds on ADR-0004 (capabilities and the no-silent-pass rule), ADR-0005 (occurrence counting) and ADR-0006 (observation), and uses the ports of ADR-0003.

**Implementation:** Verified. `StepScenarioRunner` (`StepScenarioRunnerTest`) runs scenarios end to end on the in-memory double and on the sidecar (`FirstVerticalSliceTest`).

## Context

`ScenarioExecutionService` settled compatibility and capabilities and owned the session lifecycle, but handed execution to a `ScenarioRunner` that did not exist. Until a runner exists nothing proves that a step, a wait and an assertion work together, or that a run can end in each outcome without ever turning a non-pass into a pass. This ADR records how `StepScenarioRunner` executes a resolved scenario and what each decision protects.

## Decision

### Steps

Steps run in order on the thread that runs the scenario.

- **`Inject`** arms the rule and continues only once the backend has acknowledged it, so a request that arrives afterwards is considered against it. An acknowledgment for a different rule is an `InfrastructureError`.
- **`Mutate`** applies the mutation through the mutation port and continues once it is applied.
- **`WaitFor`** arms an observation-only rule (`RuleAction.Observe`, ADR-0005, ADR-0006) and waits for that rule's `RuleMatched`. The engine never counts occurrences itself, and the wait never holds a request (#13). Observation was negotiated, so a rule acknowledged without a replay cursor is a backend contract violation and an `InfrastructureError`. The rule is disarmed once matched.

### One trace per run, from the first event

The runner subscribes to the session's events before it arms anything, from sequence 1, and every wait and every assertion reads that one trace. A match therefore cannot be missed whatever the cursor, and a wait and an assertion cannot disagree about what happened. The runner also checks the sequence itself: a gap is a failure even though the port promises none, because a verdict must not rest on an unchecked promise.

### The workload, and when it starts

The workload is a `WorkloadDriver` supplied by the caller (a port, `port.out`). It is a caller-supplied integration adapter, not necessarily the application under test itself: it may drive an in-process Kafka client, or coordinate an external system that the caller's harness manages, and KESTREL implements no SUT-specific lifecycle or assertion either way. A test that runs its own system under test, stimuli and assertions without KESTREL running steps uses the cluster handle instead ([ADR-0014](0014-cluster-handle.md)); both modes are supported. The driver is given the bootstrap endpoints, drives ordinary Kafka client traffic, and returns what it observed as `WorkloadObservations`, which the scenario's `ApplicationAssertion`s read. The core knows nothing about the application; protocol assertions need none.

A rule must be armed before the traffic it is meant for, and traffic is what makes an occurrence happen. So the `Inject` and `Mutate` steps listed before a scenario's first `WaitFor` run with the cluster idle, the wait's rule is armed, and only then is the workload started on its own thread; it runs while the remaining steps execute. A scenario with no `WaitFor` starts it after its steps. The run always waits for the workload to finish.

A rule counts occurrences from the moment it is armed (ADR-0005), so only the first `WaitFor` is guaranteed to be armed before the traffic it targets. A later `WaitFor` counts what happens after it is armed, and an author who wants to await something that may already have happened has to arrange the order. This is a stated limit, not a defect to hide: a barrier on past events would need the engine to count, which ADR-0006 rejects.

The workload's declared `ClientProfile` (ADR-0007) now has a home: the runner checks it against the profile the scenario's compatibility was settled with, and a mismatch is `Invalid`, because a requirement settled against one client says nothing about another. The profile is still a claim and not evidence.

### A trace is complete only when the backend says so

Assertions are evaluated on a trace whose completeness is known. The observation port has one way to say a subscriber has everything: it completes after the session closed and every recorded event was delivered (ADR-0006). A subscription that is merely quiet proves nothing, because delivery lags the workload, most of all behind a control protocol.

So when the steps and the workload are done the runner **closes the session** and waits for the subscription to complete, up to a drain timeout. Closing it again, which the service does, is a no-op, and the session is not usable afterwards. A failure of the subscription, whether `ObservationLost` or a gap, or no completion within the timeout, is an `InfrastructureError`: an event that was lost is never read as an event that did not happen. Assertions that read cluster state would need the session open; none exists, because state inspection is not carried by protocol version 1.

### Outcomes

Every way a run ends is a distinct outcome, and nothing but an assertion verdict reached on a complete trace is `Passed`.

| Situation | Outcome |
|---|---|
| every assertion held on a complete trace | `Passed` |
| an assertion did not hold | `Failed(ASSERTION_FAILED)`, with every result |
| the deadline passed (steps, workload, evaluating the assertions) | `Failed(DEADLINE_EXCEEDED)`; with no results when it passed before the trace was complete, and with the results when it passed during evaluation |
| the run's thread was interrupted, including while an assertion ran | `Cancelled`, and the interrupt stays set |
| observation lost, a gap, no completion, a workload that threw or returned no observations, a backend contract violation | `InfrastructureError` |
| no assertions; a violated runtime premise (decided before any assertion); an injected rule with the reserved `kestrel-wait-` id prefix; an application assertion with no workload; a `WaitFor` with no workload to satisfy it; a workload whose client is not the settled one; an assertion that throws or returns nothing; a session with assertions but no observation | `Invalid` |

A scenario that asserts nothing proves nothing, so it cannot pass. A `WaitFor` with no workload could never be satisfied, so it is `Invalid` at once instead of a wait for the deadline. The runner never returns `Unsupported` or `Inapplicable`; both are settled first, and the service reports either from a runner as an `InfrastructureError` (ADR-0004). A `BackendError` thrown by a port keeps its kind through the service.

**The deadline and cancellation are enforced at operation boundaries.** Both are checked while waiting and after every step, after the trace completes and after the assertions are evaluated, so a run that took longer than its deadline, or whose thread was interrupted, never passes, whichever operation consumed the time or swallowed the interrupt. The interrupt is checked without clearing it. When several apply the precedence is: cancelled, then deadline exceeded, then the assertions' verdict; so a slow assertion's `Invalid` is reported as the deadline failure, which fails the build either way. A port call that blocks forever (`arm`, `execute`, `close`) cannot be bounded by looking at the clock afterwards, and the runner does not interrupt it; bounding a hung backend call is the adapter's job (its own timeouts, `BackendError.Timeout`).

**A workload that returns no observations is a contract violation** (`InfrastructureError`), so an assertion is never left to decide whether missing evidence is acceptable. **The id prefix `kestrel-wait-` is reserved** for the rules the runner generates for `WaitFor`, and a scenario rule that uses it is `Invalid` before anything is armed, so a match of an injected rule can never satisfy a wait.

**Cancellation of the workload is cooperative.** The workload thread is interrupted when the run ends for any reason, but the runner does not wait for it to stop: a workload that ignores interruption can outlive the run. Forcibly stopping arbitrary Java code is not safe, so the contract is that `WorkloadDriver.run` honors interruption.

### What is deliberately not here

- **A separate premise trace.** Runtime premises (ADR-0007) are checked by the runner itself (#34), on the run's own complete trace, after the completeness proof and before any assertion: a violated premise is `Invalid`, and a lost, gapped or incomplete trace is an `InfrastructureError` before any premise is read. The run's window is the one private session from sequence 1 to its completion; attribution to the workload is by session ownership, since events carry no client identity. `ScenarioRunner.verifiesPremises()` lets the service refuse a scenario with premises for a runner that does not do this.
- Barriers and composition beyond the three steps, a scenario catalog, YAML or a CLI, and a JUnit extension (#30).
- Evaluating assertions while the run is in progress. They are decided once, at the end, on the complete trace.

## Alternatives considered

- **Evaluate on what has arrived once the workload returns.** Simple, and wrong: the trace is a prefix, so an assertion about absence passes on events that have not arrived. This is the silent pass the whole design exists to prevent.
- **Ask the backend for its latest sequence and read up to it.** Needs a new port operation, a protocol change and Go work; closing the session already gives a proof the contract defines.
- **Start the workload at the beginning of the run.** Traffic could then precede an `Inject`, which would make a scenario's order meaningless.
- **Add a `StartWorkload` step to the domain.** Explicit, but it changes the step vocabulary before a scenario needs it; the first `WaitFor` already marks the point where waiting for traffic begins.

## Consequences

- A fault, an observation wait and assertions run end to end against the in-memory double and against the production sidecar, with an unmodified Kafka client as the workload.
- The session is closed by the runner, so a runner that needs the cluster after the assertions would need a different completeness proof.
- An interrupted run leaves the interrupt set; a caller that interrupts a run must expect to see it.
- The kfake backend tests grew a scenario test; the application tests grew a scripted cluster that matches rules, delivers late and from another thread, and can lose events, skip a sequence number or never complete, so each rule above is shown to bite.

## Open questions

- Performance and resource bounds of the trace: `WaitFor` rescans the delivered events when it wakes, and the trace keeps every delivered event regardless of the backend's retention. Fine for the first vertical slice; large workloads need incremental rule-match indexing and a configurable trace-size limit with an explicit failure outcome.
- A bounded termination check for the workload thread, for lifecycle diagnostics.
- Client or connection identity on `RequestObserved`, so a premise can be attributed to the workload rather than to the session. The producer identity of #61 (ADR-0006) narrows this for a Produce, since it names the producer, but a premise is still attributed to the workload by session ownership, as the connection is not named.
- A later `WaitFor` that must target something already past (needs a different barrier).
- Whether a run should be able to keep the cluster open for state assertions once state inspection exists.
