package studio.goodlabs.kafka.kestrel.application.service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.domain.assertion.ApplicationAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.outcome.FailureReason;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.PremiseEvaluator;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;

/**
 * Executes a scenario's steps in order against a session, then evaluates its assertions on the
 * trace of what the backend observed (ADR-0012). Every way a run can end is a distinct
 * {@link ScenarioOutcome}, and only an assertion verdict reached on a <em>complete</em> trace can
 * produce {@code Passed}.
 *
 * <p><b>Steps.</b> {@code Inject} arms the rule and returns only once the backend acknowledged it.
 * {@code Mutate} applies the mutation. {@code WaitFor} arms an observation-only rule and waits for
 * that rule's {@code RuleMatched} in the run's trace, which is read from the first event of the
 * session, so a match cannot be missed whatever the cursor; it awaits an observation and never holds
 * the request (#13).
 *
 * <p><b>The workload starts once the first {@code WaitFor} is armed.</b> Traffic is what makes an
 * occurrence happen, and a rule must be armed before the traffic it is meant for, so the
 * {@code Inject} and {@code Mutate} steps a scenario lists before its first {@code WaitFor} are
 * applied with the cluster idle, the wait's observation rule is armed, and only then is the workload
 * started; it runs while the remaining steps execute. A scenario with no {@code WaitFor} starts it
 * after all its steps. Either way the run waits for the workload to finish. A rule counts
 * occurrences from the moment it is armed (ADR-0005), so only the first {@code WaitFor} is
 * guaranteed to be armed before the traffic it targets; a later one counts what happens after it.
 *
 * <p><b>Completeness.</b> The trace is complete only when the backend says so, and the only way the
 * observation port says so is by completing a subscription after the session closed. So when the
 * steps and the workload are done the runner <em>closes the session</em> and waits for the
 * subscription to complete; the session is not usable afterwards (closing it again, which the
 * service does, is a no-op). If the subscription fails instead, whether with {@code ObservationLost}
 * or a gap, or does not complete within {@code drainTimeout}, the run is an
 * {@code InfrastructureError}: an event that was lost is never read as an event that did not happen.
 *
 * <p><b>Outcomes.</b> The scenario's deadline covers the steps, the workload and the evaluation of
 * the assertions: expiry is {@code Failed(DEADLINE_EXCEEDED)}. It is enforced while waiting and at
 * every operation boundary (after each step, before and after the assertions are evaluated), so a
 * run that took longer than its deadline can never pass. A port call that never returns cannot be
 * bounded by looking at the clock afterwards; the runner does not interrupt a blocked backend call.
 * Interruption is checked at the same boundaries (without clearing it), so a run cancelled while an
 * assertion ran is {@code Cancelled} even if the assertion swallowed the interrupt and passed. When
 * several apply the precedence is: cancelled, then deadline exceeded, then the assertions' verdict
 * (so an {@code Invalid} verdict from a slow assertion is reported as the deadline failure). Interrupting the thread that runs the scenario cancels it:
 * {@code Cancelled}, with the interrupt left set. A failed assertion is
 * {@code Failed(ASSERTION_FAILED)} and carries every result. A scenario that cannot be run as
 * described (no assertions, an application assertion with no workload, a {@code WaitFor} nothing
 * will satisfy, a client profile the workload does not have, an injected rule using the reserved
 * {@code kestrel-wait-} id prefix) is {@code Invalid}. A workload that returns no observations is an
 * {@code InfrastructureError}: missing evidence is never left for an assertion to accept. A runner never
 * returns {@code Unsupported} or {@code Inapplicable}: both are settled before it is called.
 *
 * <p>Runtime premises (#34) are checked here, on the same complete trace and before any assertion: a
 * violated premise is {@code Invalid}, and a lost, gapped or never-completed trace is an
 * {@code InfrastructureError} first. Events carry no client identity, so a premise is attributed to the
 * workload only by session ownership: a request in this run's private session satisfied it, not
 * necessarily one the workload sent.
 */
public final class StepScenarioRunner implements ScenarioRunner {

    /** How long the trace may take to complete once the session has been closed. */
    public static final Duration DEFAULT_DRAIN_TIMEOUT = Duration.ofSeconds(30);

    /** Rule ids the runner generates for {@code WaitFor}; a scenario's own rules may not use it. */
    static final String WAIT_RULE_PREFIX = "kestrel-wait-";

    /** How long the runner waits for the backend to disarm the rules a run armed, before it stops waiting and reports it. */
    public static final Duration DEFAULT_CLEANUP_TIMEOUT = Duration.ofSeconds(5);

    private final WorkloadDriver workload;
    private final Duration drainTimeout;
    private final Duration cleanupTimeout;

    /** A runner for scenarios that need no workload of their own: faults, mutations and protocol assertions only. */
    public static StepScenarioRunner withoutWorkload() {
        return new StepScenarioRunner(null, DEFAULT_DRAIN_TIMEOUT);
    }

    public static StepScenarioRunner withWorkload(WorkloadDriver workload) {
        return new StepScenarioRunner(Objects.requireNonNull(workload, "workload"), DEFAULT_DRAIN_TIMEOUT);
    }

    /** {@code workload} may be null. */
    public StepScenarioRunner(WorkloadDriver workload, Duration drainTimeout) {
        this(workload, drainTimeout, DEFAULT_CLEANUP_TIMEOUT);
    }

    /** {@code workload} may be null. */
    public StepScenarioRunner(WorkloadDriver workload, Duration drainTimeout, Duration cleanupTimeout) {
        this.workload = workload;
        this.drainTimeout = Objects.requireNonNull(drainTimeout, "drainTimeout");
        this.cleanupTimeout = Objects.requireNonNull(cleanupTimeout, "cleanupTimeout");
        if (drainTimeout.isZero() || drainTimeout.isNegative()) {
            throw new IllegalArgumentException("drainTimeout must be positive: " + drainTimeout);
        }
        if (cleanupTimeout.isZero() || cleanupTimeout.isNegative()) {
            throw new IllegalArgumentException("cleanupTimeout must be positive: " + cleanupTimeout);
        }
    }

    @Override
    public boolean verifiesPremises() {
        return true;
    }

    @Override
    public ScenarioOutcome run(Scenario scenario, ClusterSession session) {
        Objects.requireNonNull(scenario, "scenario");
        Objects.requireNonNull(session, "session");
        Optional<ScenarioOutcome> invalid = invalidity(scenario, session);
        if (invalid.isPresent()) {
            return invalid.get();
        }
        return new Run(scenario, session).execute();
    }

    /** Why the scenario cannot be run as described, found before anything is touched. */
    private Optional<ScenarioOutcome> invalidity(Scenario scenario, ClusterSession session) {
        if (scenario.hasVariants()) {
            return invalid("scenario " + scenario.name() + " still has variants; the runner runs the selected one");
        }
        if (scenario.assertions().isEmpty()) {
            return invalid("scenario " + scenario.name() + " has no assertions: a run that asserts nothing "
                    + "proves nothing, so it cannot pass");
        }
        for (Step step : scenario.steps()) {
            if (step instanceof Step.Inject inject && inject.rule().id().value().startsWith(WAIT_RULE_PREFIX)) {
                return invalid("rule id " + inject.rule().id() + " uses the prefix " + WAIT_RULE_PREFIX
                        + ", which the runner reserves for its own WaitFor rules: a match of one must never "
                        + "be taken for the other");
            }
        }
        if (!session.runtimeCapabilities().supports(CoreCapabilities.OBSERVATION)) {
            return invalid("scenario " + scenario.name() + " has assertions but the session offers no observation: "
                    + "an assertion is decided on the observed trace, so it cannot be evaluated");
        }
        if (workload == null) {
            for (Assertion assertion : scenario.assertions()) {
                if (assertion instanceof ApplicationAssertion) {
                    return invalid("assertion " + assertion.name() + " is an application assertion and the run has "
                            + "no workload to observe");
                }
            }
            for (Step step : scenario.steps()) {
                if (step instanceof Step.WaitFor) {
                    return invalid("a WaitFor awaits traffic and the run has no workload to produce it, so it "
                            + "could never be satisfied");
                }
            }
        } else {
            ClientProfile declared = scenario.compatibility().client();
            if (declared.declared() && !declared.equals(workload.clientProfile())) {
                return invalid("the scenario's compatibility was settled against client profile " + declared
                        + " but the workload declares " + workload.clientProfile());
            }
        }
        return Optional.empty();
    }

    private static Optional<ScenarioOutcome> invalid(String detail) {
        return Optional.of(new ScenarioOutcome.Invalid(detail));
    }

    /** Ends a run with an outcome from wherever it is detected. */
    private static final class Abort extends RuntimeException {
        private static final long serialVersionUID = 1L;

        private final transient ScenarioOutcome outcome;

        Abort(ScenarioOutcome outcome) {
            super(null, null, false, false);
            this.outcome = outcome;
        }
    }

    private final class Run {
        private final Scenario scenario;
        private final ClusterSession session;
        private final ObservedTrace.Signal signal = new ObservedTrace.Signal(new ReentrantLock());
        private final long deadline;
        private ObservedTrace trace;
        private Thread workloadThread;
        private CompletableFuture<WorkloadObservations> workloadResult;
        private int waits;

        Run(Scenario scenario, ClusterSession session) {
            this.scenario = scenario;
            this.session = session;
            this.deadline = deadlineFrom(System.nanoTime(), scenario.deadline());
        }

        ScenarioOutcome execute() {
            try {
                trace = ObservedTrace.subscribe(session, signal);
                List<Step> steps = scenario.steps();
                for (int i = 0; i < steps.size(); i++) {
                    step(i + 1, steps.get(i));
                    failIfUnreliable();
                    requireRunning("step " + (i + 1));
                }
                startWorkload();
                WorkloadObservations observations = awaitWorkload();
                List<ScenarioEvent> complete = completeTrace();
                requireRunning("the trace to complete");
                List<String> violated = PremiseEvaluator.violations(scenario.premises(), complete);
                requireRunning("runtime premise evaluation");
                if (!violated.isEmpty()) {
                    // Before any assertion: a premise failure is never reported as a failed assertion.
                    return new ScenarioOutcome.Invalid("a runtime premise of the selected variant was violated, so "
                            + "the run says nothing about the property under test (the workload did not do what the "
                            + "variant assumed): " + violated);
                }
                ScenarioOutcome verdict = assertions(complete, observations);
                if (Thread.currentThread().isInterrupted()) {
                    // An assertion may swallow the interrupt and still return a result.
                    return new ScenarioOutcome.Cancelled("cancelled: the thread was interrupted while the assertions "
                            + "were evaluated, so their verdict is not reported");
                }
                if (System.nanoTime() - deadline > 0) {
                    List<AssertionResult> results = verdict instanceof ScenarioOutcome.Passed passed
                            ? passed.assertions()
                            : verdict instanceof ScenarioOutcome.Failed failed ? failed.assertions() : List.of();
                    return new ScenarioOutcome.Failed(
                            FailureReason.DEADLINE_EXCEEDED,
                            results,
                            "the deadline of " + scenario.deadline() + " passed while the assertions were evaluated");
                }
                return verdict;
            } catch (Abort abort) {
                return abort.outcome;
            } finally {
                if (workloadThread != null) {
                    workloadThread.interrupt();
                }
                if (trace != null) {
                    trace.cancel();
                }
            }
        }

        private void step(int number, Step step) {
            if (step instanceof Step.Inject inject) {
                ArmedRule armed = session.faults().arm(inject.rule());
                requireArmed(number, inject.rule().id(), armed);
            } else if (step instanceof Step.Mutate mutate) {
                session.mutations().execute(mutate.mutation());
            } else if (step instanceof Step.WaitFor waitFor) {
                waitFor(number, waitFor);
            } else {
                throw new Abort(new ScenarioOutcome.InfrastructureError("step " + number + " has a kind the runner "
                        + "does not know: " + step.getClass().getName()));
            }
        }

        private void requireArmed(int number, RuleId expected, ArmedRule armed) {
            if (armed == null || !expected.equals(armed.id())) {
                throw new Abort(new ScenarioOutcome.InfrastructureError("step " + number + " armed rule " + expected
                        + " and the backend acknowledged " + (armed == null ? "nothing" : armed.id())));
            }
        }

        private void waitFor(int number, Step.WaitFor waitFor) {
            RuleId id = new RuleId(WAIT_RULE_PREFIX + (++waits));
            FaultRule observe =
                    new FaultRule(id, waitFor.selector(), RequestPhase.BEFORE_APPLY, new RuleAction.Observe());
            ArmedRule armed = session.faults().arm(observe);
            requireArmed(number, id, armed);
            if (armed.replayCursor().isEmpty()) {
                throw new Abort(new ScenarioOutcome.InfrastructureError("step " + number + " (WaitFor) was armed "
                        + "without a replay cursor, although observation was negotiated: a backend contract violation"));
            }
            long cursor = armed.replayCursor().getAsLong();
            startWorkload();
            await("step " + number + " (WaitFor " + waitFor.selector() + ")", () -> trace.matchOf(id, cursor).orElse(null));
            session.faults().disarm(id);
        }

        /**
         * The run's status at an operation boundary: cancelled if the thread was interrupted (checked
         * without clearing the flag, so the caller still sees it), failed if the deadline passed. A run
         * that was cancelled or outlived its deadline is not a pass, however its last operation ended.
         */
        private void requireRunning(String after) {
            if (Thread.currentThread().isInterrupted()) {
                throw new Abort(new ScenarioOutcome.Cancelled("cancelled: the thread was interrupted after " + after));
            }
            if (System.nanoTime() - deadline > 0) {
                throw new Abort(new ScenarioOutcome.Failed(
                        FailureReason.DEADLINE_EXCEEDED,
                        List.of(),
                        "the deadline of " + scenario.deadline() + " had passed after " + after));
            }
        }

        private void startWorkload() {
            if (workload == null || workloadThread != null) {
                return;
            }
            workloadResult = new CompletableFuture<>();
            workloadResult.whenComplete((result, error) -> signal.signal());
            workloadThread = new Thread(
                    () -> {
                        try {
                            workloadResult.complete(workload.run(session.bootstrapEndpoints()));
                        } catch (Throwable t) {
                            workloadResult.completeExceptionally(t);
                        }
                    },
                    "kestrel-workload");
            workloadThread.setDaemon(true);
            workloadThread.start();
        }

        /** Waits for the workload to finish and returns what it reported; null if there is none. */
        private WorkloadObservations awaitWorkload() {
            if (workload == null) {
                return null;
            }
            await("the workload to finish", () -> workloadResult.isDone() ? Boolean.TRUE : null);
            WorkloadObservations observations = workloadResult.join();
            if (observations == null) {
                throw new Abort(new ScenarioOutcome.InfrastructureError("the workload returned no observations: a "
                        + "workload that reports nothing has supplied no evidence, and an assertion must not be left "
                        + "to decide whether that is acceptable"));
            }
            return observations;
        }

        /**
         * Closes the session so the backend can say it has delivered everything, and waits for that.
         * Anything else (a failure, a gap, silence) means the trace cannot be trusted.
         */
        private List<ScenarioEvent> completeTrace() {
            session.close();
            long limit = deadlineFrom(System.nanoTime(), drainTimeout);
            signal.lock.lock();
            try {
                while (true) {
                    failIfUnreliable();
                    if (trace.isComplete()) {
                        return trace.events();
                    }
                    long remaining = limit - System.nanoTime();
                    if (remaining <= 0) {
                        throw new Abort(new ScenarioOutcome.InfrastructureError("the observation stream did not complete "
                                + "within " + drainTimeout + " of closing the session, so the trace is not known to be "
                                + "complete (" + trace.events().size() + " events delivered)"));
                    }
                    signal.changed.awaitNanos(remaining);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new Abort(new ScenarioOutcome.Cancelled("interrupted while the trace was completing"));
            } finally {
                signal.lock.unlock();
            }
        }

        /**
         * Waits until {@code ready} returns a value, or ends the run: the deadline passing is a failed
         * scenario, a failure of the observation stream or of the workload is an infrastructure error,
         * and an interrupt is a cancellation.
         */
        private <T> T await(String what, Supplier<T> ready) {
            signal.lock.lock();
            try {
                while (true) {
                    failIfUnreliable();
                    T value = ready.get();
                    if (value != null) {
                        return value;
                    }
                    long remaining = deadline - System.nanoTime();
                    if (remaining <= 0) {
                        throw new Abort(new ScenarioOutcome.Failed(
                                FailureReason.DEADLINE_EXCEEDED,
                                List.of(),
                                "the deadline of " + scenario.deadline() + " passed while waiting for " + what));
                    }
                    signal.changed.awaitNanos(remaining);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new Abort(new ScenarioOutcome.Cancelled("cancelled while waiting for " + what));
            } finally {
                signal.lock.unlock();
            }
        }

        /** Ends the run if the trace has failed or the workload threw. */
        private void failIfUnreliable() {
            signal.lock.lock();
            try {
                Optional<Throwable> failure = trace.failure();
                if (failure.isPresent()) {
                    Throwable cause = failure.get();
                    throw new Abort(new ScenarioOutcome.InfrastructureError("the observation stream failed, so what the "
                            + "backend did is not known: " + cause.getClass().getSimpleName() + ": " + cause.getMessage()));
                }
            } finally {
                signal.lock.unlock();
            }
            if (workloadResult != null && workloadResult.isCompletedExceptionally()) {
                Throwable cause;
                try {
                    workloadResult.join();
                    return;
                } catch (CompletionException e) {
                    cause = e.getCause();
                }
                throw new Abort(new ScenarioOutcome.InfrastructureError(
                        "the workload failed: " + cause.getClass().getSimpleName() + ": " + cause.getMessage()));
            }
        }

        private ScenarioOutcome assertions(List<ScenarioEvent> trace, WorkloadObservations observations) {
            List<AssertionResult> results = new ArrayList<>();
            for (Assertion assertion : scenario.assertions()) {
                AssertionResult result;
                try {
                    if (assertion instanceof ProtocolAssertion protocol) {
                        result = protocol.evaluate(trace);
                    } else {
                        result = ((ApplicationAssertion) assertion).evaluate(trace, observations);
                    }
                } catch (RuntimeException e) {
                    return new ScenarioOutcome.Invalid("assertion " + assertion.name() + " could not be evaluated: "
                            + e.getClass().getSimpleName() + ": " + e.getMessage());
                }
                if (result == null) {
                    return new ScenarioOutcome.Invalid("assertion " + assertion.name() + " returned no result");
                }
                results.add(result);
            }
            List<String> failed = new ArrayList<>();
            for (AssertionResult result : results) {
                if (!result.passed()) {
                    failed.add(result.assertion() + (result.detail().isEmpty() ? "" : ": " + result.detail()));
                }
            }
            if (failed.isEmpty()) {
                return new ScenarioOutcome.Passed(results);
            }
            return new ScenarioOutcome.Failed(FailureReason.ASSERTION_FAILED, results, "assertions failed: " + failed);
        }
    }

    private static long deadlineFrom(long now, Duration duration) {
        try {
            return Math.addExact(now, duration.toNanos());
        } catch (ArithmeticException tooLong) {
            return Long.MAX_VALUE;
        }
    }
}
