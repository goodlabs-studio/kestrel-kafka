// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import studio.goodlabs.kafka.kestrel.application.port.in.StepProgress;
import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.ExternalSignals;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.domain.assertion.ApplicationAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionEvidenceException;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.Evidence;
import studio.goodlabs.kafka.kestrel.domain.assertion.EvidenceAssertion;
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
import studio.goodlabs.kafka.kestrel.domain.outcome.StepStatus;
import studio.goodlabs.kafka.kestrel.domain.scenario.Condition;
import studio.goodlabs.kafka.kestrel.domain.scenario.PremiseEvaluator;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.scenario.Steps;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;

/**
 * Executes a scenario's steps in order against a session, then evaluates its assertions on the
 * trace of what the backend observed (ADR-0012). Every way a run can end is a distinct
 * {@link ScenarioOutcome}, and only an assertion verdict reached on a <em>complete</em> trace can
 * produce {@code Passed}.
 *
 * <p><b>Steps.</b> Inject and PrepareObservation arm and acknowledge rules. AwaitObservation
 * reads the named observation's match from the complete-from-start trace, using its arming cursor.
 * Awaiting never installs a rule, changes occurrence counting, or consumes the evidence.
 * Only StartWorkload activates traffic; AwaitWorkload retains its completion report.
 * Observations are prepared before activation or during an established cooperative checkpoint.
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
 * described (no assertions, an application assertion with no workload, an {@code AwaitObservation} nothing
 * will satisfy, a client profile the workload does not have, a duplicate rule id) is {@code Invalid}. A workload that returns no observations is an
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

    /** How long the runner waits for the backend to disarm the rules a run armed, before it stops waiting and reports it. */
    public static final Duration DEFAULT_CLEANUP_TIMEOUT = Duration.ofSeconds(5);

    private final WorkloadDriver workload;
    private final Duration drainTimeout;
    private final Duration cleanupTimeout;
    private final ExternalSignals signals;
    /** The time of this runner's runs: deadlines, drain and cleanup bounds and every timed wait measure against it. */
    private final TimeSource time;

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
        this(workload, drainTimeout, cleanupTimeout, null, TimeSource.system());
    }

    /** {@code workload} and {@code signals} may be null. */
    private StepScenarioRunner(
            WorkloadDriver workload, Duration drainTimeout, Duration cleanupTimeout, ExternalSignals signals, TimeSource time) {
        this.signals = signals;
        this.time = Objects.requireNonNull(time, "time");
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

    /**
     * This runner with a source of external signals (D8-09, D9-19): without one, a scenario with an {@code AwaitSignal}
     * step is {@code Invalid}, because nothing could ever give the signal.
     */
    public StepScenarioRunner withSignals(ExternalSignals source) {
        return new StepScenarioRunner(workload, drainTimeout, cleanupTimeout, Objects.requireNonNull(source, "source"), time);
    }

    /**
     * This runner measuring its deadlines and waits against {@code source}. The default is the system's clock; a test of the
     * runner's temporal behaviour gives it a time it controls, so a deadline is reached by advancing it and not by waiting.
     */
    public StepScenarioRunner withTimeSource(TimeSource source) {
        return new StepScenarioRunner(workload, drainTimeout, cleanupTimeout, signals, Objects.requireNonNull(source, "source"));
    }

    @Override
    public boolean verifiesPremises() {
        return true;
    }

    @Override
    public ScenarioOutcome run(Scenario scenario, ClusterSession session) {
        return run(scenario, session, StepProgress.create());
    }

    @Override
    public ScenarioOutcome run(Scenario scenario, ClusterSession session, StepProgress progress) {
        Objects.requireNonNull(scenario, "scenario");
        Objects.requireNonNull(session, "session");
        Objects.requireNonNull(progress, "progress");
        Optional<ScenarioOutcome> invalid = invalidity(scenario, session);
        if (invalid.isPresent()) {
            return invalid.get();
        }
        return new Run(scenario, session, progress).execute();
    }

    /** Why the scenario cannot be run as described on this session, found before anything is touched. */
    private Optional<ScenarioOutcome> invalidity(Scenario scenario, ClusterSession session) {
        Optional<ScenarioOutcome> definition = validate(scenario);
        if (definition.isPresent()) {
            return definition;
        }
        if (!session.runtimeCapabilities().supports(CoreCapabilities.OBSERVATION)) {
            return invalid("scenario " + scenario.name() + " has assertions but the session offers no observation: "
                    + "an assertion is decided on the observed trace, so it cannot be evaluated");
        }
        return Optional.empty();
    }

    /**
     * Why the scenario's definition cannot be run as described, found before any backend is asked (DEC-D16, M-D3): a
     * definition-stage {@code Invalid} is decided before capability preflight, because the scenario is rejected
     * before it is negotiated for. Everything here is a property of the definition and of this runner's workload.
     */
    @Override
    public Optional<ScenarioOutcome> validate(Scenario scenario) {
        Objects.requireNonNull(scenario, "scenario");
        if (scenario.hasVariants()) {
            return invalid("scenario " + scenario.name() + " still has variants; the runner runs the selected one");
        }
        if (scenario.assertions().isEmpty()) {
            return invalid("scenario " + scenario.name() + " has no assertions: a run that asserts nothing "
                    + "proves nothing, so it cannot pass");
        }
        java.util.Set<String> witnessNames = new java.util.HashSet<>();
        for (Step step : Steps.flatten(scenario.steps())) {
            if (step instanceof Step.AwaitPartitionProgress progress && !witnessNames.add(progress.name())) return invalid("duplicate partition progress witness " + progress.name());
            if (step instanceof Step.AwaitConnectionRejection rejection && !witnessNames.add(rejection.name())) return invalid("duplicate connection rejection witness " + rejection.name());
            if (step instanceof Step.AwaitGroupEmpty empty && !witnessNames.add(empty.name())) return invalid("duplicate empty group witness " + empty.name());
            if (step instanceof Step.AwaitTransactionExpiry expiry && !witnessNames.add(expiry.name())) return invalid("duplicate transaction expiry witness " + expiry.name());
            if (step instanceof Step.Witness witness && !witnessNames.add(witness.name())) {
                return invalid("witness " + witness.name() + " is taken twice: the later record would hide the "
                        + "earlier one, so an assertion could not say which state it read");
            }
        }
        Optional<String> composition = Steps.problem(scenario.steps());
        if (composition.isPresent()) {
            return invalid("scenario " + scenario.name() + ": " + composition.get());
        }
        Optional<String> lifecycle = Steps.workloadProblem(scenario.steps(), workload != null);
        if (lifecycle.isPresent()) return invalid(lifecycle.get());
        if (!Steps.workloadCheckpoints(scenario.steps()).isEmpty() && !(workload instanceof WorkloadDriver.Cooperative)) {
            return invalid("workload checkpoints require a cooperative workload driver");
        }
        if (signals == null) {
            for (Step step : Steps.flatten(scenario.steps())) {
                if (step instanceof Step.AwaitSignal await) {
                    return invalid("step AwaitSignal " + await.name() + " waits for an external signal and the run has no source "
                            + "of signals, so it could never be satisfied");
                }
            }
        }
        if (workload == null) {
            for (Assertion assertion : scenario.assertions()) {
                if (assertion instanceof ApplicationAssertion
                        || assertion instanceof EvidenceAssertion evidence && evidence.requiresWorkload()) {
                    return invalid("assertion " + assertion.name() + " reads what the workload reports and the run has "
                            + "no workload to observe (no workload)");
                }
            }
            for (Step step : Steps.flatten(scenario.steps())) {
                if (step instanceof Step.AwaitObservation || step instanceof Step.AwaitIncrementalFetch || step instanceof Step.AwaitHold || step instanceof Step.ReleaseHold) {
                    return invalid("a " + step.getClass().getSimpleName() + " awaits traffic and the run has no workload to produce it, so it "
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
        /** Ended by a sibling branch's failure or a barrier that sibling left broken, not by anything of this branch's own. */
        private final boolean induced;

        Abort(ScenarioOutcome outcome) {
            this(outcome, false);
        }

        Abort(ScenarioOutcome outcome, boolean induced) {
            super(null, null, false, false);
            this.outcome = outcome;
            this.induced = induced;
        }
    }

    /** The place a step runs: the parallel step it is a branch of, if any, and the full enclosing iteration identity (empty outside repetitions). */
    private record Scope(BarrierGroup group, int branch, String iterations) {
        static final Scope TOP = new Scope(null, -1, "");

        Scope inIteration(int k) {
            return new Scope(group, branch, iterations + "#" + k);
        }
    }

    /**
     * The barriers of one parallel step: a barrier releases when every branch that names it has arrived, and is broken when
     * a branch that names it ended without arriving, which releases the others with an induced cancellation.
     */
    private static final class BarrierGroup {
        private final ObservedTrace.Signal signal;
        private final Map<String, Integer> parties = new HashMap<>();
        private final Map<String, java.util.Set<Integer>> arrived = new HashMap<>();
        private final java.util.Set<String> broken = new java.util.HashSet<>();

        private final TimeSource time;

        BarrierGroup(Step.Parallel parallel, TimeSource time) {
            this.time = time;
            this.signal = new ObservedTrace.Signal(new ReentrantLock(), time);
            for (Step.Branch branch : parallel.branches()) {
                for (Step step : branch.steps()) {
                    if (step instanceof Step.Barrier barrier) {
                        parties.merge(barrier.name(), 1, Integer::sum);
                    }
                }
            }
        }

        /** Waits until all the branches that name {@code name} have arrived. False if the barrier was broken. */
        void arrive(String name, int branch, long deadlineNanos) throws InterruptedException, TimeoutException {
            signal.lock.lock();
            try {
                arrived.computeIfAbsent(name, key -> new java.util.HashSet<>()).add(branch);
                signal.publish();
                while (arrived.get(name).size() < parties.get(name)) {
                    if (broken.contains(name)) {
                        throw new IllegalStateException(name);
                    }
                    long left = deadlineNanos - time.nanoTime();
                    if (left <= 0) {
                        throw new TimeoutException(name);
                    }
                    signal.awaitUntil(deadlineNanos);
                }
            } finally {
                signal.lock.unlock();
            }
        }

        /** A branch ended: every barrier it names and never reached can no longer be released. */
        void ended(int branch, Step.Branch own) {
            signal.lock.lock();
            try {
                for (Step step : own.steps()) {
                    if (step instanceof Step.Barrier barrier
                            && !arrived.getOrDefault(barrier.name(), java.util.Set.of()).contains(branch)) {
                        broken.add(barrier.name());
                    }
                }
                signal.publish();
            } finally {
                signal.lock.unlock();
            }
        }
    }

    private final class Run {
        private final Scenario scenario;
        private final ClusterSession session;
        private final ObservedTrace.Signal signal = new ObservedTrace.Signal(new ReentrantLock(), time);
        private final long deadline;
        private ObservedTrace trace;
        private final Thread owner = Thread.currentThread();
        private final RunActors actors = new RunActors(time);
        private List<String> survivingWork;
        private volatile Thread workloadThread;
        private volatile CompletableFuture<WorkloadObservations> workloadResult;
        private volatile WorkloadObservations completedWorkload;
        private final List<String> checkpointNames;
        // All checkpoint transitions are protected by the same lock as run observation and deadline waits.
        private int resumedCheckpoints;
        private String arrivedCheckpoint;
        private String checkpointViolation;
        private boolean checkpointsStopped;
        private final java.util.Map<RuleId, Long> observationCursors = new java.util.concurrent.ConcurrentHashMap<>();
        private final StepProgress progress;
        // Branches of a parallel step run these from their own threads.
        private final List<RuleId> armed = java.util.Collections.synchronizedList(new ArrayList<>());
        private final List<FaultRule> injected = java.util.Collections.synchronizedList(new ArrayList<>());
        /** The state witnesses taken so far, by step identity. Reporting order is independent of actor scheduling. */
        private final java.util.Map<String, StateSnapshot> witnesses =
                java.util.Collections.synchronizedMap(new java.util.LinkedHashMap<>());
        /** Witness steps that wait for the workload to finish. */
        private final Map<String, Step.Witness> afterWorkload = new java.util.concurrent.ConcurrentHashMap<>();
        private final List<String> deferredOrder = new ArrayList<>();

        Run(Scenario scenario, ClusterSession session, StepProgress progress) {
            this.scenario = scenario;
            this.session = session;
            this.progress = progress;
            this.checkpointNames = Steps.workloadCheckpoints(scenario.steps());
            this.deadline = deadlineFrom(time.nanoTime(), scenario.deadline());
        }

        ScenarioOutcome execute() {
            try {
                ScenarioOutcome outcome;
                try {
                    try {
                        outcome = body();
                    } catch (Abort abort) {
                        outcome = abort.outcome;
                    }
                    List<String> survivors = stopWork();
                    if (survivors.isEmpty()) {
                        Restoration leftover = restore(takeArmed());
                        if (!leftover.clean()) outcome = leftover.annotate(outcome);
                    } else {
                        outcome = new ScenarioOutcome.InfrastructureError("run actors did not stop within " + cleanupTimeout
                                + ": " + survivors + "; rule restoration withheld while actors may still use the session; original outcome: "
                                + describe(outcome));
                    }
                } catch (RuntimeException | Error failure) {
                    try {
                        List<String> survivors = stopWork();
                        if (survivors.isEmpty()) {
                            Restoration restoration = restore(takeArmed());
                            restoration.failures.stream().filter(cleanupFailure -> cleanupFailure != failure).forEach(failure::addSuppressed);
                            if (restoration.timedOut || !restoration.unrestored.isEmpty()) {
                                failure.addSuppressed(new IllegalStateException(restoration.describe()));
                            }
                        } else {
                            failure.addSuppressed(new IllegalStateException("run actors still alive: " + survivors + "; restoration withheld"));
                        }
                    } catch (RuntimeException | Error cleanupFailure) {
                        if (cleanupFailure != failure) failure.addSuppressed(cleanupFailure);
                    } finally {
                        List<String> cleanup = actors.stop(RunActors.Role.RESTORATION, cleanupTimeout);
                        if (!cleanup.isEmpty()) failure.addSuppressed(new IllegalStateException("restoration actors still alive: " + cleanup));
                    }
                    throw failure;
                }
                List<String> cleanup = actors.stop(RunActors.Role.RESTORATION, cleanupTimeout);
                if (!cleanup.isEmpty()) {
                    String note = "restoration actors did not terminate within the real watchdog: " + cleanup;
                    outcome = new ScenarioOutcome.InfrastructureError(note + "; original outcome: " + describe(outcome),
                            diagnosticAssertions(outcome));
                }
                return outcome;
            } finally {
                if (trace != null) trace.cancel();
            }
        }

        private ScenarioOutcome body() {
            trace = ObservedTrace.subscribe(session, signal);
            if (Thread.currentThread().isInterrupted()) {
                throw new Abort(new ScenarioOutcome.Cancelled("cancelled while establishing observation"));
            }
            failIfUnreliable();
            declare("", scenario.steps());
            sequence("", scenario.steps(), Scope.TOP);
            if (workload != null && completedWorkload == null) {
                throw new Abort(new ScenarioOutcome.InfrastructureError("validated workload lifecycle did not complete"));
            }
            WorkloadObservations observations = completedWorkload;
            // State is read while the session is still open, now that the workload has finished: the
            // session is never read after it closes (ADR-0012, #133).
            // Declaration order is stable even when registration came from concurrent branches.
            for (String path : deferredOrder) {
                Step.Witness deferred = afterWorkload.get(path);
                if (deferred != null) completeDeferredWitness(path, deferred);
            }
            List<String> survivors = stopWork();
            if (!survivors.isEmpty()) {
                throw new Abort(new ScenarioOutcome.InfrastructureError("run actors still alive: " + survivors));
            }
            // The faults are over: restore the cluster while it is still open, so a rule that cannot be
            // taken away is reported instead of vanishing with the session.
            Restoration restored = restore(takeArmed());
            if (restored.timedOut) {
                throw new Abort(new ScenarioOutcome.InfrastructureError(
                        "the rules the run armed could not be restored: " + restored.describe()));
            }
            if (restored.clean()) {
                return judge(observations);
            }
            // The backend answered that it could not take a rule away. The run still completes its trace and judges it,
            // so the facts it asserted survive as a diagnostic, but a run whose cleanup failed is never a pass.
            try {
                return restored.annotate(judge(observations));
            } catch (Abort abort) {
                throw new Abort(restored.annotate(abort.outcome));
            }
        }

        private ScenarioOutcome judge(WorkloadObservations observations) {
            List<ScenarioEvent> complete = completeTrace();
            progress.recordEvidence(studio.goodlabs.kafka.kestrel.domain.outcome.EvidenceSummary.of(true, complete, taken()));
            progress.recordJudgedEvidence(() -> new Evidence(complete, taken(), Optional.ofNullable(observations)));
            requireRunning("the trace to complete");
            Optional<ScenarioOutcome> unexecuted = unexecutedFault(complete);
            if (unexecuted.isPresent()) {
                return unexecuted.get();
            }
            Optional<ScenarioOutcome> unresolved = unresolvedHold(complete);
            if (unresolved.isPresent()) {
                return unresolved.get();
            }
            List<String> violated = PremiseEvaluator.violations(scenario.premises(), complete);
            requireRunning("runtime premise evaluation");
            if (!violated.isEmpty()) {
                // Before any assertion: a premise failure is never reported as a failed assertion.
                return new ScenarioOutcome.Invalid("a runtime premise of the selected variant was violated, so "
                        + "the run says nothing about the property under test (the workload did not do what the "
                        + "variant assumed): " + violated);
            }
            Optional<ScenarioOutcome> unexercised = unexercisedFault(complete);
            if (unexercised.isPresent()) {
                return unexercised.get();
            }
            ScenarioOutcome verdict = assertions(complete, observations);
            if (Thread.currentThread().isInterrupted()) {
                // An assertion may swallow the interrupt and still return a result.
                return new ScenarioOutcome.Cancelled("cancelled: the thread was interrupted while the assertions "
                        + "were evaluated, so their verdict is not reported", decided(verdict));
            }
            if (time.nanoTime() - deadline >= 0) {
                return new ScenarioOutcome.Failed(
                        FailureReason.DEADLINE_EXCEEDED,
                        decided(verdict),
                        "the deadline of " + scenario.deadline() + " passed while the assertions were evaluated");
            }
            return verdict;
        }

        /** Preserve diagnostic facts when failure of ownership supersedes a behavioural outcome. */
        private List<AssertionResult> diagnosticAssertions(ScenarioOutcome outcome) {
            if (outcome instanceof ScenarioOutcome.InfrastructureError error) return error.assertions();
            if (outcome instanceof ScenarioOutcome.Cancelled cancelled) return cancelled.assertions();
            return decided(outcome);
        }

        /** What an assertion verdict decided, kept as a diagnostic when something else ends the run. */
        private List<AssertionResult> decided(ScenarioOutcome verdict) {
            return verdict instanceof ScenarioOutcome.Passed passed
                    ? passed.assertions()
                    : verdict instanceof ScenarioOutcome.Failed failed ? failed.assertions() : List.of();
        }

        /** Seal the actor scope once; a stuck actor cannot spawn a new branch during teardown. */
        private List<String> stopWork() {
            if (survivingWork != null) return survivingWork;
            signal.lock.lock();
            try {
                checkpointsStopped = true;
                signal.publish();
            } finally {
                signal.lock.unlock();
            }
            survivingWork = actors.stop(RunActors.Role.WORK, cleanupTimeout);
            return survivingWork;
        }

        private List<RuleId> takeArmed() {
            synchronized (armed) {
                List<RuleId> taken = new ArrayList<>(armed);
                armed.clear();
                return taken;
            }
        }

        /**
         * A rule that was armed and matched but whose action never executed: the backend promised a fault it
         * did not deliver, which is an infrastructure error, not a scenario that was never exercised and not
         * a pass. Decided only on the complete trace.
         */
        private Optional<ScenarioOutcome> unexecutedFault(List<ScenarioEvent> complete) {
            for (FaultRule rule : injected) {
                if (rule.action() instanceof RuleAction.Observe) {
                    continue;
                }
                for (ScenarioEvent.RuleMatched match : matches(complete, rule.id())) {
                    boolean executed = complete.stream().anyMatch(e -> e instanceof ScenarioEvent.FaultApplied applied
                            && applied.requestId().equals(match.requestId()));
                    if (!executed) {
                        return Optional.of(new ScenarioOutcome.InfrastructureError("rule " + rule.id() + " matched "
                                + match.requestId() + " (" + match.scopeKey() + ") and the backend recorded no "
                                + "FaultApplied for that request: a fault the backend supports was matched and did "
                                + "not execute as promised"));
                    }
                }
            }
            return Optional.empty();
        }

        /**
         * A fault the scenario depends on that never took effect on the run's complete trace: the run did not
         * exercise it, so its assertions say nothing about recovery and it is Invalid, never a pass.
         */
        private Optional<ScenarioOutcome> unexercisedFault(List<ScenarioEvent> complete) {
            for (FaultRule rule : injected) {
                List<ScenarioEvent.RuleMatched> matches = matches(complete, rule.id());
                if (matches.isEmpty()) {
                    return Optional.of(new ScenarioOutcome.Invalid("rule " + rule.id() + " was armed and never matched "
                            + "a request by the end of the complete trace (" + complete.size() + " events): the run "
                            + "did not exercise the fault, so its assertions say nothing about how the application "
                            + "recovers from it"));
                }
                if (rule.action() instanceof RuleAction.Observe) {
                    continue;
                }
                for (ScenarioEvent.RuleMatched match : matches) {
                    boolean own = complete.stream().anyMatch(e -> e instanceof ScenarioEvent.FaultApplied a
                            && a.requestId().equals(match.requestId()) && a.ruleId().equals(rule.id()));
                    if (own) {
                        continue;
                    }
                    Optional<ScenarioEvent.FaultApplied> other = complete.stream()
                            .filter(e -> e instanceof ScenarioEvent.FaultApplied)
                            .map(e -> (ScenarioEvent.FaultApplied) e)
                            .filter(a -> a.requestId().equals(match.requestId()))
                            .findFirst();
                    if (other.isPresent()) {
                        return Optional.of(new ScenarioOutcome.Invalid("rule " + rule.id() + " matched "
                                + match.requestId() + " but rule " + other.get().ruleId() + " executed on it: the "
                                + "backend applies one acting rule per request (ADR-0015 defers composition), so a "
                                + "scenario that arms two for one request cannot be run as described"));
                    }
                }
            }
            return Optional.empty();
        }

        /**
         * A hold the run established that has no recorded resolution on the complete trace: a hold ends in exactly one
         * terminal state, recorded before the stream ends (a close discards what nobody released), so a trace that
         * lacks it is a backend that broke its contract, and a verdict must not rest on a request whose fate is not
         * known. Decided only on the complete trace.
         */
        private Optional<ScenarioOutcome> unresolvedHold(List<ScenarioEvent> complete) {
            for (FaultRule rule : injected) {
                boolean request = rule.action() instanceof RuleAction.HoldRequest;
                boolean response = rule.action() instanceof RuleAction.WithholdResponse;
                if (!request && !response) {
                    continue;
                }
                for (ScenarioEvent event : complete) {
                    if (!(event instanceof ScenarioEvent.FaultApplied applied) || !applied.ruleId().equals(rule.id())) {
                        continue;
                    }
                    boolean resolved;
                    if (request) {
                        resolved = complete.stream().anyMatch(e -> e instanceof ScenarioEvent.RequestHoldResolved r
                                && r.causedBy().equals(Optional.of(applied.eventId())));
                    } else {
                        resolved = complete.stream()
                                .filter(e -> e instanceof ScenarioEvent.ResponseWithheld w
                                        && w.causedBy().equals(Optional.of(applied.eventId())))
                                .map(e -> (ScenarioEvent.ResponseWithheld) e)
                                .anyMatch(w -> complete.stream().anyMatch(e -> e instanceof ScenarioEvent.ResponseReleased r
                                        && r.causedBy().equals(Optional.of(w.eventId()))));
                    }
                    if (!resolved) {
                        return Optional.of(new ScenarioOutcome.InfrastructureError("rule " + rule.id() + " held request "
                                + applied.requestId() + " and the complete trace records no resolution of that hold: "
                                + "a hold ends in exactly one terminal state (released, or discarded by a lost connection "
                                + "or the close), so the backend did not keep its contract"));
                    }
                }
            }
            return Optional.empty();
        }

        private List<ScenarioEvent.RuleMatched> matches(List<ScenarioEvent> complete, RuleId rule) {
            List<ScenarioEvent.RuleMatched> matched = new ArrayList<>();
            for (ScenarioEvent event : complete) {
                if (event instanceof ScenarioEvent.RuleMatched m && m.ruleId().equals(rule)) {
                    matched.add(m);
                }
            }
            return matched;
        }

        /**
         * Disarms {@code rules}, last armed first, on a thread of its own and waits at most the cleanup timeout.
         * A thread of its own because the run's thread may be interrupted (a cancelled run is exactly the one
         * that must still restore what it armed) and a blocking port call made with the interrupt set fails at
         * once; bounded because a backend call that never returns must not hold the run for ever. The caller's
         * interrupt is left as it was.
         */
        private Restoration restore(List<RuleId> rules) {
            if (rules.isEmpty()) {
                return new Restoration(List.of(), List.of(), false);
            }
            List<Throwable> failures = new java.util.concurrent.CopyOnWriteArrayList<>();
            List<RuleId> remaining = new java.util.concurrent.CopyOnWriteArrayList<>(rules);
            RunActors.Actor cleaner = actors.create(RunActors.Role.RESTORATION, "kestrel-restore",
                    () -> {
                        for (int i = rules.size() - 1; i >= 0; i--) {
                            if (actors.sealed(RunActors.Role.RESTORATION) || Thread.currentThread().isInterrupted()) break;
                            try {
                                Disarming.toAbsence(session.faults(), rules.get(i));
                                remaining.remove(rules.get(i));
                            } catch (RuntimeException | Error e) {
                                failures.add(e);
                            }
                        }
                    });
            long limit = deadlineFrom(time.nanoTime(), cleanupTimeout);
            actors.start(List.of(cleaner));
            boolean interrupted = false;
            while (!cleaner.finished() && limit - time.nanoTime() > 0) {
                try {
                    cleaner.awaitCompletion(limit);
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
            boolean finished = cleaner.finished();
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
            if (!finished) actors.requestStop(RunActors.Role.RESTORATION);
            return new Restoration(List.copyOf(failures), List.copyOf(remaining), !finished);
        }

        /** What restoring the armed rules left undone. */
        private final class Restoration {
            final List<Throwable> failures;
            final List<RuleId> unrestored;
            final boolean timedOut;

            Restoration(List<Throwable> failures, List<RuleId> unrestored, boolean timedOut) {
                this.failures = failures;
                this.unrestored = unrestored;
                this.timedOut = timedOut;
            }

            boolean clean() {
                return failures.isEmpty() && !timedOut && unrestored.isEmpty();
            }

            String describe() {
                StringBuilder text = new StringBuilder("still armed: ").append(unrestored);
                if (timedOut) {
                    text.append("; the backend did not answer within ").append(cleanupTimeout);
                }
                for (Throwable failure : failures) {
                    text.append("; ").append(failure.getClass().getSimpleName()).append(": ").append(failure.getMessage());
                }
                return text.toString();
            }

            /** The outcome the run reached, with the failed restoration noted; never one that reads as a pass. */
            ScenarioOutcome annotate(ScenarioOutcome outcome) {
                String note = "; the rules the run armed could not be restored: " + describe();
                if (timedOut) {
                    // An unresolved cleanup call is infrastructure failure even when a behavioural deadline
                    // or cancellation had already ended the scenario. Keep that original cause as a diagnostic.
                    return new ScenarioOutcome.InfrastructureError("original outcome: " + Run.this.describe(outcome) + note,
                            diagnosticAssertions(outcome));
                }
                if (outcome instanceof ScenarioOutcome.Invalid invalid) {
                    return new ScenarioOutcome.Invalid(invalid.detail() + note);
                }
                if (outcome instanceof ScenarioOutcome.Cancelled cancelled) {
                    return new ScenarioOutcome.Cancelled(cancelled.detail() + note, cancelled.assertions());
                }
                if (outcome instanceof ScenarioOutcome.InfrastructureError error) {
                    return new ScenarioOutcome.InfrastructureError(error.detail() + note, error.assertions());
                }
                if (outcome instanceof ScenarioOutcome.Failed failed) {
                    return new ScenarioOutcome.Failed(failed.reason(), failed.assertions(), failed.detail() + note);
                }
                // A pass whose cleanup failed is not a pass; the facts it asserted stay as a diagnostic.
                return new ScenarioOutcome.InfrastructureError("the run ended " + outcome.getClass().getSimpleName()
                        + note, outcome instanceof ScenarioOutcome.Passed passed ? passed.assertions() : List.of());
            }
        }

        private static String child(String prefix, int index) {
            return prefix.isEmpty() ? Integer.toString(index) : prefix + "." + index;
        }

        /** Declares the steps a run will certainly consider, so a step that is never reached is reported as such. */
        private void declare(String prefix, List<Step> steps) {
            for (int i = 0; i < steps.size(); i++) {
                String path = child(prefix, i + 1);
                Step step = steps.get(i);
                progress.declare(path, Steps.kind(step));
                if (step instanceof Step.Witness witness && witness.timing() == Step.WitnessTiming.AFTER_WORKLOAD) {
                    deferredOrder.add(path);
                }
                if (step instanceof Step.Parallel parallel) {
                    for (Step.Branch branch : parallel.branches()) {
                        declare(path + "." + branch.name(), branch.steps());
                    }
                } else if (step instanceof Step.Conditional conditional) {
                    declare(path + ".then", conditional.then());
                    declare(path + ".else", conditional.otherwise());
                }
            }
        }

        /** Runs {@code steps} in order. The deadline and cancellation are checked after every one. */
        private void sequence(String prefix, List<Step> steps, Scope scope) {
            for (int i = 0; i < steps.size(); i++) {
                String path = child(prefix, i + 1);
                execute(path, steps.get(i), scope);
                failIfUnreliable();
                requireRunning("step " + path);
            }
        }

        private void execute(String path, Step step, Scope scope) {
            requireWorkOpen(path);
            progress.start(path);
            try {
                requireRunning("before step " + path);
                dispatch(path, step, scope);
                requireWorkOpen(path);
                requireRunning("step " + path);
                if (!(step instanceof Step.Witness witness && witness.timing() == Step.WitnessTiming.AFTER_WORKLOAD)) {
                    progress.end(path, StepStatus.COMPLETED, "");
                }
            } catch (Abort abort) {
                progress.end(path, abort.outcome instanceof ScenarioOutcome.Cancelled ? StepStatus.CANCELLED : StepStatus.FAILED,
                        describe(abort.outcome));
                throw abort;
            } catch (BackendError error) {
                ScenarioOutcome outcome = ClusterGate.failed(error, ClusterGate.Stage.RUN);
                progress.end(path, outcome instanceof ScenarioOutcome.Cancelled ? StepStatus.CANCELLED : StepStatus.FAILED,
                        describe(outcome));
                throw error;
            } catch (RuntimeException | Error failure) {
                progress.end(path, StepStatus.FAILED, failure.getClass().getSimpleName() + ": " + failure.getMessage());
                throw failure;
            }
        }

        /** Cancellation survives a foreign operation that consumes its thread's interrupt. */
        private void requireWorkOpen(String path) {
            if (actors.sealed(RunActors.Role.WORK)) {
                throw new Abort(new ScenarioOutcome.Cancelled("run actor scope stopped at step " + path));
            }
        }

        private String describe(ScenarioOutcome outcome) {
            if (outcome instanceof ScenarioOutcome.Cancelled cancelled) {
                return cancelled.detail();
            } else if (outcome instanceof ScenarioOutcome.InfrastructureError error) {
                return error.detail();
            } else if (outcome instanceof ScenarioOutcome.Invalid invalid) {
                return invalid.detail();
            } else if (outcome instanceof ScenarioOutcome.Failed failed) {
                return failed.detail();
            }
            return outcome.getClass().getSimpleName();
        }

        private void dispatch(String path, Step step, Scope scope) {
            if (step instanceof Step.StartWorkload) {
                requireRunning("before workload activation");
                startWorkload();
            } else if (step instanceof Step.AwaitWorkload) {
                completedWorkload = awaitWorkload();
            } else if (step instanceof Step.AwaitWorkloadCheckpoint checkpoint) {
                awaitCheckpoint(checkpoint.name());
            } else if (step instanceof Step.ResumeWorkload resume) {
                resumeCheckpoint(resume.name());
            } else if (step instanceof Step.Inject inject) {
                // Tracked before the call: an arm that throws is effect-unknown, so restore() disarms it by its id.
                this.armed.add(inject.rule().id());
                ArmedRule acknowledged = session.faults().arm(inject.rule());
                injected.add(inject.rule());
                requireArmed(path, inject.rule().id(), acknowledged);
            } else if (step instanceof Step.AwaitPartitionProgress progress) {
                awaitPartitionProgress(progress,scope.iterations());
            } else if (step instanceof Step.AwaitConnectionRejection rejection) {
                awaitConnectionRejection(rejection,scope.iterations());
            } else if (step instanceof Step.AwaitGroupEmpty empty) {
                awaitGroupEmpty(empty,scope.iterations());
            } else if (step instanceof Step.AwaitTransactionExpiry expiry) {
                awaitTransactionExpiry(expiry,scope.iterations());
            } else if (step instanceof Step.AwaitIncrementalFetch fetch) {
                long now=time.nanoTime();
                long limit=now+Math.min(Math.max(0L,deadline-now),fetch.timeout().toNanos());
                long frontier;
                signal.lock.lock();
                try {
                    var prefix=trace.events();
                    frontier=prefix.isEmpty()?0:prefix.get(prefix.size()-1).sequence();
                    if(fetch.afterWitness().isPresent()) {
                        var anchor=witnesses.get(fetch.afterWitness().orElseThrow());
                        if(anchor==null || !anchor.guarantee().satisfies(ConsistencyGuarantee.AT_LEAST_FRONTIER) || anchor.frontier().isEmpty())
                            throw new Abort(new ScenarioOutcome.Invalid("missing or unordered Fetch wait anchor"));
                        frontier=anchor.frontier().getAsLong();
                    }
                } finally { signal.lock.unlock(); }
                final long after=frontier;
                await("step " + path + " (incremental Fetch on broker " + fetch.broker() + ", minimum connections " + fetch.minimumConnections() + ")",
                        () -> studio.goodlabs.kafka.kestrel.domain.event.FetchSessionEvidence.incrementalOn(trace.events(),fetch.broker(),after,fetch.minimumConnections(),fetch.minimumForgotten()).orElse(null),limit);
            } else if(step instanceof Step.AwaitFaultMatched fault){
                long now=time.nanoTime(),limit=now+Math.min(Math.max(0L,deadline-now),fault.timeout().toNanos());
                await("step "+path+" (AwaitFaultMatched "+fault.rule()+")",()->trace.matchOf(fault.rule(),0).orElse(null),limit);
            } else if (step instanceof Step.AwaitFaultApplied fault) {
                long now = time.nanoTime();
                long remaining = Math.max(0L, deadline - now);
                long limit = now + Math.min(remaining, fault.timeout().toNanos());
                await("step " + path + " (AwaitFaultApplied " + fault.rule() + ")", () -> trace.appliedOf(fault.rule()).orElse(null), limit);
            } else if (step instanceof Step.AwaitHold hold) {
                if(hold.responseWithheldTimeout().isPresent()) {
                    long now=time.nanoTime();long remaining=Math.max(0L,deadline-now);
                    long limit=now+Math.min(remaining,hold.responseWithheldTimeout().orElseThrow().toNanos());
                    await("step " + path + " (ResponseWithheld " + hold.rule() + ")", () -> trace.events().stream()
                            .filter(ScenarioEvent.ResponseWithheld.class::isInstance).map(ScenarioEvent.ResponseWithheld.class::cast)
                            .filter(h -> h.ruleId().equals(hold.rule())).findFirst().orElse(null),limit);
                } else await("step " + path + " (AwaitHold " + hold.rule() + ")", () -> trace.appliedOf(hold.rule()).orElse(null));
            } else if (step instanceof Step.DisarmFault disarm) {
                // Keep the id in cleanup until absence is acknowledged; unresolved mutations abort.
                Disarming.toAbsence(session.faults(), disarm.rule());
                armed.remove(disarm.rule());
            } else if (step instanceof Step.ReleaseHold release) {
                releaseHold(path, release);
            } else if(step instanceof Step.PlaceGroupAwayFromShare place){
                placeGroupAwayFromShare(place);
            } else if (step instanceof Step.PlaceTransactionCoordinator place) {
                placeCoordinator(place.request(),place.move(),place.broker(),snapshot->studio.goodlabs.kafka.kestrel.domain.state.GroupPlacement.currentTransaction(snapshot,place.transactionalId(),place.broker()));
            } else if (step instanceof Step.PlaceGroupCoordinator place) {
                placeGroupCoordinator(place);
            } else if (step instanceof Step.Mutate mutate) {
                session.mutations().execute(mutate.mutation());
            } else if (step instanceof Step.PrepareObservation prepare) {
                prepareObservation(path, prepare);
            } else if (step instanceof Step.AwaitObservation await) {
                awaitObservation(path, await);
            } else if (step instanceof Step.Witness witness) {
                if (witness.timing() == Step.WitnessTiming.AFTER_WORKLOAD) {
                    afterWorkload.put(path, witness);
                } else {
                    takeWitness(witness, scope.iterations());
                }
            } else if (step instanceof Step.Parallel parallel) {
                parallel(path, parallel, scope);
            } else if (step instanceof Step.Conditional conditional) {
                conditional(path, conditional, scope);
            } else if (step instanceof Step.Repeat repeat) {
                repeat(path, repeat, scope);
            } else if (step instanceof Step.Barrier barrier) {
                barrier(path, barrier, scope);
            } else if (step instanceof Step.AwaitSignal await) {
                awaitSignal(path, await);
            } else {
                throw new Abort(new ScenarioOutcome.InfrastructureError("step " + path + " has a kind the runner "
                        + "does not know: " + step.getClass().getName()));
            }
        }

        private Map<String, StateSnapshot> taken() {
            synchronized (witnesses) {
                return new java.util.TreeMap<>(witnesses);
            }
        }

        /** Decides a condition on the witnesses taken, or ends the run: what cannot be decided never selects a branch. */
        private boolean decide(String who, Condition condition) {
            try {
                return condition.test(taken());
            } catch (Condition.Undecidable undecidable) {
                String text = who + " cannot be decided: " + undecidable.getMessage();
                throw new Abort(undecidable.infrastructure()
                        ? new ScenarioOutcome.InfrastructureError(text)
                        : new ScenarioOutcome.Invalid(text));
            }
        }

        private void conditional(String path, Step.Conditional conditional, Scope scope) {
            boolean holds = decide("conditional " + conditional.name(), conditional.condition());
            progress.skipBelow(path + (holds ? ".else" : ".then"));
            sequence(path + (holds ? ".then" : ".else"), holds ? conditional.then() : conditional.otherwise(), scope);
        }

        private void repeat(String path, Step.Repeat repeat, Scope scope) {
            for (int k = 1; k <= repeat.maxIterations(); k++) {
                String iteration = path + ".i" + k;
                declare(iteration, repeat.body());
                sequence(iteration, repeat.body(), scope.inIteration(k));
                if (repeat.until().isPresent() && decide("repetition " + repeat.name(), repeat.until().get())) {
                    return;
                }
            }
            if (repeat.until().isPresent()) {
                throw new Abort(new ScenarioOutcome.Failed(FailureReason.RETRIES_EXHAUSTED, List.of(), "repetition " + repeat.name()
                        + " used all " + repeat.maxIterations() + " iterations and its condition never held"));
            }
        }

        private void barrier(String path, Step.Barrier barrier, Scope scope) {
            if (scope.group() == null) {
                throw new Abort(new ScenarioOutcome.InfrastructureError("step " + path + " is a barrier outside a parallel step"));
            }
            try {
                scope.group().arrive(barrier.name(), scope.branch(), deadline);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new Abort(new ScenarioOutcome.Cancelled("cancelled while waiting at barrier " + barrier.name()), true);
            } catch (TimeoutException e) {
                throw new Abort(new ScenarioOutcome.Failed(FailureReason.DEADLINE_EXCEEDED, List.of(),
                        "the deadline of " + scenario.deadline() + " passed while waiting at barrier " + barrier.name()));
            } catch (IllegalStateException broken) {
                throw new Abort(new ScenarioOutcome.Cancelled("barrier " + barrier.name() + " can no longer be released: a branch "
                        + "that names it ended without reaching it"), true);
            }
        }

        private void awaitSignal(String path, Step.AwaitSignal step) {
            while (true) {
                long left = deadline - time.nanoTime();
                if (left <= 0) {
                    throw new Abort(new ScenarioOutcome.Failed(FailureReason.DEADLINE_EXCEEDED, List.of(),
                            "the deadline of " + scenario.deadline() + " passed while waiting for external signal " + step.name()));
                }
                try {
                    if (signals.await(step.name(), Duration.ofNanos(Math.min(left, 200_000_000L)))) {
                        return;
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new Abort(new ScenarioOutcome.Cancelled("cancelled while waiting for external signal " + step.name()));
                }
                failIfUnreliable();
            }
        }

        /** What one branch ended with. */
        private static final class BranchEnd {
            Abort abort;
            Throwable unexpected;
        }

        /**
         * Runs the branches on threads of their own and joins every one before the step ends. Only WAIT_ALL is valid:
         * sibling failure cannot erase a competing verdict. The run's own interrupt (a cancellation) interrupts them all and the
         * join is then bounded by the cleanup timeout. What the step reports is chosen by a fixed precedence among the
         * branches' own failures (a cancellation, then infrastructure, then a failed scenario, then an invalid one; the
         * branch listed first among equals), never by which branch happened to end first. A broken barrier induces cancellation.
         */
        private void parallel(String path, Step.Parallel parallel, Scope scope) {
            BarrierGroup group = new BarrierGroup(parallel, time);
            int n = parallel.branches().size();
            BranchEnd[] ends = new BranchEnd[n];
            Thread[] threads = new Thread[n];
            List<RunActors.Actor> branches = new ArrayList<>();
            for (int i = 0; i < n; i++) {
                int index = i;
                Step.Branch branch = parallel.branches().get(i);
                BranchEnd end = new BranchEnd();
                ends[i] = end;
                RunActors.Actor actor = actors.create(RunActors.Role.WORK, "kestrel-branch-" + path + "." + branch.name(), () -> {
                    try {
                        sequence(path + "." + branch.name(), branch.steps(), new Scope(group, index, scope.iterations()));
                    } catch (Abort abort) {
                        end.abort = abort;
                    } catch (RuntimeException | Error failure) {
                        end.unexpected = failure;
                    } finally {
                        group.ended(index, branch);
                    }
                });
                branches.add(actor);
                threads[i] = actor.thread;
            }
            actors.start(branches);
            boolean cancelled = false;
            long stopBy = deadlineFrom(deadline, cleanupTimeout);
            for (RunActors.Actor branch : branches) {
                Thread thread = branch.thread;
                while (thread.isAlive()) {
                    try {
                        if (cancelled) {
                            if (stopBy - System.nanoTime() <= 0) break;
                            TimeSource.system().joinUntil(thread, stopBy);
                        } else {
                            if (!branch.finished()) branch.awaitCompletion(stopBy);
                            if (!branch.finished()) break;
                            // Logical completion does not establish physical thread death.
                            long joinBy = deadlineFrom(System.nanoTime(), cleanupTimeout);
                            while (thread.isAlive() && joinBy - System.nanoTime() > 0) {
                                TimeSource.system().joinUntil(thread, joinBy);
                            }
                            if (thread.isAlive()) break;
                        }
                    } catch (InterruptedException e) {
                        if (!cancelled) {
                            if (Thread.currentThread() == owner) {
                                // The outer run owns every descendant; do not spend a logical-time budget
                                // joining only the immediate children of a cancelled root.
                                actors.requestStop(RunActors.Role.WORK);
                                Thread.currentThread().interrupt();
                                throw new Abort(new ScenarioOutcome.Cancelled("cancelled while the branches of " + parallel.name() + " ran"));
                            }
                            cancelled = true;
                            stopBy = deadlineFrom(System.nanoTime(), cleanupTimeout);
                            for (Thread each : threads) each.interrupt();
                        }
                    }
                }
            }
            boolean stuck = java.util.Arrays.stream(threads).anyMatch(Thread::isAlive);
            if (cancelled) {
                Thread.currentThread().interrupt();
                throw new Abort(stuck
                        ? new ScenarioOutcome.InfrastructureError("cancelled, and a branch of " + parallel.name()
                                + " did not stop within " + cleanupTimeout)
                        : new ScenarioOutcome.Cancelled("cancelled while the branches of " + parallel.name() + " ran"));
            }
            if (stuck) {
                if (Thread.currentThread() == owner) actors.requestStop(RunActors.Role.WORK);
                else for (Thread each : threads) each.interrupt();
                throw new Abort(new ScenarioOutcome.InfrastructureError("a branch of " + parallel.name()
                        + " did not terminate by the scenario deadline plus " + cleanupTimeout));
            }
            decisive(ends);
        }

        /** Throws what ends the parallel step, if any branch ended badly; returns when every branch completed. */
        private void decisive(BranchEnd[] ends) {
            int bestRank = Integer.MAX_VALUE;
            Abort best = null;
            Throwable unexpected = null;
            Abort inducedOnly = null;
            for (BranchEnd end : ends) {
                if (end.unexpected != null) {
                    // Classify for comparison only. The winning original throwable must survive
                    // through nested composition and restoration, including suppressed diagnostics.
                    int rank = rank(end.unexpected instanceof BackendError error
                            ? ClusterGate.failed(error, ClusterGate.Stage.RUN) : null);
                    if (rank < bestRank) {
                        bestRank = rank;
                        best = null;
                        unexpected = end.unexpected;
                    }
                } else if (end.abort != null) {
                    boolean induced = end.abort.induced;
                    if (induced) {
                        if (inducedOnly == null) {
                            inducedOnly = end.abort;
                        }
                        continue;
                    }
                    int rank = rank(end.abort.outcome);
                    if (rank < bestRank) {
                        bestRank = rank;
                        best = end.abort;
                        unexpected = null;
                    }
                }
            }
            if (unexpected != null) {
                if (unexpected instanceof RuntimeException runtime) {
                    throw runtime;
                }
                throw (Error) unexpected;
            }
            if (best != null) {
                throw best;
            }
            if (inducedOnly != null) {
                throw inducedOnly;
            }
        }

        /** Lower is more decisive: cancelled, then infrastructure (and an unexpected failure), failed, invalid. */
        private int rank(ScenarioOutcome outcome) {
            if (outcome == null || outcome instanceof ScenarioOutcome.InfrastructureError) {
                return 1;
            } else if (outcome instanceof ScenarioOutcome.Cancelled) {
                return 0;
            } else if (outcome instanceof ScenarioOutcome.Failed) {
                return 2;
            } else if (outcome instanceof ScenarioOutcome.Invalid) {
                return 3;
            }
            return 4;
        }

        /**
         * Reads one witness on the open session and keeps it. The record is the backend's answer as given: the
         * runner places nothing against the trace by a frontier of its own. An answer that is not what was
         * asked (another kind of query, or a weaker guarantee than the step required) is a backend defect, and
         * a refusal propagates as the typed error it is.
         */
        private void completeDeferredWitness(String path, Step.Witness witness) {
            try {
                requireRunning("before deferred witness " + witness.name());
                takeWitness(witness, "");
                requireRunning("deferred witness " + witness.name());
                progress.end(path, StepStatus.COMPLETED, "");
            } catch (Abort abort) {
                progress.end(path, abort.outcome instanceof ScenarioOutcome.Cancelled ? StepStatus.CANCELLED : StepStatus.FAILED,
                        describe(abort.outcome));
                throw abort;
            } catch (BackendError error) {
                ScenarioOutcome outcome = ClusterGate.failed(error, ClusterGate.Stage.RUN);
                progress.end(path, outcome instanceof ScenarioOutcome.Cancelled ? StepStatus.CANCELLED : StepStatus.FAILED,
                        describe(outcome));
                throw error;
            } catch (RuntimeException | Error failure) {
                progress.end(path, StepStatus.FAILED, failure.getClass().getSimpleName() + ": " + failure.getMessage());
                throw failure;
            }
        }

        private void placeGroupAwayFromShare(Step.PlaceGroupAwayFromShare place){
            try{
                var before=studio.goodlabs.kafka.kestrel.domain.state.SharePlacement.from(place.key(),session.state().snapshot(place.request()));
                int destination=before.distinctDestination();requireRunning("share placement");failIfUnreliable();
                if(destination!=before.group())session.mutations().execute(place.move(destination));
                requireRunning("share placement confirmation");failIfUnreliable();
                before.confirm(studio.goodlabs.kafka.kestrel.domain.state.SharePlacement.from(place.key(),session.state().snapshot(place.request())),destination);
            }catch(IllegalArgumentException invalid){throw new Abort(new ScenarioOutcome.InfrastructureError("share placement: "+invalid.getMessage()));}
        }

        private void placeGroupCoordinator(Step.PlaceGroupCoordinator place) {
            placeCoordinator(place.request(),place.move(),place.broker(),snapshot->studio.goodlabs.kafka.kestrel.domain.state.GroupPlacement.current(snapshot,place.group(),place.broker()));
        }

        private void placeCoordinator(studio.goodlabs.kafka.kestrel.domain.state.StateRequest request,studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation move,int broker,java.util.function.ToIntFunction<StateSnapshot> read) {
            int initial;
            try {initial=read.applyAsInt(session.state().snapshot(request));}
            catch(IllegalArgumentException invalid){throw new Abort(new ScenarioOutcome.InfrastructureError("coordinator placement premise: "+invalid.getMessage()));}
            requireRunning("coordinator placement");failIfUnreliable();
            if(initial!=broker)session.mutations().execute(move);
            requireRunning("coordinator placement confirmation");failIfUnreliable();
            int actual;
            try {actual=read.applyAsInt(session.state().snapshot(request));}
            catch(IllegalArgumentException invalid){throw new Abort(new ScenarioOutcome.InfrastructureError("coordinator placement confirmation: "+invalid.getMessage()));}
            if(actual!=broker)throw new Abort(new ScenarioOutcome.InfrastructureError("coordinator placement did not establish requested broker"));
        }

        private void awaitPartitionProgress(Step.AwaitPartitionProgress step,String iterations) {
            var prior=witnesses.get(step.priorWitness());long now=time.nanoTime(),limit=now+Math.min(Math.max(0L,deadline-now),step.timeout().toNanos());
            while(true){
                requireRunning("partition progress wait");failIfUnreliable();
                if(limit-time.nanoTime()<=0)throw new Abort(new ScenarioOutcome.Failed(FailureReason.DEADLINE_EXCEEDED,List.of(),"partition progress did not arrive within "+step.timeout()));
                var snapshot=session.state().snapshot(step.request());requireRunning("partition progress read");failIfUnreliable();
                if(limit-time.nanoTime()<=0)throw new Abort(new ScenarioOutcome.Failed(FailureReason.DEADLINE_EXCEEDED,List.of(),"partition progress read arrived after deadline"));
                boolean reached;signal.lock.lock();try {reached=studio.goodlabs.kafka.kestrel.domain.state.PartitionProgress.reached(prior,snapshot,step.partition(),step.expectedEnd(),step.api(),step.broker(),trace.events());}
                catch(IllegalArgumentException invalid){throw new Abort(new ScenarioOutcome.InfrastructureError("partition progress evidence: "+invalid.getMessage()));}finally{signal.lock.unlock();}
                if(reached){witnesses.put(step.name(),snapshot);if(!iterations.isEmpty())witnesses.put(step.name()+iterations,snapshot);return;}
                signal.lock.lock();try{signal.awaitUntil(Math.min(limit,time.nanoTime()+Duration.ofMillis(150).toNanos()));}catch(InterruptedException interrupted){Thread.currentThread().interrupt();throw new Abort(new ScenarioOutcome.Cancelled("cancelled during partition progress wait"));}finally{signal.lock.unlock();}
            }
        }

        private void awaitConnectionRejection(Step.AwaitConnectionRejection step,String iterations) {
            var prior=witnesses.get(step.priorWitness());
            try {studio.goodlabs.kafka.kestrel.domain.state.ConnectionRejectionEvidence.delta(prior,prior,step.broker());}
            catch(IllegalArgumentException invalid){throw new Abort(new ScenarioOutcome.InfrastructureError("connection rejection premise: "+invalid.getMessage()));}
            long now=time.nanoTime(),limit=now+Math.min(Math.max(0L,deadline-now),step.timeout().toNanos());
            while(true){
                requireRunning("connection rejection wait");failIfUnreliable();
                if(limit-time.nanoTime()<=0)throw new Abort(new ScenarioOutcome.Failed(FailureReason.DEADLINE_EXCEEDED,List.of(),"no sufficient refused connections within "+step.timeout()));
                var snapshot=session.state().snapshot(step.request());requireRunning("connection accounting read");failIfUnreliable();
                if(limit-time.nanoTime()<=0)throw new Abort(new ScenarioOutcome.Failed(FailureReason.DEADLINE_EXCEEDED,List.of(),"connection accounting arrived after deadline"));
                long delta;
                try{delta=studio.goodlabs.kafka.kestrel.domain.state.ConnectionRejectionEvidence.delta(prior,snapshot,step.broker());}
                catch(IllegalArgumentException invalid){throw new Abort(new ScenarioOutcome.InfrastructureError("connection rejection evidence: "+invalid.getMessage()));}
                if(delta>=step.minimum()){witnesses.put(step.name(),snapshot);if(!iterations.isEmpty())witnesses.put(step.name()+iterations,snapshot);return;}
                signal.lock.lock();try{signal.awaitUntil(Math.min(limit,time.nanoTime()+Duration.ofMillis(150).toNanos()));}catch(InterruptedException interrupted){Thread.currentThread().interrupt();throw new Abort(new ScenarioOutcome.Cancelled("cancelled during connection rejection wait"));}finally{signal.lock.unlock();}
            }
        }

        private void awaitGroupEmpty(Step.AwaitGroupEmpty step,String iterations) {
            var prior=witnesses.get(step.priorWitness());
            if(prior==null || !step.request().query().equals(prior.query()) || prior.frontier().isEmpty() || !prior.guarantee().satisfies(step.request().minimum()) || !(prior.answer() instanceof StateAnswer.Present p) || !(p.value() instanceof studio.goodlabs.kafka.kestrel.domain.state.StateValue.GroupStateValue initial) || !initial.exists() || initial.members().size()!=1)
                throw new Abort(new ScenarioOutcome.InfrastructureError("empty group wait lacks a witnessed sole member"));
            long now=time.nanoTime(),limit=now+Math.min(Math.max(0L,deadline-now),step.timeout().toNanos());
            while(true){
                requireRunning("empty group wait");failIfUnreliable();
                if(limit-time.nanoTime()<=0)throw new Abort(new ScenarioOutcome.Failed(FailureReason.DEADLINE_EXCEEDED,List.of(),"group did not expire within "+step.timeout()));
                var snapshot=session.state().snapshot(step.request());requireRunning("group state read");failIfUnreliable();
                if(limit-time.nanoTime()<=0)throw new Abort(new ScenarioOutcome.Failed(FailureReason.DEADLINE_EXCEEDED,List.of(),"group state arrived after deadline"));
                if(snapshot==null || !step.request().query().equals(snapshot.query()) || snapshot.frontier().isEmpty() || !snapshot.guarantee().satisfies(step.request().minimum()) || snapshot.frontier().getAsLong()<prior.frontier().getAsLong() || !(snapshot.answer() instanceof StateAnswer.Present state) || !(state.value() instanceof studio.goodlabs.kafka.kestrel.domain.state.StateValue.GroupStateValue group))throw new Abort(new ScenarioOutcome.InfrastructureError("missing or unordered group state during expiry"));
                if(group.members().isEmpty()){
                    witnesses.put(step.name(),snapshot);if(!iterations.isEmpty())witnesses.put(step.name()+iterations,snapshot);return;
                }
                if(group.members().size()!=1 || !group.members().get(0).memberId().equals(initial.members().get(0).memberId()))throw new Abort(new ScenarioOutcome.Failed(FailureReason.ASSERTION_FAILED,List.of(),"unexpected membership before expiry"));
                signal.lock.lock();try{signal.awaitUntil(Math.min(limit,time.nanoTime()+Duration.ofMillis(150).toNanos()));}catch(InterruptedException interrupted){Thread.currentThread().interrupt();throw new Abort(new ScenarioOutcome.Cancelled("cancelled during group expiry wait"));}finally{signal.lock.unlock();}
            }
        }

        private void awaitTransactionExpiry(Step.AwaitTransactionExpiry step,String iterations) {
            var query=new studio.goodlabs.kafka.kestrel.domain.state.StateQuery.TransactionState(step.transactionalId());
            studio.goodlabs.kafka.kestrel.domain.state.StateValue.TransactionStateValue initial;
            try {
                initial=studio.goodlabs.kafka.kestrel.domain.state.TransactionExpiryEvidence.initial(witnesses.get(step.priorWitness()),query,step.expectedTimeoutMillis());
            } catch (IllegalArgumentException invalid) {
                throw new Abort(new ScenarioOutcome.InfrastructureError("transaction expiry premise: " + invalid.getMessage()));
            }
            long now=time.nanoTime();
            long limit=now+Math.min(Math.max(0L,deadline-now),step.timeout().toNanos());
            while (true) {
                requireRunning("transaction expiry wait"); failIfUnreliable();
                if (limit-time.nanoTime()<=0) throw new Abort(new ScenarioOutcome.Failed(FailureReason.DEADLINE_EXCEEDED,List.of(),"broker did not end transaction " + step.transactionalId() + " within " + step.timeout()));
                StateSnapshot snapshot=session.state().snapshot(step.request());
                requireRunning("transaction state read"); failIfUnreliable();
                if (limit-time.nanoTime()<=0) throw new Abort(new ScenarioOutcome.Failed(FailureReason.DEADLINE_EXCEEDED,List.of(),"transaction state arrived after expiry deadline"));
                boolean expired;
                try { expired=studio.goodlabs.kafka.kestrel.domain.state.TransactionExpiryEvidence.expired(initial,snapshot,query); }
                catch (IllegalArgumentException invalid) { throw new Abort(new ScenarioOutcome.InfrastructureError("transaction expiry evidence: " + invalid.getMessage())); }
                if (expired) {
                    witnesses.put(step.name(),snapshot);
                    if (!iterations.isEmpty()) witnesses.put(step.name()+iterations,snapshot);
                    return;
                }
                signal.lock.lock();
                try { signal.awaitUntil(Math.min(limit,time.nanoTime()+Duration.ofMillis(150).toNanos())); }
                catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); throw new Abort(new ScenarioOutcome.Cancelled("cancelled during transaction expiry wait")); }
                finally { signal.lock.unlock(); }
            }
        }

        private void takeWitness(Step.Witness step, String iterations) {
            StateSnapshot snapshot = session.state().snapshot(step.request());
            if (snapshot == null) {
                throw new Abort(new ScenarioOutcome.InfrastructureError(
                        "witness " + step.name() + ": the backend answered nothing, which is neither a state nor a refusal"));
            }
            if (!snapshot.query().equals(step.request().query())) {
                throw new Abort(new ScenarioOutcome.InfrastructureError("witness " + step.name() + ": the backend answered a "
                        + snapshot.query().kind() + " query to a " + step.request().query().kind() + " request"));
            }
            if (!snapshot.guarantee().satisfies(step.request().minimum())) {
                throw new Abort(new ScenarioOutcome.InfrastructureError("witness " + step.name() + ": the backend answered with a "
                        + "weaker guarantee (" + snapshot.guarantee() + ") than the step required ("
                        + step.request().minimum() + "); a backend refuses what it cannot substantiate and does not weaken it"));
            }
            witnesses.put(step.name(), snapshot);
            if (!iterations.isEmpty()) {
                witnesses.put(step.name() + iterations, snapshot);
            }
        }

        /**
         * What an evidence assertion needs of the witnesses, checked on the complete run before any assertion is
         * evaluated. Evidence that is missing, refused or too weak is never an absence of the thing it would show:
         * a witness that was unavailable is an infrastructure error, the rest cannot be verified as described.
         */
        private Optional<ScenarioOutcome> evidenceProblem(List<Assertion> assertions) {
            Optional<ScenarioOutcome> invalid = Optional.empty();
            for (Assertion assertion : assertions) {
                if (!(assertion instanceof EvidenceAssertion evidence)) {
                    continue;
                }
                for (EvidenceAssertion.WitnessRequirement need : evidence.witnesses()) {
                    StateSnapshot taken = witnesses.get(need.name());
                    String who = "assertion " + assertion.name() + " reads witness " + need.name();
                    if (taken == null) {
                        invalid = invalid.or(() -> Optional.of(new ScenarioOutcome.Invalid(who + " and no step took it")));
                    } else if (!taken.query().kind().equals(need.kind())) {
                        invalid = invalid.or(() -> Optional.of(new ScenarioOutcome.Invalid(who + " as a " + need.kind()
                                + ", but the step took a " + taken.query().kind())));
                    } else if (taken.answer() instanceof StateAnswer.Unavailable unavailable) {
                        return Optional.of(new ScenarioOutcome.InfrastructureError(who + ", which the backend answered "
                                + "unavailable (" + unavailable.reason() + "): the state could not be established, so the "
                                + "assertion cannot be decided"));
                    } else if (taken.answer() instanceof StateAnswer.Unsupported unsupported) {
                        invalid = invalid.or(() -> Optional.of(new ScenarioOutcome.Invalid(who + ", which the backend "
                                + "answered unsupported (" + unsupported.reason() + "): the scenario cannot be verified as described")));
                    } else if (!taken.guarantee().satisfies(need.minimum())) {
                        invalid = invalid.or(() -> Optional.of(new ScenarioOutcome.Invalid(who + " with at least the ordering "
                                + need.minimum() + ", but the witness gives " + taken.guarantee()
                                + (taken.frontier().isEmpty() ? " (the backend supplied no frontier)" : "")
                                + ": it cannot be placed against the trace as the assertion needs")));
                    }
                }
            }
            return invalid;
        }

        private void requireArmed(String number, RuleId expected, ArmedRule armed) {
            if (armed == null || !expected.equals(armed.id())) {
                throw new Abort(new ScenarioOutcome.InfrastructureError("step " + number + " armed rule " + expected
                        + " and the backend acknowledged " + (armed == null ? "nothing" : armed.id())));
            }
        }

        /**
         * Waits until the hold the rule made is established (its FaultApplied was observed, bounded by the deadline),
         * then releases it. The outcome is not judged here: a hold the connection already took (a discard) is what the
         * trace and the assertions say, and a release is never retried.
         */
        private void releaseHold(String number, Step.ReleaseHold release) {
            await("step " + number + " (ReleaseHold " + release.rule() + ")", () -> trace.appliedOf(release.rule()).orElse(null));
            if(release.peerCloseTimeout().isPresent()){
                long now=time.nanoTime(),limit=now+Math.min(Math.max(0L,deadline-now),release.peerCloseTimeout().get().toNanos());
                var held=await("step "+number+" (retained response)",()->trace.events().stream().filter(ScenarioEvent.ResponseWithheld.class::isInstance).map(ScenarioEvent.ResponseWithheld.class::cast).filter(x->x.ruleId().equals(release.rule())).findFirst().orElse(null),limit);
                var request=await("step "+number+" (held request)",()->trace.events().stream().filter(ScenarioEvent.RequestObserved.class::isInstance).map(ScenarioEvent.RequestObserved.class::cast).filter(x->x.requestId().equals(held.requestId())).findFirst().orElse(null),limit);
                if(request.connection().isEmpty() || request.responseAttributionUnknown())throw new Abort(new ScenarioOutcome.InfrastructureError("retained response has no attributable connection"));
                await("step "+number+" (held peer departure)",()->trace.events().stream().filter(ScenarioEvent.ConnectionClosed.class::isInstance).map(ScenarioEvent.ConnectionClosed.class::cast).filter(x->x.sequence()>held.sequence() && x.reason()==studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason.PEER && x.connection().equals(request.connection())).findFirst().orElse(null),limit);
                var outcomes=session.faults().release(release.rule());
                if(outcomes==null || outcomes.size()!=1 || !outcomes.get(0).hold().equals(held.holdId()) || !outcomes.get(0).request().equals(held.requestId()) || outcomes.get(0).state()!=studio.goodlabs.kafka.kestrel.domain.event.HoldState.RELEASED || outcomes.get(0).cause()!=studio.goodlabs.kafka.kestrel.domain.event.HoldCause.RELEASE_REQUESTED || outcomes.get(0).delivery().filter(x->x.outcome()==studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery.Outcome.PEER_CLOSED).isEmpty())throw new Abort(new ScenarioOutcome.Failed(FailureReason.ASSERTION_FAILED,List.of(),"retained answer must resolve after observed peer departure, without delivery"));
                return;
            }
            if (release.severCoordinatorWitness().isEmpty()) {
                session.faults().release(release.rule());
                return;
            }
            // The coordinator is independent backend state, not a guessed broker or the client's routing claim.
            var snapshot = taken().get(release.severCoordinatorWitness().get());
            if (snapshot == null || !(snapshot.answer() instanceof StateAnswer.Present present)
                    || !(present.value() instanceof studio.goodlabs.kafka.kestrel.domain.state.StateValue.TopologyValue topology)
                    || topology.coordinators().size() != 1 || topology.coordinators().get(0).coordinator() < 0)
                throw new Abort(new ScenarioOutcome.InfrastructureError("broker severance lacks a single established coordinator"));
            int broker = topology.coordinators().get(0).coordinator();
            var held = await("step " + number + " (held response)", () -> trace.events().stream()
                    .filter(ScenarioEvent.ResponseWithheld.class::isInstance).map(ScenarioEvent.ResponseWithheld.class::cast)
                    .filter(h -> h.ruleId().equals(release.rule())).findFirst().orElse(null));
            var request = await("step " + number + " (held request)", () -> trace.events().stream()
                    .filter(ScenarioEvent.RequestObserved.class::isInstance).map(ScenarioEvent.RequestObserved.class::cast)
                    .filter(r -> r.requestId().equals(held.requestId())).findFirst().orElse(null));
            if (request.broker() != broker || request.responseAttributionUnknown())
                throw new Abort(new ScenarioOutcome.InfrastructureError("held response cannot be attributed to the independently established coordinator"));
            session.mutations().execute(new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.CloseBrokerConnections(new studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId(broker)));
            var outcomes = session.faults().release(release.rule());
            if (outcomes == null || outcomes.size()!=1 || !outcomes.get(0).hold().equals(held.holdId())
                    || !outcomes.get(0).request().equals(held.requestId())
                    || outcomes.get(0).state()!=studio.goodlabs.kafka.kestrel.domain.event.HoldState.DISCARDED
                    || outcomes.get(0).cause()!=studio.goodlabs.kafka.kestrel.domain.event.HoldCause.CONNECTION_LOST)
                throw new Abort(new ScenarioOutcome.Failed(FailureReason.ASSERTION_FAILED,List.of(),"withheld response was not discarded with the coordinator connections"));
            var resolution = await("step " + number + " (discard proof)", () -> trace.events().stream()
                    .filter(ScenarioEvent.ResponseReleased.class::isInstance).map(ScenarioEvent.ResponseReleased.class::cast)
                    .filter(r -> r.holdId().equals(held.holdId())).findFirst().orElse(null));
            if (!resolution.requestId().equals(held.requestId()) || resolution.state()!=outcomes.get(0).state() || resolution.cause()!=outcomes.get(0).cause())
                throw new Abort(new ScenarioOutcome.InfrastructureError("hold resolution disagrees with the backend trace"));
        }

        private void prepareObservation(String number, Step.PrepareObservation prepare) {
            RuleId id = prepare.id();
            FaultRule observe = new FaultRule(id, prepare.selector(), RequestPhase.BEFORE_APPLY, new RuleAction.Observe());
            this.armed.add(id);
            ArmedRule acknowledged = session.faults().arm(observe);
            requireArmed(number, id, acknowledged);
            if (acknowledged.replayCursor().isEmpty()) {
                throw new Abort(new ScenarioOutcome.InfrastructureError("step " + number + " (PrepareObservation " + id
                        + ") was armed without a replay cursor, although observation was negotiated: a backend contract violation"));
            }
            observationCursors.put(id, acknowledged.replayCursor().getAsLong());
        }

        private void awaitObservation(String number, Step.AwaitObservation observation) {
            RuleId id = observation.id();
            Long cursor = observationCursors.get(id);
            if (cursor == null) {
                throw new Abort(new ScenarioOutcome.InfrastructureError("step " + number + " (AwaitObservation " + id
                        + ") has no acknowledged preparation"));
            }
            long now=time.nanoTime(); long limit=observation.timeout().map(t->now+Math.min(Math.max(0L,deadline-now),t.toNanos())).orElse(deadline);
            await("step " + number + " (AwaitObservation " + id + ")", () -> trace.matchOf(id, cursor).orElse(null),limit);
            // Observation rules are one-arming, non-consuming evidence. Restore them with the other owned rules.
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
            if (time.nanoTime() - deadline >= 0) {
                throw new Abort(new ScenarioOutcome.Failed(
                        FailureReason.DEADLINE_EXCEEDED,
                        List.of(),
                        "the deadline of " + scenario.deadline() + " had passed after " + after));
            }
        }

        private synchronized void startWorkload() {
            if (workload == null || workloadThread != null) {
                throw new Abort(new ScenarioOutcome.InfrastructureError("invalid workload activation state"));
            }
            workloadResult = new CompletableFuture<>();
            workloadResult.whenComplete((result, error) -> signal.signal());
            RunActors.Actor actor = actors.create(RunActors.Role.WORK, "kestrel-workload",
                    () -> {
                        try {
                            WorkloadObservations report = workload instanceof WorkloadDriver.Cooperative cooperative
                                    ? cooperative.run(session.bootstrapEndpoints(), new Checkpoints())
                                    : workload.run(session.bootstrapEndpoints());
                            signal.lock.lock();
                            try {
                                if (checkpointViolation != null || resumedCheckpoints != checkpointNames.size()) {
                                    throw new IllegalStateException(checkpointViolation != null ? checkpointViolation
                                            : "workload completed before all mandatory checkpoints resumed");
                                }
                                workloadResult.complete(report);
                            } finally {
                                signal.lock.unlock();
                            }
                        } catch (Throwable t) {
                            workloadResult.completeExceptionally(t);
                        }
                    });
            workloadThread = actor.thread;
            actors.start(List.of(actor));
        }

        /** Run-owned rendezvous: arrival is published before waiting, permission only after interventions. */
        private final class Checkpoints implements WorkloadDriver.Checkpoints {
            @Override public List<String> names() { return checkpointNames; }

            @Override public void checkpoint(String name) throws InterruptedException {
                signal.lock.lockInterruptibly();
                try {
                    if (checkpointsStopped) throw new InterruptedException("workload stopped");
                    if (Thread.currentThread() != workloadThread || checkpointViolation != null
                            || resumedCheckpoints >= checkpointNames.size()
                            || !checkpointNames.get(resumedCheckpoints).equals(name) || arrivedCheckpoint != null) {
                        checkpointViolation = "unexpected workload checkpoint " + name + " (wrong actor, order or duplicate)";
                        signal.publish();
                        throw new IllegalStateException(checkpointViolation);
                    }
                    int index = resumedCheckpoints;
                    arrivedCheckpoint = name;
                    signal.publish();
                    // The runner owns the scenario deadline. On timeout or failure it interrupts this actor;
                    // a checkpoint must never release itself because a timer or a spurious wakeup fired.
                    while (resumedCheckpoints == index && !checkpointsStopped && checkpointViolation == null) {
                        signal.awaitChange();
                    }
                    if (checkpointViolation != null) throw new IllegalStateException(checkpointViolation);
                    if (checkpointsStopped || Thread.currentThread().isInterrupted()) throw new InterruptedException("workload cancelled");
                } finally {
                    signal.lock.unlock();
                }
            }
        }

        private void awaitCheckpoint(String name) {
            await("workload checkpoint " + name, () -> name.equals(arrivedCheckpoint) ? Boolean.TRUE : null);
        }

        private void resumeCheckpoint(String name) {
            signal.lock.lock();
            try {
                failIfUnreliable();
                requireRunning("before resuming workload checkpoint " + name);
                if (checkpointsStopped || !name.equals(arrivedCheckpoint)) {
                    throw new Abort(new ScenarioOutcome.InfrastructureError("workload checkpoint not arrived: " + name));
                }
                arrivedCheckpoint = null;
                resumedCheckpoints++;
                signal.publish();
            } finally {
                signal.lock.unlock();
            }
        }

        /** Waits for the explicitly activated workload to finish and returns its non-null report. */
        private WorkloadObservations awaitWorkload() {
            if (workloadResult == null || completedWorkload != null) {
                throw new Abort(new ScenarioOutcome.InfrastructureError("invalid workload completion state"));
            }
            await("the workload to finish", () -> workloadResult.isDone() ? Boolean.TRUE : null);
            WorkloadObservations observations = workloadResult.join();
            // A published report is not a thread-termination boundary. Do not restore rules while its actor is alive.
            try {
                long joinBy = deadlineFrom(System.nanoTime(), cleanupTimeout);
                while (workloadThread.isAlive() && joinBy - System.nanoTime() > 0) {
                    TimeSource.system().joinUntil(workloadThread, joinBy);
                }
                if (workloadThread.isAlive()) {
                    throw new Abort(new ScenarioOutcome.InfrastructureError("workload reported completion but its actor did not terminate"));
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new Abort(new ScenarioOutcome.Cancelled("cancelled while joining the workload actor"));
            }
            requireRunning("joining the workload actor");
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
            long limit = deadlineFrom(time.nanoTime(), drainTimeout);
            signal.lock.lock();
            try {
                while (true) {
                    failIfUnreliable();
                    if (trace.isComplete()) {
                        return trace.events();
                    }
                    long remaining = limit - time.nanoTime();
                    if (remaining <= 0) {
                        throw new Abort(new ScenarioOutcome.InfrastructureError("the observation stream did not complete "
                                + "within " + drainTimeout + " of closing the session, so the trace is not known to be "
                                + "complete (" + trace.events().size() + " events delivered)"));
                    }
                    signal.awaitUntil(limit);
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
            return await(what, ready, deadline);
        }

        private <T> T await(String what, Supplier<T> ready, long limit) {
            signal.lock.lock();
            try {
                while (true) {
                    failIfUnreliable();
                    long remaining = limit - time.nanoTime();
                    if (remaining <= 0) {
                        throw new Abort(new ScenarioOutcome.Failed(
                                FailureReason.DEADLINE_EXCEEDED,
                                List.of(),
                                (limit == deadline ? "the deadline of " + scenario.deadline() + " passed" : "the step deadline passed") + " while waiting for " + what));
                    }
                    T value = ready.get();
                    if (value != null) {
                        return value;
                    }
                    signal.awaitUntil(limit);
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
                if (checkpointViolation != null) {
                    throw new Abort(new ScenarioOutcome.InfrastructureError(checkpointViolation));
                }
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
            Optional<ScenarioOutcome> problem = evidenceProblem(scenario.assertions());
            if (problem.isPresent()) {
                return problem.get();
            }
            List<AssertionResult> results = new ArrayList<>();
            for (Assertion assertion : scenario.assertions()) {
                AssertionResult result;
                try {
                    if (assertion instanceof ProtocolAssertion protocol) {
                        result = protocol.evaluate(trace);
                    } else if (assertion instanceof EvidenceAssertion evidence) {
                        result = evidence.evaluate(new Evidence(trace, witnesses, Optional.ofNullable(observations)));
                    } else {
                        result = ((ApplicationAssertion) assertion).evaluate(trace, observations);
                    }
                } catch (AssertionEvidenceException e) {
                    return new ScenarioOutcome.Invalid("assertion " + assertion.name() + " cannot decide on the evidence: "
                            + e.getMessage());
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
