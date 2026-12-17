// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import studio.goodlabs.kafka.kestrel.application.port.in.StepProgress;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioResult;
import studio.goodlabs.kafka.kestrel.domain.outcome.StepResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.assertion.Evidence;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.TimeUnit;

/**
 * One owned execution of a scenario, running on a daemon thread of its own that {@link Kestrel} has already started.
 * The handle is the only way to observe, bound, cancel and clean up that run.
 *
 * <p><b>Lifecycle.</b> {@link State} moves {@code CREATED}, {@code RUNNING}, {@code TERMINAL}, and a terminal handle
 * keeps its {@link Result} for as long as it is referenced. Every run ends in exactly one {@link ScenarioOutcome}; an
 * unexpected {@link RuntimeException} or {@link AssertionError} inside the run becomes an {@code InfrastructureError},
 * never a pass. Only {@link ScenarioOutcome.Passed} is a pass.
 *
 * <p><b>Waiting and cancellation.</b> {@link #await} is bounded and is not cancellation: a {@link TimeoutException}
 * leaves the run executing. {@link #cancel()} is a request, not a wait: it interrupts the run, and a cancelled run
 * that is not an infrastructure error ends as {@code Cancelled}, even if it was about to pass. It has no effect once the
 * run is terminal.
 *
 * <p><b>Cleanup.</b> {@link #close()} cancels, then waits up to 15 seconds for the run to finish its own cleanup (restoring
 * armed rules, closing its session and any workload it owns). A run that does not finish in that time makes {@code close}
 * throw {@link IllegalStateException}. Use try-with-resources so a run is never left behind; {@link Kestrel#close()}
 * closes any run still open.
 *
 * <p><b>Thread safety.</b> All methods may be called from any thread except {@link #close()}, which a run cannot call on
 * itself.
 */
public final class RunHandle<R extends WorkloadObservations> implements Run<R> {
    /** Where the run is. {@code TERMINAL} means the {@link Result} is available and the run's execution has finished. */
    public enum State { CREATED, RUNNING, TERMINAL }
    /**
     * The terminal result of a run. {@code scenario} carries the outcome, the step results and, when the backend
     * completed the trace, an evidence summary; the outcome alone decides pass or fail. {@code report} is the workload's
     * own claim, present only when a workload produced one, and is not evidence of client traffic: it can be present
     * on a run that did not pass. {@code judgedEvidence} is the evidence the verdict was judged on; it exists only if the
     * run was started with {@link RunPolicy.EvidenceRetention#RETAIN_JUDGED_EVIDENCE} and the trace was actually
     * captured as complete. {@code provenance} is the frozen definition and execution identity at terminalization; after
     * the run is terminal, {@link #provenance()} returns the same value.
     */
    public record Result<R>(ScenarioResult scenario, Optional<R> report, Optional<Evidence> judgedEvidence, RunProvenance provenance) {
        public Result {
            Objects.requireNonNull(scenario);
            Objects.requireNonNull(report);
            Objects.requireNonNull(judgedEvidence);
            Objects.requireNonNull(provenance);
        }
    }
    private final Duration cleanupBound;
    private final RunProvenance provenance;
    private final Supplier<Optional<String>> backendVersion;
    private final StepProgress progress = StepProgress.create();
    private final Thread worker;
    private final Runnable onCancel;
    private final Runnable onTerminal;
    private final RunEventLog log;
    private State state = State.CREATED;
    private boolean cancelled;
    private Result<R> terminal;

    RunHandle(RunProvenance provenance, java.util.function.Function<StepProgress, ScenarioResult> execute, Supplier<R> report) {
        this(provenance, execute, report, RunPolicy.defaults());
    }

    RunHandle(RunProvenance provenance, java.util.function.Function<StepProgress, ScenarioResult> execute, Supplier<R> report,
            RunPolicy policy) {
        this(provenance, execute, report, policy, () -> {}, () -> {});
    }
    RunHandle(RunProvenance provenance, java.util.function.Function<StepProgress, ScenarioResult> execute, Supplier<R> report,
            RunPolicy policy, Runnable onCancel, Runnable onTerminal) {
        this(provenance, Optional::empty, execute, report, policy, onCancel, onTerminal);
    }
    /** {@code backendVersion}: what the run has learned of its backend's implementation version (empty until it created its backend). */
    RunHandle(RunProvenance provenance, Supplier<Optional<String>> backendVersion, java.util.function.Function<StepProgress, ScenarioResult> execute,
            Supplier<R> report, RunPolicy policy) {
        this(provenance, backendVersion, execute, report, policy, () -> {}, () -> {});
    }
    RunHandle(RunProvenance provenance, Supplier<Optional<String>> backendVersion, java.util.function.Function<StepProgress, ScenarioResult> execute,
            Supplier<R> report, RunPolicy policy, Runnable onCancel, Runnable onTerminal) {
        this(provenance, backendVersion, execute, report, policy, onCancel, onTerminal, new RunEventLog());
    }
    /** {@code log}: what the run records for its waiters; a run whose control lane records into it too (an {@link ExternalRun}) shares it. */
    RunHandle(RunProvenance provenance, Supplier<Optional<String>> backendVersion, java.util.function.Function<StepProgress, ScenarioResult> execute,
            Supplier<R> report, RunPolicy policy, Runnable onCancel, Runnable onTerminal, RunEventLog log) {
        this.log = Objects.requireNonNull(log, "log");
        log.stateChanged(State.CREATED);
        progress.onChange(step -> log.steps(progress));
        this.provenance = Objects.requireNonNull(provenance, "provenance");
        this.backendVersion = Objects.requireNonNull(backendVersion, "backendVersion");
        this.onCancel = Objects.requireNonNull(onCancel);
        this.onTerminal = Objects.requireNonNull(onTerminal);
        var evidence = new AtomicReference<Evidence>();
        this.cleanupBound = Objects.requireNonNull(policy, "policy").cleanupBound();
        if (policy.evidence() == RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE) progress.onJudgedEvidence(evidence::set);
        worker = new Thread(() -> {
            synchronized (this) { state = State.RUNNING; log.stateChanged(State.RUNNING); }
            ScenarioResult result;
            Optional<R> observed = Optional.empty();
            try {
                result = cancelled() ? new ScenarioResult(new ScenarioOutcome.Cancelled("cancelled before execution"), Optional.empty())
                        : Objects.requireNonNull(execute.apply(progress));
                observed = Optional.ofNullable(report.get());
            } catch (RuntimeException | AssertionError failure) {
                result = new ScenarioResult(new ScenarioOutcome.InfrastructureError("run failed: " + failure.getClass().getSimpleName()), Optional.empty(), progress.snapshot(), progress.evidence());
            } finally { progress.finish(); }
            synchronized (this) {
                if (cancelled && !(result.outcome() instanceof ScenarioOutcome.InfrastructureError)) {
                    result = new ScenarioResult(new ScenarioOutcome.Cancelled("run cancellation requested"), result.selection(), result.steps(), result.evidence());
                }
                var frozen = provenance.withImplementationVersion(backendVersion.get());
                terminal = new Result<>(result, observed, Optional.ofNullable(evidence.get()), frozen);
                log.steps(progress);
                log.terminal(terminal);
                this.onTerminal.run();
                state = State.TERMINAL;
                notifyAll();
            }
        }, "kestrel-java-run");
        worker.setDaemon(true);
    }
    void start() { worker.start(); }
    private synchronized boolean cancelled() { return cancelled; }
    /**
     * Definition and execution identity; remains readable after terminal cleanup and close. Once the run is terminal, this is the
     * same frozen value carried by {@link Result#provenance()}. Before terminalization the backend's implementation version is
     * included once the run has created its backend, and stays empty when the backend does not know its version.
     */
    @Override public synchronized RunProvenance provenance() {
        if (terminal != null) return terminal.provenance();
        return provenance.withImplementationVersion(backendVersion.get());
    }
    /** The current state; non-blocking. */
    public synchronized State state() { return state; }
    /** The run's lifecycle, the same as {@link #state()}; see {@link Run#lifecycle()}. */
    @Override public State lifecycle() { return state(); }
    /** A snapshot of what became of each step so far, in commit order. Safe to call while the run executes; once the run is
     * terminal it is the final, frozen record. */
    @Override public List<StepResult> steps() { return progress.snapshot(); }
    /** Waits for a fact the run recorded, the end of the run, a cancellation request or the bound, whichever comes first; see {@link Run#awaitCondition}. */
    @Override public AwaitResult awaitCondition(RunCondition condition, Duration bound) throws InterruptedException {
        return log.await(Objects.requireNonNull(condition, "condition"), bound);
    }
    /** The cursor over this run's events; see {@link RunEvents}. */
    @Override public RunEvents events() { return log; }
    /** The result if the run is terminal, otherwise empty. Non-blocking; see {@link #await}. */
    @Override public synchronized Optional<Result<R>> outcome() { return Optional.ofNullable(terminal); }
    /** Requests cancellation and returns without waiting; repeated calls and calls on a terminal run do nothing. The run
     * is cancelled cooperatively: foreign code that ignores interruption is not forcibly stopped, and a run that cannot
     * finish its cleanup is an {@code InfrastructureError}, not a behavioural verdict. Follow with {@link #await} or
     * {@link #close()} to learn when it has ended. */
    @Override public synchronized void cancel() {
        if (state != State.TERMINAL && !cancelled) { cancelled = true; log.cancelRequested(); onCancel.run(); worker.interrupt(); }
    }
    /**
     * Blocks until the run is terminal or the bound elapses, and returns the same {@link Result} to every caller.
     * The bound is a wait, not a deadline for the run: on {@link TimeoutException} the run keeps executing (the scenario's
     * own deadline is a separate, outcome-level limit).
     *
     * @throws IllegalArgumentException if {@code bound} is zero or negative
     * @throws TimeoutException if the run is not terminal within {@code bound}
     * @throws InterruptedException if the calling thread is interrupted while waiting; the run is not cancelled by this
     */
    @Override public synchronized Result<R> await(Duration bound) throws InterruptedException, TimeoutException {
        if (bound.isNegative() || bound.isZero()) throw new IllegalArgumentException("positive await bound required");
        long remaining = bound.toNanos();
        long start = System.nanoTime();
        while (terminal == null) {
            if (remaining <= 0) throw new TimeoutException("run not terminal");
            java.util.concurrent.TimeUnit.NANOSECONDS.timedWait(this, remaining);
            remaining = bound.toNanos() - (System.nanoTime() - start);
        }
        return terminal;
    }
    /**
     * Cancels the run, then waits up to {@link RunPolicy#cleanupBound()} (15 seconds by default) for its thread to finish, so that when this returns the run has
     * completed its own cleanup (a cleanup that failed is reported as an {@code InfrastructureError} outcome). Safe on a
     * terminal run. An interrupt of the calling thread does not shorten the wait and is restored on return.
     *
     * @throws IllegalStateException if called from the run's own thread, if cleanup did not finish within the bound, or if
     *         the run ended without a terminal outcome
     */
    @Override public void close() {
        if (Thread.currentThread() == worker) throw new IllegalStateException("a run cannot close itself");
        cancel();
        // An interrupted owner still owes bounded cleanup. Do not interrupt the worker repeatedly.
        boolean interrupted = Thread.interrupted();
        long started = System.nanoTime();
        try {
            while (worker.isAlive()) {
                long remaining = cleanupBound.toNanos() - (System.nanoTime() - started);
                if (remaining <= 0) throw new IllegalStateException("run cleanup did not finish");
                try { TimeUnit.NANOSECONDS.timedJoin(worker, remaining); }
                catch (InterruptedException e) { interrupted = true; }
            }
            if (outcome().isEmpty()) throw new IllegalStateException("run worker exited without a terminal outcome");
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }
}
