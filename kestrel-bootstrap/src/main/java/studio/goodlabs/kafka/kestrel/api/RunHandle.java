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

/** One owned execution. Await timeout is not cancellation; close joins bounded cleanup. */
public final class RunHandle<R extends WorkloadObservations> implements AutoCloseable {
    public enum State { CREATED, RUNNING, TERMINAL }
    /** A report is a workload claim; judgedEvidence exists only after actual completed-trace capture. */
    public record Result<R>(ScenarioResult scenario, Optional<R> report, Optional<Evidence> judgedEvidence) {
        public Result {
            Objects.requireNonNull(scenario);
            Objects.requireNonNull(report);
            Objects.requireNonNull(judgedEvidence);
        }
    }
    static final Duration CLOSE_BOUND = Duration.ofSeconds(15);
    private final RunProvenance provenance;
    private final StepProgress progress = StepProgress.create();
    private final Thread worker;
    private final Runnable onCancel;
    private final Runnable onTerminal;
    private State state = State.CREATED;
    private boolean cancelled;
    private Result<R> terminal;

    RunHandle(RunProvenance provenance, java.util.function.Function<StepProgress, ScenarioResult> execute, Supplier<R> report) {
        this(provenance, execute, report, RunOptions.EvidenceRetention.SUMMARY_ONLY);
    }

    RunHandle(RunProvenance provenance, java.util.function.Function<StepProgress, ScenarioResult> execute, Supplier<R> report,
            RunOptions.EvidenceRetention retention) {
        this(provenance, execute, report, retention, () -> {}, () -> {});
    }
    RunHandle(RunProvenance provenance, java.util.function.Function<StepProgress, ScenarioResult> execute, Supplier<R> report,
            RunOptions.EvidenceRetention retention, Runnable onCancel, Runnable onTerminal) {
        this.provenance = Objects.requireNonNull(provenance, "provenance");
        this.onCancel = Objects.requireNonNull(onCancel);
        this.onTerminal = Objects.requireNonNull(onTerminal);
        var evidence = new AtomicReference<Evidence>();
        if (retention == RunOptions.EvidenceRetention.RETAIN_JUDGED_EVIDENCE) progress.onJudgedEvidence(evidence::set);
        worker = new Thread(() -> {
            synchronized (this) { state = State.RUNNING; }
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
                terminal = new Result<>(result, observed, Optional.ofNullable(evidence.get()));
                this.onTerminal.run();
                state = State.TERMINAL;
                notifyAll();
            }
        }, "kestrel-java-run");
        worker.setDaemon(true);
    }
    void start() { worker.start(); }
    private synchronized boolean cancelled() { return cancelled; }
    /** Definition and execution identity; remains readable after terminal cleanup and close. */
    public RunProvenance provenance() { return provenance; }
    public synchronized State state() { return state; }
    public List<StepResult> steps() { return progress.snapshot(); }
    public synchronized Optional<Result<R>> outcome() { return Optional.ofNullable(terminal); }
    public synchronized void cancel() {
        if (state != State.TERMINAL && !cancelled) { cancelled = true; onCancel.run(); worker.interrupt(); }
    }
    public synchronized Result<R> await(Duration bound) throws InterruptedException, TimeoutException {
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
    @Override public void close() {
        if (Thread.currentThread() == worker) throw new IllegalStateException("a run cannot close itself");
        cancel();
        // An interrupted owner still owes bounded cleanup. Do not interrupt the worker repeatedly.
        boolean interrupted = Thread.interrupted();
        long started = System.nanoTime();
        try {
            while (worker.isAlive()) {
                long remaining = CLOSE_BOUND.toNanos() - (System.nanoTime() - started);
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
