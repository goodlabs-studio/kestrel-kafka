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

/** One owned execution. Await timeout is not cancellation; close joins bounded cleanup. */
public final class RunHandle<R extends WorkloadObservations> implements AutoCloseable {
    public enum State { CREATED, RUNNING, TERMINAL }
    public record Result<R>(ScenarioResult scenario, Optional<R> report) {}
    static final Duration CLOSE_BOUND = Duration.ofSeconds(15);
    private final StepProgress progress = StepProgress.create();
    private final Thread worker;
    private State state = State.CREATED;
    private boolean cancelled;
    private Result<R> terminal;

    RunHandle(java.util.function.Function<StepProgress, ScenarioResult> execute, Supplier<R> report) {
        worker = new Thread(() -> {
            synchronized (this) { state = State.RUNNING; }
            ScenarioResult result;
            try {
                result = cancelled() ? new ScenarioResult(new ScenarioOutcome.Cancelled("cancelled before execution"), Optional.empty())
                        : Objects.requireNonNull(execute.apply(progress));
            } catch (RuntimeException | AssertionError failure) {
                result = new ScenarioResult(new ScenarioOutcome.InfrastructureError("run failed: " + failure.getClass().getSimpleName()), Optional.empty());
            } finally { progress.finish(); }
            synchronized (this) {
                if (cancelled && !(result.outcome() instanceof ScenarioOutcome.InfrastructureError)) {
                    result = new ScenarioResult(new ScenarioOutcome.Cancelled("run cancellation requested"), result.selection(), result.steps(), result.evidence());
                }
                terminal = new Result<>(result, Optional.ofNullable(report.get()));
                state = State.TERMINAL;
                notifyAll();
            }
        }, "kestrel-java-run");
        worker.setDaemon(true);
    }
    void start() { worker.start(); }
    private synchronized boolean cancelled() { return cancelled; }
    public synchronized State state() { return state; }
    public List<StepResult> steps() { return progress.snapshot(); }
    public synchronized Optional<Result<R>> outcome() { return Optional.ofNullable(terminal); }
    public synchronized void cancel() {
        if (state != State.TERMINAL) { cancelled = true; worker.interrupt(); }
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
        cancel();
        try { await(CLOSE_BOUND); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new IllegalStateException("run cleanup interrupted", e); }
        catch (TimeoutException e) { throw new IllegalStateException("run cleanup did not finish", e); }
    }
}
