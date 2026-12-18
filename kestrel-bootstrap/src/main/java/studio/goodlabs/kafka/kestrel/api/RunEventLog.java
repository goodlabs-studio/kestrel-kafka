// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.LongFunction;
import studio.goodlabs.kafka.kestrel.application.port.in.StepProgress;
import studio.goodlabs.kafka.kestrel.application.service.ExternalWorkloadControl;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;

/**
 * What one run recorded, and the only thing a wait reads: a gap-free sequence of {@link RunEvent}s in a bounded window, and the
 * monotone facts the events established (which a {@link RunCondition} rests on), retained for the whole run. Every writer
 * appends under this log's own monitor and calls nothing while holding it, so it can be written from any thread that holds
 * another lock without a cycle; every waiter waits on it, so a wait and the run's end are ordered by the sequence alone.
 */
final class RunEventLog implements RunEvents {
    /** The window of a run: the most recent events kept for replay; the facts are kept regardless. */
    static final int DEFAULT_RETAINED = 1024;

    private final int retained;
    private final ArrayDeque<RunEvent> window = new ArrayDeque<>();
    private long last;
    private List<String> endpoints;
    private final Set<String> arrived = new HashSet<>();
    private final Set<String> resumed = new HashSet<>();
    private final Set<String> finishedSteps = new HashSet<>();
    private int publishedSteps;
    private RunHandle.Result<?> terminal;
    private long terminalSequence;
    private boolean cancelRequested;

    RunEventLog() { this(DEFAULT_RETAINED); }

    RunEventLog(int retained) {
        if (retained < 1) throw new IllegalArgumentException("a log retains at least one event");
        this.retained = retained;
    }

    // ---- writing (the run) ----

    private synchronized void append(LongFunction<RunEvent> event) {
        if (terminal != null) return; // nothing follows the terminal event
        window.addLast(event.apply(++last));
        while (window.size() > retained) window.removeFirst();
        notifyAll();
    }

    void stateChanged(RunHandle.State state) { append(sequence -> new RunEvent.StateChanged(sequence, state)); }

    synchronized void endpointsPublished(List<String> bootstrapServers) {
        if (endpoints == null) endpoints = List.copyOf(bootstrapServers);
        append(sequence -> new RunEvent.EndpointsPublished(sequence, bootstrapServers));
    }

    synchronized void checkpointArrived(String checkpoint) {
        arrived.add(checkpoint);
        append(sequence -> new RunEvent.CheckpointArrived(sequence, checkpoint));
    }

    synchronized void checkpointResumed(String checkpoint) {
        resumed.add(checkpoint);
        append(sequence -> new RunEvent.CheckpointResumed(sequence, checkpoint));
    }

    void barrierSignalled(String name) { append(sequence -> new RunEvent.BarrierSignalled(sequence, name)); }

    void interventionRecorded(String checkpoint) { append(sequence -> new RunEvent.InterventionRecorded(sequence, checkpoint)); }

    void completionAccepted() { append(RunEvent.CompletionAccepted::new); }

    /** Records what the control lane of an external workload announced; the lane calls it under its own monitor and it blocks on nothing. */
    void controlChanged(ExternalWorkloadControl.Change change) {
        if (change instanceof ExternalWorkloadControl.EndpointsPublished published) endpointsPublished(published.addresses());
        else if (change instanceof ExternalWorkloadControl.CheckpointChanged checkpoint) {
            if (checkpoint.resumed()) checkpointResumed(checkpoint.name());
            else checkpointArrived(checkpoint.name());
        } else if (change instanceof ExternalWorkloadControl.BarrierSignalled barrier) barrierSignalled(barrier.name());
        else if (change instanceof ExternalWorkloadControl.CompletionAccepted) completionAccepted();
    }

    /** Publishes every step change the progress journal holds that this log has not yet: idempotent, so a lagging
     * notification and the final catch-up before the terminal event can never duplicate or reorder a change. */
    synchronized void steps(StepProgress progress) {
        for (var step : progress.changesSince(publishedSteps)) {
            publishedSteps++;
            if (step.status().terminal()) finishedSteps.add(step.path());
            append(sequence -> new RunEvent.StepChanged(sequence, step));
        }
    }

    /** Records the cancellation request: a fact a wait reacts to, not an event (the remote sequence has none). */
    synchronized void cancelRequested() {
        cancelRequested = true;
        notifyAll();
    }

    /** The last event; a second call changes nothing. */
    synchronized void terminal(RunHandle.Result<?> result) {
        if (terminal != null) return;
        append(sequence -> new RunEvent.Terminal(sequence, result));
        terminal = result;
        terminalSequence = last;
        notifyAll();
    }

    // ---- reading (consumers) ----

    @Override
    public synchronized List<RunEvent> after(long sequence) {
        check(sequence);
        if (sequence == last) return List.of();
        var oldest = oldest();
        if (sequence + 1 < oldest) throw new ObservationLost(sequence, oldest);
        var found = new ArrayList<RunEvent>();
        for (var event : window) if (event.sequence() > sequence) found.add(event);
        return List.copyOf(found);
    }

    @Override
    public synchronized Optional<RunEvent> next(long afterSequence, Duration bound) throws InterruptedException {
        positive(bound);
        check(afterSequence);
        long remaining = bound.toNanos(), start = System.nanoTime();
        while (afterSequence == last) {
            if (terminal != null) return Optional.empty();
            if (remaining <= 0) return Optional.empty();
            TimeUnit.NANOSECONDS.timedWait(this, remaining);
            remaining = bound.toNanos() - (System.nanoTime() - start);
        }
        return Optional.of(after(afterSequence).get(0));
    }

    private long oldest() { return window.isEmpty() ? last + 1 : window.peekFirst().sequence(); }

    private void check(long sequence) {
        if (sequence < 0) throw new IllegalArgumentException("a cursor is not negative");
        if (sequence > last) throw new IllegalArgumentException("cursor " + sequence + " is beyond the last event (" + last + ")");
    }

    private static void positive(Duration bound) {
        if (bound.isNegative() || bound.isZero()) throw new IllegalArgumentException("positive await bound required");
    }

    private boolean holds(RunCondition condition) {
        if (condition instanceof RunCondition.EndpointsPublished) return endpoints != null;
        if (condition instanceof RunCondition.CheckpointArrived c) return arrived.contains(c.checkpoint());
        if (condition instanceof RunCondition.CheckpointResumed c) return resumed.contains(c.checkpoint());
        if (condition instanceof RunCondition.StepFinished s) return finishedSteps.contains(s.path());
        return terminal != null; // RunCondition.Terminal, the last case of the sealed set
    }

    /** The bootstrap servers the run published, once it has. */
    synchronized Optional<List<String>> endpoints() { return Optional.ofNullable(endpoints); }

    synchronized AwaitResult await(RunCondition condition, Duration bound) throws InterruptedException {
        positive(bound);
        long remaining = bound.toNanos(), start = System.nanoTime();
        while (true) {
            var done = Optional.<RunHandle.Result<?>>ofNullable(terminal);
            // A condition is decided before the end of the run: the terminal event is the last, so anything that held then held first.
            if (holds(condition)) return new AwaitResult(AwaitResult.Kind.SATISFIED, last, done);
            if (terminal != null) {
                // Cancellation requested while the run was live is the reason it ended, whichever of the two a waiter wakes to first.
                var cancelled = cancelRequested || terminal.scenario().outcome() instanceof ScenarioOutcome.Cancelled;
                return new AwaitResult(cancelled ? AwaitResult.Kind.CANCELLED : AwaitResult.Kind.TERMINAL_FIRST, last, done);
            }
            if (cancelRequested) return new AwaitResult(AwaitResult.Kind.CANCELLED, last, done);
            if (remaining <= 0) return new AwaitResult(AwaitResult.Kind.TIMED_OUT, last, done);
            TimeUnit.NANOSECONDS.timedWait(this, remaining);
            remaining = bound.toNanos() - (System.nanoTime() - start);
        }
    }
}
