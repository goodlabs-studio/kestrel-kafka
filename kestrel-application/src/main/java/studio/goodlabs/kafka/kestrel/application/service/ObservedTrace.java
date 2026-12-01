// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Flow;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;

/**
 * One subscription to a session's events, from the first event of the session, kept for the whole
 * run. Every wait and every assertion of a run reads this one trace, so they cannot disagree about
 * what happened.
 *
 * <p>The trace is checked as it arrives: a sequence that is not the next one is a failure here too
 * (the port promises none, but a verdict must not rest on a promise nobody checked). A failure,
 * including {@code ObservationLost}, is kept and never turned into an absent event.
 *
 * <p>A trace is <em>complete</em> only once its subscription has completed normally, which the port
 * defines as: the session is closed and every event it recorded has been delivered. Until then
 * {@link #events()} is a prefix of what happened.
 *
 * <p>State is guarded by the lock of the {@link Signal} it shares with the runner; methods that say
 * so must be called with it held.
 */
final class ObservedTrace implements Flow.Subscriber<ScenarioEvent> {

    /** The lock and condition a run's waits share, so any change wakes the thread that is waiting. */
    static final class Signal {
        final Lock lock;
        private final Condition changed;
        private volatile long generation;
        /** The time of the execution that owns this signal: every wait on it measures against this. */
        final TimeSource time;

        Signal(Lock lock) {
            this(lock, TimeSource.system());
        }

        Signal(Lock lock, TimeSource time) {
            this.lock = lock;
            this.changed = lock.newCondition();
            this.time = time;
        }

        /** Waits on {@link #changed} until {@code deadlineNanos} on {@link #time}; the caller holds {@link #lock}. */
        void awaitUntil(long deadlineNanos) throws InterruptedException {
            long observed = generation;
            time.awaitUntil(lock, changed, deadlineNanos,
                    time.executionReadiness().boundary(() -> generation != observed));
        }

        /** An untimed wait whose release is owned by the run, not by a second competing deadline. */
        void awaitChange() throws InterruptedException {
            long observed = generation;
            TimeSource.WaitBoundary boundary = time.executionReadiness().boundary(() -> generation != observed);
            boundary.parked();
            try {
                changed.await();
            } finally {
                boundary.resumed();
            }
        }

        /** Caller holds lock; publish the release before notifying native waiters. */
        void publish() {
            time.executionReadiness().transition(() -> generation++);
            changed.signalAll();
        }

        void signal() {
            lock.lock();
            try {
                publish();
            } finally {
                lock.unlock();
            }
        }
    }

    private static final int BATCH = 128;

    private final Signal signal;
    private final List<ScenarioEvent> events = new ArrayList<>();
    private long expected = 1;
    private int consumed;
    private Flow.Subscription subscription;
    private Throwable failure;
    private boolean gapped;
    private boolean completed;
    private boolean cancelled;

    private ObservedTrace(Signal signal) {
        this.signal = signal;
    }

    /** How long a backend may take to establish a subscription before the trace is declared failed. */
    private static final long ESTABLISH_NANOS = java.util.concurrent.TimeUnit.SECONDS.toNanos(30);

    /**
     * Subscribes from the start of the session and returns once the backend has established the subscription (or the trace
     * has failed). Call before anything is armed. A backend may register a subscription on its own thread after
     * {@code subscribe} returns, so a caller that closed the session right away could close it before the subscription
     * existed, and a subscription registered after the close is answered {@code NotFound}: the trace would be lost for no
     * reason. Waiting here keeps "subscribe, then close, then drain" meaning what it says.
     */
    static ObservedTrace subscribe(ClusterSession session, Signal signal) {
        ObservedTrace trace = new ObservedTrace(signal);
        try {
            session.observations().events(ReplayPosition.startOfSession()).subscribe(trace);
            trace.awaitEstablished();
            return trace;
        } catch (RuntimeException | Error failure) {
            try {
                trace.cancel();
            } catch (RuntimeException | Error cleanup) {
                if (cleanup != failure) failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private void awaitEstablished() {
        long limit = signal.time.nanoTime() + ESTABLISH_NANOS;
        signal.lock.lock();
        try {
            while (subscription == null && failure == null) {
                long remaining = limit - signal.time.nanoTime();
                if (remaining <= 0) {
                    failure = new IllegalStateException("the observation subscription was not established within 30 seconds");
                    signal.publish();
                    return;
                }
                try {
                    signal.awaitUntil(limit);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    failure = new IllegalStateException("interrupted while the observation subscription was being established");
                    signal.publish();
                    return;
                }
            }
        } finally {
            signal.lock.unlock();
        }
    }

    @Override
    public void onSubscribe(Flow.Subscription s) {
        boolean reject;
        signal.lock.lock();
        try {
            reject = cancelled || failure != null || completed || subscription != null;
            if (subscription != null && !cancelled && failure == null) {
                failure = new IllegalStateException("the observation publisher supplied a second subscription");
            }
            if (!reject) subscription = s;
            signal.publish();
        } finally {
            signal.lock.unlock();
        }
        if (reject) s.cancel();
        else s.request(BATCH);
    }

    @Override
    public void onNext(ScenarioEvent event) {
        Flow.Subscription toCancel = null;
        boolean more = false;
        signal.lock.lock();
        try {
            if (failure != null || cancelled) {
                return;
            }
            if (completed || subscription == null) {
                failure = new IllegalStateException("the observation publisher delivered an event outside its subscription lifecycle");
                toCancel = subscription;
            } else if (event.sequence() != expected) {
                failure = new IllegalStateException("the observation stream is not gap-free: expected sequence "
                        + expected + " but received " + event.sequence());
                gapped = true;
                toCancel = subscription;
            } else {
                events.add(event);
                expected++;
                more = ++consumed % (BATCH / 2) == 0;
            }
            signal.publish();
        } finally {
            signal.lock.unlock();
        }
        if (toCancel != null) {
            toCancel.cancel();
        } else if (more) {
            subscription.request(BATCH / 2);
        }
    }

    @Override
    public void onError(Throwable error) {
        signal.lock.lock();
        try {
            if (!cancelled && failure == null) {
                failure = error;
            }
            signal.publish();
        } finally {
            signal.lock.unlock();
        }
    }

    @Override
    public void onComplete() {
        signal.lock.lock();
        try {
            if (cancelled) return;
            if (subscription == null || completed) {
                if (failure == null) failure = new IllegalStateException("invalid observation completion");
            } else {
                completed = true;
            }
            signal.publish();
        } finally {
            signal.lock.unlock();
        }
    }

    void cancel() {
        Flow.Subscription s;
        signal.lock.lock();
        try {
            if (cancelled) return;
            cancelled = true;
            s = subscription;
            signal.publish();
        } finally {
            signal.lock.unlock();
        }
        if (s != null) {
            s.cancel();
        }
    }

    /** Why the trace cannot be relied on, if it cannot. Lock held. */
    Optional<Throwable> failure() {
        return Optional.ofNullable(failure);
    }

    /** True when the trace failed because the stream skipped or repeated a sequence number. Lock held. */
    boolean isGap() {
        return gapped;
    }

    /** True once the subscription completed normally: the trace is everything the session recorded. Lock held. */
    boolean isComplete() {
        return completed && failure == null;
    }

    /** The {@code RuleMatched} of {@code rule} at or after {@code cursor}, if it has been delivered. Lock held. */
    Optional<ScenarioEvent.RuleMatched> matchOf(RuleId rule, long cursor) {
        for (ScenarioEvent event : events) {
            if (event.sequence() >= cursor
                    && event instanceof ScenarioEvent.RuleMatched matched
                    && matched.ruleId().equals(rule)) {
                return Optional.of(matched);
            }
        }
        return Optional.empty();
    }

    /** The {@code FaultApplied} of {@code rule} that has been delivered, if any. Lock held. */
    Optional<ScenarioEvent.FaultApplied> appliedOf(RuleId rule) {
        for (ScenarioEvent event : events) {
            if (event instanceof ScenarioEvent.FaultApplied applied && applied.ruleId().equals(rule)) {
                return Optional.of(applied);
            }
        }
        return Optional.empty();
    }

    /** A copy of what has been delivered so far. Lock held. */
    List<ScenarioEvent> events() {
        return List.copyOf(events);
    }
}
