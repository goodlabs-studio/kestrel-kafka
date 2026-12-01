// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.concurrent.Flow;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;

/**
 * The session's recorded events: one gap-free sequence from 1, assigned at the single point where an event
 * is recorded (ADR-0006), retained up to a bound, and replayed to subscribers from any retained position.
 */
final class EventLog implements AutoCloseable {

    /** How many events are kept for replay unless the session asks for another bound. A subscriber that needs an older one is refused, never given a gap. */
    static final int DEFAULT_RETENTION = 65_536;

    /** Builds an event once its identity, position and time are known. */
    @FunctionalInterface
    interface Factory<E extends ScenarioEvent> {
        E create(EventId id, long sequence, Instant timestamp);
    }

    private final Clock clock;
    private final Executor delivery;
    private final int retention;
    private final List<ScenarioEvent> retained = new ArrayList<>();
    private final List<Subscription> subscriptions = new ArrayList<>();
    private long next = 1;
    private long oldest = 1;
    private boolean closed;
    private Throwable failed;

    EventLog(Clock clock, Executor delivery, int retention) {
        if (retention < 1) {
            throw new IllegalArgumentException("an event log retains at least one event: " + retention);
        }
        this.clock = clock;
        this.delivery = delivery;
        this.retention = retention;
    }

    /** Records one event; its cause, if any, was recorded before, so it has the lower sequence. */
    <E extends ScenarioEvent> E record(Factory<E> factory) {
        E event;
        List<Subscription> toSignal;
        synchronized (this) {
            if (failed != null) {
                throw new BackendError.TransportFailure("the event log failed", failed);
            }
            if (closed) {
                throw new BackendError.Closed("the session is closed: nothing more is recorded");
            }
            long sequence = next;
            event = java.util.Objects.requireNonNull(factory.create(new EventId("e-" + sequence), sequence, clock.instant()));
            if (event.sequence() != sequence) {
                throw new IllegalArgumentException("event factory returned the wrong sequence");
            }
            retained.add(event);
            next++;
            if (retained.size() > retention) {
                retained.remove(0);
                oldest++;
            }
            toSignal = List.copyOf(subscriptions);
        }
        // Signalled outside the log's lock: a subscription takes its own lock and then the log's, never the reverse.
        toSignal.forEach(Subscription::signal);
        return event;
    }

    synchronized long lastSequence() {
        return next - 1;
    }

    Flow.Publisher<ScenarioEvent> events(ReplayPosition position) {
        synchronized (this) {
            if (closed) {
                throw new BackendError.Closed("the session is closed: it has no event stream");
            }
            if (position instanceof ReplayPosition.From from && from.sequence() > next) {
                throw new BackendError.InvalidArgument("sequence " + from.sequence()
                        + " has not been recorded: the next one is " + next);
            }
        }
        return subscriber -> {
            Subscription subscription;
            synchronized (this) {
                // ADR-0006: the live cursor and registration have one linearization point, not publisher creation.
                long start = position instanceof ReplayPosition.From from ? from.sequence() : next;
                subscription = new Subscription(subscriber, start);
                if (failed != null) subscription.pendingError = failed;
                else if (closed) subscription.pendingError = new BackendError.Closed("the session no longer accepts event subscriptions");
                else subscriptions.add(subscription);
            }
            try {
                subscriber.onSubscribe(subscription);
            } catch (RuntimeException | Error failure) {
                subscription.cancel();
                throw failure;
            }
            subscription.start();
        };
    }

    @Override
    public void close() {
        List<Subscription> toComplete;
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            toComplete = List.copyOf(subscriptions);
        }
        toComplete.forEach(Subscription::signal);
    }

    /** A failed recording boundary is sticky, even if a subsequent close succeeds. */
    void fail(Throwable cause) {
        List<Subscription> toFail;
        synchronized (this) {
            if (closed || failed != null) return;
            failed = new BackendError.TransportFailure("the event log cannot establish a complete trace", cause);
            toFail = List.copyOf(subscriptions);
        }
        toFail.forEach(Subscription::signal);
    }

    /** The cursor decision is atomic with eviction, recording, failure and close. */
    private record Read(ScenarioEvent event, Throwable error, boolean complete) {}

    private synchronized Read read(long cursor, boolean demanded) {
        if (failed != null) return new Read(null, failed, false);
        if (cursor < oldest) return new Read(null, new BackendError.ObservationLost(cursor, oldest), false);
        if (closed && cursor >= next) return new Read(null, null, true);
        return new Read(demanded && cursor < next ? retained.get((int) (cursor - oldest)) : null, null, false);
    }

    private final class Subscription implements Flow.Subscription {
        private final Flow.Subscriber<? super ScenarioEvent> subscriber;
        private long cursor;
        private long demand;
        private boolean subscribed;
        private Throwable pendingError;
        private boolean cancelled;
        private boolean draining;
        private boolean finished;

        Subscription(Flow.Subscriber<? super ScenarioEvent> subscriber, long start) {
            this.subscriber = subscriber;
            this.cursor = start;
        }

        @Override
        public void request(long n) {
            synchronized (this) {
                if (cancelled || finished) {
                    return;
                }
                if (n <= 0) {
                    if (pendingError == null) {
                        pendingError = new IllegalArgumentException("demand must be positive: " + n);
                    }
                } else {
                    demand = demand + n < 0 ? Long.MAX_VALUE : demand + n;
                }
            }
            signal();
        }

        /** No event or terminal signal may overtake onSubscribe, including a close or eviction during that callback. */
        void start() {
            synchronized (this) {
                subscribed = true;
            }
            signal();
        }

        @Override
        public void cancel() {
            synchronized (this) {
                cancelled = true;
            }
            synchronized (EventLog.this) {
                subscriptions.remove(this);
            }
        }

        void signal() {
            synchronized (this) {
                if (!subscribed || draining || cancelled || finished) {
                    return;
                }
                draining = true;
            }
            try {
                delivery.execute(this::drain);
            } catch (java.util.concurrent.RejectedExecutionException delivered) {
                // The session ended and its executor with it: a subscriber that asks for more is served on the caller.
                drain();
            }
        }

        private void drain() {
            while (true) {
                ScenarioEvent event;
                Throwable terminal;
                synchronized (this) {
                    if (cancelled || finished) {
                        draining = false;
                        return;
                    }
                    if (pendingError != null) {
                        draining = false;
                        finished = true;
                        terminal = pendingError;
                        event = null;
                    } else {
                        Read read = read(cursor, demand > 0);
                        event = read.event();
                        terminal = read.error();
                        if (terminal != null || read.complete()) {
                            draining = false;
                            finished = true;
                        } else if (event == null) {
                            draining = false;
                            return;
                        } else {
                            demand--;
                            cursor++;
                        }
                    }
                }
                if (event != null) {
                    try {
                        subscriber.onNext(event);
                    } catch (RuntimeException | Error failure) {
                        // A broken subscriber cannot wedge this recorder or prevent other subscribers from draining.
                        cancel();
                        return;
                    }
                    continue;
                }
                synchronized (EventLog.this) {
                    subscriptions.remove(this);
                }
                try {
                    if (terminal != null) subscriber.onError(terminal);
                    else subscriber.onComplete();
                } catch (RuntimeException | Error brokenSubscriber) {
                    // A terminal callback cannot prevent another subscription from draining.
                    cancel();
                }
                return;
            }
        }
    }
}
