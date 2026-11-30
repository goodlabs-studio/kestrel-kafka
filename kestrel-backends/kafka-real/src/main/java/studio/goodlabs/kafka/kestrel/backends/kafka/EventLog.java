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
            if (closed) {
                throw new BackendError.Closed("the session is closed: nothing more is recorded");
            }
            long sequence = next++;
            event = factory.create(new EventId("e-" + sequence), sequence, clock.instant());
            retained.add(event);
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
        long start;
        synchronized (this) {
            if (closed) {
                throw new BackendError.Closed("the session is closed: it has no event stream");
            }
            if (position instanceof ReplayPosition.From from) {
                if (from.sequence() < oldest) {
                    BackendError.ObservationLost lost = new BackendError.ObservationLost(from.sequence(), oldest);
                    return subscriber -> {
                        subscriber.onSubscribe(new Flow.Subscription() {
                            @Override
                            public void request(long n) {}

                            @Override
                            public void cancel() {}
                        });
                        subscriber.onError(lost);
                    };
                }
                if (from.sequence() > next) {
                    throw new BackendError.InvalidArgument("sequence " + from.sequence()
                            + " has not been recorded: the next one is " + next);
                }
                start = from.sequence();
            } else {
                start = next;
            }
        }
        return subscriber -> {
            Subscription subscription = new Subscription(subscriber, start);
            synchronized (this) {
                subscriptions.add(subscription);
            }
            subscriber.onSubscribe(subscription);
            subscription.signal();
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

    private synchronized ScenarioEvent at(long sequence) {
        if (sequence < oldest) {
            return null;
        }
        return sequence >= next ? null : retained.get((int) (sequence - oldest));
    }

    private synchronized boolean drained(long cursor) {
        return closed && cursor >= next;
    }

    private synchronized boolean lost(long cursor) {
        return cursor < oldest;
    }

    private synchronized long oldestRetained() {
        return oldest;
    }

    private final class Subscription implements Flow.Subscription {
        private final Flow.Subscriber<? super ScenarioEvent> subscriber;
        private long cursor;
        private long demand;
        private boolean cancelled;
        private boolean draining;
        private boolean finished;

        Subscription(Flow.Subscriber<? super ScenarioEvent> subscriber, long start) {
            this.subscriber = subscriber;
            this.cursor = start;
        }

        @Override
        public void request(long n) {
            if (n <= 0) {
                fail(new IllegalArgumentException("demand must be positive: " + n));
                return;
            }
            synchronized (this) {
                demand = demand + n < 0 ? Long.MAX_VALUE : demand + n;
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
                if (draining || cancelled || finished) {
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

        private void fail(Throwable error) {
            synchronized (this) {
                if (finished) {
                    return;
                }
                finished = true;
            }
            cancel();
            subscriber.onError(error);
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
                    if (lost(cursor)) {
                        draining = false;
                        finished = true;
                        terminal = new BackendError.ObservationLost(cursor, oldestRetained());
                        event = null;
                    } else if (drained(cursor)) {
                        draining = false;
                        finished = true;
                        terminal = null;
                        event = null;
                    } else {
                        event = demand > 0 ? at(cursor) : null;
                        if (event == null) {
                            draining = false;
                            return;
                        }
                        demand--;
                        cursor++;
                        terminal = null;
                    }
                }
                if (event != null) {
                    subscriber.onNext(event);
                    continue;
                }
                synchronized (EventLog.this) {
                    subscriptions.remove(this);
                }
                if (terminal != null) {
                    subscriber.onError(terminal);
                } else {
                    subscriber.onComplete();
                }
                return;
            }
        }
    }
}
