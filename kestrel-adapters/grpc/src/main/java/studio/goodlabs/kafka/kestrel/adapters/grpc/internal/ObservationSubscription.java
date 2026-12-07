// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.grpc.internal;

import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientResponseObserver;
import java.util.ArrayDeque;
import java.util.Objects;
import java.util.concurrent.Flow;
import java.util.logging.Level;
import java.util.logging.Logger;
import studio.goodlabs.kafka.kestrel.adapters.grpc.wire.ControlProto;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSessionId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;

/**
 * One observation subscription over the control protocol (ADR-0006, ADR-0010).
 *
 * <p>The guarantees of the observation port are kept end to end:
 *
 * <ul>
 *   <li><b>Established means fixed.</b> {@code onSubscribe} is called when the backend reports the
 *       subscription registered ({@code Subscribed}), not when this object is created, so a live
 *       position has been fixed by then.
 *   <li><b>No gaps, no duplicates.</b> Every event is checked against the sequence the backend
 *       promised next. A backend that skips or repeats one breaks the protocol, and the
 *       subscription fails with a {@link BackendError.TransportFailure}; it is never delivered.
 *   <li><b>Demand is flow control.</b> Reactive-streams demand is counted here and granted to the
 *       backend as credit, at most a window ahead of what has arrived (gRPC sums what it is asked
 *       for in an int, so it is never forwarded blindly). The backend takes events from its recorder
 *       only against credit, so a slow subscriber makes its own backend subscription lag, and nothing
 *       is buffered without bound on the way.
 *   <li><b>A loss is typed and terminal.</b> The backend reports a lost observation with its
 *       sequences, and that fails this subscription only.
 *   <li><b>Completion is the backend's.</b> A stream that ends normally is a drain that finished.
 *       A connection that breaks is a failure, never a completion.
 * </ul>
 */
final class ObservationSubscription implements ClientResponseObserver<ControlProto.ObserveClientMessage, ControlProto.ObserveResponse>, Flow.Subscription {

    private static final Flow.Subscription NOTHING = new Flow.Subscription() {
        @Override
        public void request(long n) {}

        @Override
        public void cancel() {}
    };

    private static final long UNKNOWN = -1;

    private final Rpc rpc;
    private final ClusterSessionId session;
    private final ReplayPosition position;
    private static final Logger LOG = Logger.getLogger(ObservationSubscription.class.getName());

    // One caller drains the mailbox at a time. The monitor protects only admission/ownership,
    // not gRPC operations or subscriber callbacks. A callback may synchronously reenter us
    // (e.g. in-process transport, or request/cancel from onSubscribe/onNext); it queues work
    // rather than recursively writing to the non-thread-safe gRPC message framer (#203).
    private final ArrayDeque<Runnable> actions = new ArrayDeque<>();
    private boolean draining;

    // All subscription state belongs to the drainer. beforeStart is called synchronously by
    // the stub during RPC initiation, also on the drainer.
    private boolean terminated;
    // A terminal transport callback can arrive during a grant. Stop initiating new
    // transport operations immediately, even before the queued terminal signal is delivered.
    private volatile boolean transportEnded;
    private Flow.Subscriber<? super ScenarioEvent> subscriber;
    private ClientCallStreamObserver<ControlProto.ObserveClientMessage> call;

    // Demand is accounted here, never forwarded blindly: gRPC sums what it is asked for in an int.
    private static final int WINDOW = 1024;
    private long owed; // requested by the subscriber, not yet asked of gRPC; Long.MAX_VALUE is unbounded
    private int inFlight; // asked of gRPC, not yet received

    private boolean subscribed;
    private long expected;

    ObservationSubscription(Rpc rpc, ClusterSessionId session, ReplayPosition position) {
        this.rpc = rpc;
        this.session = session;
        this.position = position;
    }

    void start(Flow.Subscriber<? super ScenarioEvent> target) {
        Objects.requireNonNull(target, "subscriber");
        serial(() -> {
            subscriber = target;
            ControlProto.ObserveRequest.Builder request = ControlProto.ObserveRequest.newBuilder().setSessionId(session.value());
            if (position instanceof ReplayPosition.From from) {
                request.setFrom(ControlProto.ObserveRequest.From.newBuilder().setSequence(from.sequence()));
            } else {
                request.setLive(ControlProto.ObserveRequest.Live.getDefaultInstance());
            }
            // Start goes first and alone. Even if Subscribed arrives inside this write, its
            // callback cannot grant credit until the write has returned.
            rpc.async().observe(this);
            if (!transportEnded) {
                call.onNext(ControlProto.ObserveClientMessage.newBuilder().setStart(request).build());
            }
        });
    }

    /** Serialize both outbound operations and inbound signals, including synchronous reentry. */
    private void serial(Runnable action) {
        synchronized (actions) {
            actions.addLast(action);
            if (draining) {
                return;
            }
            draining = true;
        }
        while (true) {
            Runnable next;
            synchronized (actions) {
                next = actions.pollFirst();
                if (next == null) {
                    draining = false;
                    return;
                }
            }
            try {
                next.run();
            } catch (RuntimeException e) {
                if (terminated) {
                    // A terminal subscriber callback can throw; it cannot cause a second signal.
                    LOG.log(Level.WARNING, "observation callback failed after termination: " + session.value(), e);
                } else {
                    fail(new BackendError.TransportFailure("observation operation failed: " + e, e), true);
                }
            }
        }
    }

    @Override
    public void beforeStart(ClientCallStreamObserver<ControlProto.ObserveClientMessage> stream) {
        call = stream;
        // Demand is explicit from here on. One message is wanted at once: the Subscribed that
        // establishes the subscription. Events are asked for as the subscriber requests them.
        stream.disableAutoRequestWithInitial(1);
    }

    @Override
    public void onNext(ControlProto.ObserveResponse message) {
        serial(() -> receive(message));
    }

    private void receive(ControlProto.ObserveResponse message) {
        if (terminated) {
            return;
        }
        try {
            switch (message.getMessageCase()) {
                case SUBSCRIBED:
                    established(message.getSubscribed());
                    return;
                case EVENT:
                    deliver(message.getEvent());
                    return;
                default:
                    fail(WireMapper.violation("an observation message carries neither Subscribed nor an event"));
            }
        } catch (BackendError e) {
            fail(e);
        } catch (RuntimeException e) {
            fail(new BackendError.TransportFailure("observation message could not be handled: " + e, e));
        }
    }

    private void established(ControlProto.ObserveResponse.Subscribed message) {
        if (subscribed) {
            fail(WireMapper.violation("a second Subscribed on one observation stream"));
            return;
        }
        if (message.hasNextSequence()) {
            long next = message.getNextSequence();
            if (next < 1) {
                fail(WireMapper.violation("an observation stream starts at sequence " + next + "; sequences start at 1"));
                return;
            }
            if (position instanceof ReplayPosition.From from && from.sequence() != next) {
                fail(WireMapper.violation("subscribed from " + from.sequence() + " but the backend starts at " + next));
                return;
            }
            expected = next;
        } else if (position instanceof ReplayPosition.From) {
            fail(WireMapper.violation("a replay from a position was established without saying where it starts"));
            return;
        } else {
            // A live position the backend does not report: the first event received is the baseline.
            expected = UNKNOWN;
        }
        subscribed = true;
        subscriber.onSubscribe(this);
    }

    private void deliver(ControlProto.ScenarioEvent wire) {
        if (!subscribed) {
            fail(WireMapper.violation("an event arrived before the subscription was established"));
            return;
        }
        ScenarioEvent event = WireMapper.fromWire(wire);
        if (expected == UNKNOWN) {
            expected = event.sequence();
        }
        if (event.sequence() != expected) {
            fail(new BackendError.TransportFailure("observation stream broke continuity: expected sequence " + expected
                    + " but received " + event.sequence() + (event.sequence() > expected ? " (events were skipped)" : " (an event repeated)"), null));
            return;
        }
        expected++;
        inFlight--;
        try {
            subscriber.onNext(event);
        } catch (RuntimeException e) {
            // A subscriber that throws has broken the contract; the subscription ends, loudly for the caller.
            terminated = true;
            cancelTransport("the subscriber failed", e);
            LOG.log(Level.WARNING, "observation subscriber failed: " + session.value(), e);
            return;
        }
        // Demand or cancellation requested by the subscriber during onNext comes first.
        serial(this::pump);
    }

    /**
     * Grants the backend credit for what the subscriber is owed, never more than a window ahead of
     * what has arrived. Credit is what makes flow control per event and end to end: the backend takes
     * an event from its recorder only against it, so a subscriber that has not asked for more makes
     * its own subscription lag. The same amount is asked of gRPC so the transport reads exactly what
     * was granted.
     */
    private void pump() {
        if (terminated || transportEnded || owed == 0 || inFlight >= WINDOW) {
            return;
        }
        int take = (int) Math.min(owed, WINDOW - inFlight);
        inFlight += take;
        if (owed != Long.MAX_VALUE) {
            owed -= take;
        }
        // These operations are one serialized grant. A failure is NOT assumed to be a cancel
        // race: the drainer reports it with its original cause to the subscriber.
        call.request(take);
        if (!transportEnded) {
            call.onNext(ControlProto.ObserveClientMessage.newBuilder()
                    .setCredit(ControlProto.ObserveCredit.newBuilder().setEvents(take))
                    .build());
        }
    }

    @Override
    public void onError(Throwable failure) {
        transportEnded = true;
        // Classification can depend on the reporting thread (e.g. interruption).
        BackendError error = ControlErrors.toBackendError(failure, "observation");
        serial(() -> {
            if (!terminated) {
                // The transport is already terminal. Do not cancel a closed call.
                fail(error, false);
            }
        });
    }

    @Override
    public void onCompleted() {
        transportEnded = true;
        serial(() -> {
            if (terminated) {
                return;
            }
            if (!subscribed) {
                fail(WireMapper.violation("the observation stream ended before the subscription was established"), false);
                return;
            }
            terminated = true;
            subscriber.onComplete();
        });
    }

    private void fail(BackendError error) {
        fail(error, true);
    }

    private void fail(BackendError error, boolean cancelCall) {
        if (terminated) {
            return;
        }
        terminated = true;
        if (cancelCall) {
            cancelTransport(error.getMessage(), error);
        }
        try {
            if (!subscribed) {
                // A subscriber is always given its subscription before a failure.
                subscribed = true;
                subscriber.onSubscribe(NOTHING);
            }
            subscriber.onError(error);
        } catch (RuntimeException callbackFailure) {
            LOG.log(Level.WARNING, "observation failure callback threw: " + session.value(), callbackFailure);
        }
    }

    private void cancelTransport(String reason, Throwable failure) {
        if (call != null && !transportEnded) {
            try {
                call.cancel(reason, failure);
            } catch (RuntimeException cancellationFailure) {
                if (failure != null && failure != cancellationFailure) {
                    failure.addSuppressed(cancellationFailure);
                }
                LOG.log(Level.WARNING, "observation transport cancellation failed: " + session.value(), cancellationFailure);
            }
        }
    }

    @Override
    public void request(long n) {
        serial(() -> {
            if (terminated) {
                return;
            }
            if (n <= 0) {
                terminated = true;
                IllegalArgumentException error = new IllegalArgumentException("demand must be positive: " + n);
                cancelTransport("non-positive demand", error);
                subscriber.onError(error);
                return;
            }
            owed = owed > Long.MAX_VALUE - n ? Long.MAX_VALUE : owed + n;
            pump();
        });
    }

    @Override
    public void cancel() {
        serial(() -> {
            if (!terminated) {
                terminated = true;
                cancelTransport("the subscription was cancelled", null);
            }
        });
    }
}
