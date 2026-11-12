package studio.goodlabs.kafka.kestrel.adapters.grpc.internal;

import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientResponseObserver;
import java.util.Objects;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicBoolean;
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
 *   <li><b>Demand is flow control.</b> Reactive-streams demand is passed to gRPC one for one, so a
 *       slow subscriber slows the backend side of its own subscription and nothing is buffered
 *       here without bound.
 *   <li><b>A loss is typed and terminal.</b> The backend reports a lost observation with its
 *       sequences, and that fails this subscription only.
 *   <li><b>Completion is the backend's.</b> A stream that ends normally is a drain that finished.
 *       A connection that breaks is a failure, never a completion.
 * </ul>
 */
final class ObservationSubscription implements ClientResponseObserver<ControlProto.ObserveRequest, ControlProto.ObserveResponse>, Flow.Subscription {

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
    private final AtomicBoolean terminated = new AtomicBoolean();

    private volatile Flow.Subscriber<? super ScenarioEvent> subscriber;
    private volatile ClientCallStreamObserver<ControlProto.ObserveRequest> call;

    // Demand is accounted here, never forwarded blindly: gRPC sums what it is asked for in an int.
    private static final int WINDOW = 1024;
    private final Object demand = new Object();
    private long owed; // requested by the subscriber, not yet asked of gRPC; Long.MAX_VALUE is unbounded
    private int inFlight; // asked of gRPC, not yet received

    // Touched only by gRPC callbacks, which are serial.
    private boolean subscribed;
    private long expected;

    ObservationSubscription(Rpc rpc, ClusterSessionId session, ReplayPosition position) {
        this.rpc = rpc;
        this.session = session;
        this.position = position;
    }

    void start(Flow.Subscriber<? super ScenarioEvent> target) {
        subscriber = Objects.requireNonNull(target, "subscriber");
        ControlProto.ObserveRequest.Builder request = ControlProto.ObserveRequest.newBuilder().setSessionId(session.value());
        if (position instanceof ReplayPosition.From from) {
            request.setFrom(ControlProto.ObserveRequest.From.newBuilder().setSequence(from.sequence()));
        } else {
            request.setLive(ControlProto.ObserveRequest.Live.getDefaultInstance());
        }
        rpc.async().observe(request.build(), this);
    }

    @Override
    public void beforeStart(ClientCallStreamObserver<ControlProto.ObserveRequest> stream) {
        call = stream;
        // Demand is explicit from here on. One message is wanted at once: the Subscribed that
        // establishes the subscription. Events are asked for as the subscriber requests them.
        stream.disableAutoRequestWithInitial(1);
    }

    @Override
    public void onNext(ControlProto.ObserveResponse message) {
        if (terminated.get()) {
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
        synchronized (demand) {
            inFlight--;
        }
        try {
            subscriber.onNext(event);
        } catch (RuntimeException e) {
            // A subscriber that throws has broken the contract; the subscription ends, loudly for the caller.
            if (terminated.compareAndSet(false, true)) {
                call.cancel("the subscriber failed", e);
            }
            return;
        }
        pump();
    }

    /** Asks gRPC for what the subscriber is owed, never more than a window ahead of what has arrived. */
    private void pump() {
        synchronized (demand) {
            while (owed > 0 && inFlight < WINDOW && !terminated.get()) {
                int take = (int) Math.min(owed, WINDOW - inFlight);
                inFlight += take;
                if (owed != Long.MAX_VALUE) {
                    owed -= take;
                }
                call.request(take);
            }
        }
    }

    @Override
    public void onError(Throwable failure) {
        BackendError error;
        try {
            error = ControlErrors.toBackendError(failure, "observation");
        } catch (RuntimeException e) {
            // A failure that cannot be read is still a failure, and the subscriber must hear it.
            error = new BackendError.TransportFailure("observation failed and its detail was malformed: " + e, failure);
        }
        fail(error);
    }

    @Override
    public void onCompleted() {
        if (!subscribed) {
            fail(WireMapper.violation("the observation stream ended before the subscription was established"));
            return;
        }
        if (terminated.compareAndSet(false, true)) {
            subscriber.onComplete();
        }
    }

    private void fail(BackendError error) {
        if (!terminated.compareAndSet(false, true)) {
            return;
        }
        ClientCallStreamObserver<ControlProto.ObserveRequest> stream = call;
        if (stream != null) {
            stream.cancel(error.getMessage(), null);
        }
        if (!subscribed) {
            // A subscriber is always given its subscription before a failure.
            subscribed = true;
            subscriber.onSubscribe(NOTHING);
        }
        subscriber.onError(error);
    }

    @Override
    public void request(long n) {
        if (terminated.get()) {
            return;
        }
        if (n <= 0) {
            if (terminated.compareAndSet(false, true)) {
                call.cancel("non-positive demand", null);
                subscriber.onError(new IllegalArgumentException("demand must be positive: " + n));
            }
            return;
        }
        synchronized (demand) {
            owed = owed > Long.MAX_VALUE - n ? Long.MAX_VALUE : owed + n;
        }
        pump();
    }

    @Override
    public void cancel() {
        if (terminated.compareAndSet(false, true)) {
            call.cancel("the subscription was cancelled", null);
        }
    }
}
