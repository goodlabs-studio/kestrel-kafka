package studio.goodlabs.kafka.kestrel.contract;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Flow;

/**
 * A subscriber that records what an observation subscription delivers and how it ends, so a
 * contract can state what it expects of a stream without depending on a transport. Demand is
 * controlled by the test: a subscriber that has requested nothing is a subscriber that has fallen
 * behind.
 */
public final class ObservationProbe implements Flow.Subscriber<ScenarioEvent> {

    private final List<ScenarioEvent> events = new CopyOnWriteArrayList<>();
    private final long initialDemand;
    private final java.util.concurrent.CountDownLatch subscribed = new java.util.concurrent.CountDownLatch(1);
    private volatile Flow.Subscription subscription;
    private volatile Throwable error;
    private volatile boolean completed;

    private ObservationProbe(long initialDemand) {
        this.initialDemand = initialDemand;
    }

    /** Subscribes with unbounded demand. */
    public static ObservationProbe subscribe(ClusterSession session, ReplayPosition position) {
        return subscribe(session, position, Long.MAX_VALUE);
    }

    /** Subscribes requesting only {@code demand} events; the rest are requested with {@link #request}. */
    public static ObservationProbe subscribe(ClusterSession session, ReplayPosition position, long demand) {
        ObservationProbe probe = new ObservationProbe(demand);
        session.observations().events(position).subscribe(probe);
        return probe;
    }

    @Override
    public void onSubscribe(Flow.Subscription subscription) {
        this.subscription = subscription;
        subscribed.countDown();
        if (initialDemand > 0) {
            subscription.request(initialDemand);
        }
    }

    @Override
    public void onNext(ScenarioEvent event) {
        events.add(event);
    }

    @Override
    public void onError(Throwable throwable) {
        error = throwable;
    }

    @Override
    public void onComplete() {
        completed = true;
    }

    /**
     * Waits until the backend has established the subscription (it called {@code onSubscribe}), which
     * is the observable point at which a live position has been fixed. False on timeout.
     */
    public boolean awaitSubscribed(Duration timeout) {
        try {
            return subscribed.await(timeout.toNanos(), java.util.concurrent.TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    public void request(long n) {
        subscription.request(n);
    }

    public List<ScenarioEvent> events() {
        return List.copyOf(events);
    }

    public Optional<Throwable> error() {
        return Optional.ofNullable(error);
    }

    public boolean completed() {
        return completed;
    }

    /** Waits until at least {@code count} events have arrived. False on timeout. */
    public boolean awaitEvents(int count, Duration timeout) {
        return await(() -> events.size() >= count || error != null || completed, timeout) && events.size() >= count;
    }

    /** The sequence of the last event received, or 0 if none. */
    public long lastSequence() {
        List<ScenarioEvent> seen = events();
        return seen.isEmpty() ? 0 : seen.get(seen.size() - 1).sequence();
    }

    /** Waits until an event with at least {@code sequence} has arrived, or the stream ended. False unless it arrived. */
    public boolean awaitSequence(long sequence, Duration timeout) {
        return await(() -> lastSequence() >= sequence || error != null || completed, timeout)
                && lastSequence() >= sequence;
    }

    /** Waits until the subscription has ended, normally or with a failure. False on timeout. */
    public boolean awaitEnd(Duration timeout) {
        return await(() -> error != null || completed, timeout);
    }

    /** The first delivered event of {@code type}, waiting for it; empty on timeout or when the stream ended without one. */
    public <T extends ScenarioEvent> Optional<T> awaitFirst(Class<T> type, Duration timeout) {
        await(() -> first(type).isPresent() || error != null || completed, timeout);
        return first(type);
    }

    public <T extends ScenarioEvent> Optional<T> first(Class<T> type) {
        return events.stream().filter(type::isInstance).map(type::cast).findFirst();
    }

    private static boolean await(java.util.function.BooleanSupplier condition, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return true;
            }
            try {
                Thread.sleep(2);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return condition.getAsBoolean();
            }
        }
        return condition.getAsBoolean();
    }
}
