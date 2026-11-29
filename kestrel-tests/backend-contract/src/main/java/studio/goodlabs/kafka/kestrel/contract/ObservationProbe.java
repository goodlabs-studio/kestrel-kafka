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

    /**
     * A live subscription is established when the backend calls {@code onSubscribe}: from then on
     * nothing recorded is missed, and nothing recorded before is promised. A backend behind a
     * control protocol establishes it asynchronously, so a test that stimulates right after
     * subscribing must wait for this point first.
     *
     * <p>A replay position is waited for too, but never failed: the backend serves a replay from the oldest event it still
     * retains, so traffic that starts before the backend has accepted the subscription can evict the start of the window
     * first (the observation contracts keep it small on purpose) and the replay is then lost for a reason that is the test's
     * own race. The wait ends when the subscription is established or the stream has ended, whichever comes first, so a replay
     * that is refused (the position was already gone) is still seen as the refusal it is.
     */
    private static final Duration ESTABLISH_TIMEOUT = Duration.ofSeconds(10);

    private final List<ScenarioEvent> events = new CopyOnWriteArrayList<>();
    /** Every change of what the probe can be asked about (an event, an error, the end, the subscription) is made known here. */
    private final Object changed = new Object();
    private final long initialDemand;
    private final java.util.concurrent.CountDownLatch subscribed = new java.util.concurrent.CountDownLatch(1);
    private volatile Flow.Subscription subscription;
    private volatile Throwable error;
    private volatile boolean completed;
    /** What the backend says about having nothing more to deliver, if it can say it (a double does; a real backend cannot). */
    private volatile ObservationConclusion conclusion;
    /** The registration with the backend for being told that a conclusion may have become true; released when the stream ends. */
    private volatile AutoCloseable conclusionRegistration;
    /** Counts every change of what the probe can be asked about, so a wait cannot miss one that happens as it is about to wait. */
    private long changes;

    private ObservationProbe(long initialDemand) {
        this.initialDemand = initialDemand;
    }

    /** A probe attached to nothing, whose callbacks the caller drives: for the tests of the probe itself. */
    static ObservationProbe unattached(long demand) {
        return new ObservationProbe(demand);
    }

    /** Subscribes with unbounded demand. */
    public static ObservationProbe subscribe(ClusterSession session, ReplayPosition position) {
        return subscribe(session, position, Long.MAX_VALUE);
    }

    /** Subscribes requesting only {@code demand} events; the rest are requested with {@link #request}. */
    public static ObservationProbe subscribe(ClusterSession session, ReplayPosition position, long demand) {
        ObservationProbe probe = new ObservationProbe(demand);
        if (session instanceof ObservationConclusion backend) {
            probe.conclusion = backend;
            probe.conclusionRegistration = backend.onPossibleConclusion(probe::wake);
        }
        session.observations().events(position).subscribe(probe);
        if (position instanceof ReplayPosition.Live) {
            if (!probe.awaitSubscribed(ESTABLISH_TIMEOUT)) {
                throw new AssertionError("a live subscription was not established within " + ESTABLISH_TIMEOUT
                        + " (the backend never called onSubscribe)");
            }
        } else {
            probe.awaitEstablishedOrEnded(ESTABLISH_TIMEOUT);
        }
        return probe;
    }

    private void wake() {
        synchronized (changed) {
            changes++;
            changed.notifyAll();
        }
    }

    /**
     * The backend has established that it will deliver nothing more to this subscription: everything recorded was delivered and
     * nothing that could record more is outstanding. A wait for something that is not here then ends at once, because it can no
     * longer arrive; a backend that cannot say so never ends a wait this way.
     */
    private boolean nothingMoreWillArrive() {
        ObservationConclusion backend = conclusion;
        return backend != null && backend.concluded();
    }

    @Override
    public void onSubscribe(Flow.Subscription subscription) {
        synchronized (changed) {
            this.subscription = subscription;
            subscribed.countDown();
            changes++;
            changed.notifyAll();
        }
        if (initialDemand > 0) {
            subscription.request(initialDemand);
        }
    }

    @Override
    public void onNext(ScenarioEvent event) {
        synchronized (changed) {
            events.add(event);
            changes++;
            changed.notifyAll();
        }
    }

    private void releaseConclusionRegistration() {
        AutoCloseable registration = conclusionRegistration;
        conclusionRegistration = null;
        if (registration != null) {
            try {
                registration.close();
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }
    }

    @Override
    public void onError(Throwable throwable) {
        releaseConclusionRegistration();
        synchronized (changed) {
            error = throwable;
            changes++;
            changed.notifyAll();
        }
    }

    @Override
    public void onComplete() {
        releaseConclusionRegistration();
        synchronized (changed) {
            completed = true;
            changes++;
            changed.notifyAll();
        }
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

    /** Waits until the subscription is established or has ended (a refusal included). False on timeout. */
    private boolean awaitEstablishedOrEnded(Duration timeout) {
        return await(() -> subscription != null || error != null || completed, timeout);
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
        return await(() -> events.size() >= count || error != null || completed, timeout, true) && events.size() >= count;
    }

    /** The sequence of the last event received, or 0 if none. */
    public long lastSequence() {
        List<ScenarioEvent> seen = events();
        return seen.isEmpty() ? 0 : seen.get(seen.size() - 1).sequence();
    }

    /** Waits until an event with at least {@code sequence} has arrived, or the stream ended. False unless it arrived. */
    public boolean awaitSequence(long sequence, Duration timeout) {
        return await(() -> lastSequence() >= sequence || error != null || completed, timeout, true)
                && lastSequence() >= sequence;
    }

    /**
     * Waits until {@code condition} holds for the events received so far, or the stream ended. True only
     * if it held. A response is recorded after its write returns, so it can trail the client's receipt of
     * it and the boundary a stimulus reports; a contract that depends on a response waits for that
     * response with this, and never takes silence for its absence.
     */
    public boolean awaitMatching(java.util.function.Predicate<List<ScenarioEvent>> condition, Duration timeout) {
        return await(() -> condition.test(events()) || error != null || completed, timeout, true) && condition.test(events());
    }

    /** Waits until the subscription has ended, normally or with a failure. False on timeout. */
    public boolean awaitEnd(Duration timeout) {
        return await(() -> error != null || completed, timeout);
    }

    /** The first delivered event of {@code type}, waiting for it; empty on timeout or when the stream ended without one. */
    public <T extends ScenarioEvent> Optional<T> awaitFirst(Class<T> type, Duration timeout) {
        await(() -> first(type).isPresent() || error != null || completed, timeout, true);
        return first(type);
    }

    /**
     * The first delivered event of {@code type} that satisfies {@code matching}, waiting for it. A real
     * client makes requests of its own before the one under test (it negotiates versions and loads
     * metadata), and they are ordinary traffic that is recorded, so a contract looks for the request
     * it caused rather than assuming it is the first.
     */
    public <T extends ScenarioEvent> Optional<T> awaitFirst(
            Class<T> type, java.util.function.Predicate<T> matching, Duration timeout) {
        await(() -> first(type, matching).isPresent() || error != null || completed, timeout, true);
        return first(type, matching);
    }

    public <T extends ScenarioEvent> Optional<T> first(Class<T> type, java.util.function.Predicate<T> matching) {
        return events.stream().filter(type::isInstance).map(type::cast).filter(matching).findFirst();
    }

    public <T extends ScenarioEvent> Optional<T> first(Class<T> type) {
        return events.stream().filter(type::isInstance).map(type::cast).findFirst();
    }

    /**
     * Waits until {@code condition} holds, woken by the callbacks that change what it looks at, not by polling. The
     * {@code timeout} is a real-time watchdog that bounds the test: it is never evidence that something did not happen, and
     * a contract that asserts absence waits for an event that concludes the stimulus (see {@link #awaitMatching}). The
     * condition runs with the probe's monitor held, so it must not block.
     */
    private boolean await(java.util.function.BooleanSupplier condition, Duration timeout) {
        return await(condition, timeout, false);
    }

    /**
     * {@code arrival}: the wait is for an event to arrive, so a backend that says nothing more will arrive (and only such a
     * backend: see {@link ObservationConclusion}) ends it. The waits for the subscription to be established, for the stream to end
     * and for a subscription to be made are never ended this way.
     */
    private boolean await(java.util.function.BooleanSupplier condition, Duration timeout, boolean arrival) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (true) {
            long seen;
            synchronized (changed) {
                if (condition.getAsBoolean()) {
                    return true;
                }
                seen = changes;
            }
            // Asked of the backend outside the probe's monitor: the backend delivers to the probe while holding its own lock, so
            // asking it with the monitor held would take the two in the opposite order.
            if (arrival && nothingMoreWillArrive()) {
                synchronized (changed) {
                    return condition.getAsBoolean();
                }
            }
            synchronized (changed) {
                if (condition.getAsBoolean()) {
                    return true;
                }
                long left = deadline - System.nanoTime();
                if (left <= 0) {
                    return false;
                }
                if (changes == seen) {
                    try {
                        java.util.concurrent.TimeUnit.NANOSECONDS.timedWait(changed, left);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return condition.getAsBoolean();
                    }
                }
            }
        }
    }
}
