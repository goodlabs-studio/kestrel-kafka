// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.application.service.TimeSource;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Flow;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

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
    /**
     * The clock the bounds of the waits are measured on: the system clock for a real backend. A double whose time a test controls
     * reports that time (see {@link ObservationClock}), so a wait for an event that cannot come ends when the controlled clock
     * reaches its deadline, and not after the same span of real time.
     */
    private final TimeSource time;
    /** Set when the independent real-time watchdog of a wait on a controlled clock expired: the wait was never concluded. */
    private volatile boolean watchdogExpired;
    private final Duration watchdogFloor;
    private volatile Flow.Subscription subscription;
    private volatile Throwable error;
    private volatile boolean completed;
    /** What the backend says about having nothing more to deliver, if it can say it (a double does; a real backend cannot). */
    /** Counts every change of what the probe can be asked about, so a wait cannot miss one that happens as it is about to wait. */
    private long changes;

    private ObservationProbe(long initialDemand, TimeSource time) {
        this(initialDemand, time, WATCHDOG_FLOOR);
    }

    private ObservationProbe(long initialDemand, TimeSource time, Duration watchdogFloor) {
        this.initialDemand = initialDemand;
        this.time = time;
        this.watchdogFloor = watchdogFloor;
    }

    /** A probe attached to nothing, whose callbacks the caller drives: for the tests of the probe itself. */
    static ObservationProbe unattached(long demand) {
        return new ObservationProbe(demand, TimeSource.system());
    }

    /** As {@link #unattached(long)}, with its waits bounded on {@code time}: for the tests of the probe itself. */
    static ObservationProbe unattached(long demand, TimeSource time) {
        return new ObservationProbe(demand, time);
    }

    /** As above, with a real-time watchdog of its own length (the test of the watchdog cannot wait for the default). */
    static ObservationProbe unattached(long demand, TimeSource time, Duration watchdogFloor) {
        return new ObservationProbe(demand, time, watchdogFloor);
    }

    /**
     * The real-time bound of the independent watchdog of a wait whose deadline is on a controlled clock. The logical deadline is
     * what a wait is for; the watchdog only stops a wait that nothing concludes (a broken synchronization, nobody advancing the
     * clock) and never reports absence. It is never shorter than the wait's own bound.
     */
    static final Duration WATCHDOG_FLOOR = Duration.ofSeconds(30);

    /**
     * Raised when the real-time watchdog of a wait on a controlled clock expires. It is an infrastructure failure and deliberately
     * not an {@link AssertionError}: the event did not fail to arrive within its logical bound, the wait itself was never
     * concluded, so it is no evidence about the backend and is never counted as a contract assertion catching a flaw.
     */
    public static final class WatchdogExpired extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        WatchdogExpired(String message) {
            super(message);
            RunWaits.noteWatchdog(this);
        }
    }

    private static final class Watchdogs {
        static final ScheduledExecutorService EXECUTOR =
                java.util.concurrent.Executors.newSingleThreadScheduledExecutor(runnable -> {
                    // In the root group, not the group of whichever run first waited: it belongs to no run.
                    ThreadGroup root = Thread.currentThread().getThreadGroup();
                    while (root.getParent() != null) {
                        root = root.getParent();
                    }
                    Thread thread = new Thread(root, runnable, "observation-probe-watchdog");
                    thread.setDaemon(true);
                    return thread;
                });
    }

    /** Subscribes with unbounded demand. */
    public static ObservationProbe subscribe(ClusterSession session, ReplayPosition position) {
        return subscribe(session, position, Long.MAX_VALUE);
    }

    /** Subscribes requesting only {@code demand} events; the rest are requested with {@link #request}. */
    public static ObservationProbe subscribe(ClusterSession session, ReplayPosition position, long demand) {
        ObservationProbe probe = new ObservationProbe(
                demand, session instanceof ObservationClock clock ? clock.observationTime() : TimeSource.system());
        try {
            session.observations().events(position).subscribe(probe);
        } catch (studio.goodlabs.kafka.kestrel.application.port.out.BackendError e) {
            // A subscription the backend refuses is a failure of what the contract needs from it, not of the harness.
            throw new AssertionError("the backend refused the subscription: " + e.getMessage(), e);
        }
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

    @Override
    public void onSubscribe(Flow.Subscription subscription) {
        synchronized (changed) {
            this.subscription = subscription;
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

    @Override
    public void onError(Throwable throwable) {
        synchronized (changed) {
            error = throwable;
            changes++;
            changed.notifyAll();
        }
    }

    @Override
    public void onComplete() {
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
        return await(() -> subscription != null, timeout);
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

    /**
     * Waits until {@code condition} holds for the events received so far, or the stream ended. True only
     * if it held. A response is recorded after its write returns, so it can trail the client's receipt of
     * it and the boundary a stimulus reports; a contract that depends on a response waits for that
     * response with this, and never takes silence for its absence.
     */
    public boolean awaitMatching(java.util.function.Predicate<List<ScenarioEvent>> condition, Duration timeout) {
        return await(() -> condition.test(events()) || error != null || completed, timeout) && condition.test(events());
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

    /**
     * The first delivered event of {@code type} that satisfies {@code matching}, waiting for it. A real
     * client makes requests of its own before the one under test (it negotiates versions and loads
     * metadata), and they are ordinary traffic that is recorded, so a contract looks for the request
     * it caused rather than assuming it is the first.
     */
    public <T extends ScenarioEvent> Optional<T> awaitFirst(
            Class<T> type, java.util.function.Predicate<T> matching, Duration timeout) {
        await(() -> first(type, matching).isPresent() || error != null || completed, timeout);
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
        // The deadline is absolute on the probe's clock. On a clock a test controls it is a logical deadline, concluded by that clock
        // reaching it; an independent real-time watchdog, which is never evidence of absence, stops a wait nothing concludes.
        long deadline = time.nanoTime() + timeout.toNanos();
        // The wait is registered with every way it can end (see RunWaits): the condition it waits for, the real-time watchdog having
        // fired, and its deadline having been reached. A harness that has to know every thread of the run is blocked asks that, instead
        // of reading the thread's state, which says "waiting" until the scheduler has run a thread that has just been woken, whatever
        // woke it: an event, the watchdog, or the clock reaching the deadline.
        return RunWaits.waiting(
                releaseCondition(condition, () -> watchdogExpired, time, deadline), () -> awaitRegistered(condition, timeout, deadline));
    }

    /**
     * Every way a wait ends: the condition it waits for holds, the real-time watchdog has fired, or its deadline has been reached on the
     * clock it is measured on. A thread in the wait counts as released as soon as any of them holds, whether or not it has been scheduled.
     */
    static java.util.function.BooleanSupplier releaseCondition(
            java.util.function.BooleanSupplier condition, java.util.function.BooleanSupplier watchdogExpired, TimeSource time, long deadline) {
        return () -> watchdogExpired.getAsBoolean() || condition.getAsBoolean() || deadline - time.nanoTime() <= 0;
    }

    private boolean awaitRegistered(java.util.function.BooleanSupplier condition, Duration timeout, long deadline) {
        boolean controlled = time != TimeSource.system();
        ScheduledFuture<?> watchdog = null;
        if (controlled) {
            Duration real = timeout.compareTo(watchdogFloor) > 0 ? timeout : watchdogFloor;
            watchdog = Watchdogs.EXECUTOR.schedule(() -> {
                synchronized (changed) {
                    watchdogExpired = true;
                    changed.notifyAll();
                }
            }, real.toNanos(), TimeUnit.NANOSECONDS);
        }
        try {
            while (true) {
                long seen;
                synchronized (changed) {
                    if (condition.getAsBoolean()) {
                        return true;
                    }
                    seen = changes;
                }
                synchronized (changed) {
                    if (condition.getAsBoolean()) {
                        return true;
                    }
                    if (watchdogExpired) {
                        throw new WatchdogExpired("a wait of " + timeout + " on a controlled clock was not concluded within "
                                + (timeout.compareTo(watchdogFloor) > 0 ? timeout : watchdogFloor) + " of real time: nothing delivered what it waits for and nothing advanced the"
                                + " clock to its deadline. That is a failure of the test's synchronization, not evidence about"
                                + " the backend");
                    }
                    if (deadline - time.nanoTime() <= 0) {
                        return false;
                    }
                    if (changes == seen) {
                        try {
                            time.waitUntil(changed, deadline);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            return condition.getAsBoolean();
                        }
                    }
                }
            }
        } finally {
            if (watchdog != null) {
                watchdog.cancel(false);
            }
        }
    }
}
