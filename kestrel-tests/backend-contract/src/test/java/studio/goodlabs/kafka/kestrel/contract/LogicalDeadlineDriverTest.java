// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;

/**
 * The driver moves the clock of a double to the next deadline only when nothing but time can end the waits of a run, and
 * "an idle double is not a completed one": while an actor of the run can still act, it does not move. What it did is read from
 * states of the driver (the evaluations it made), never from how long anything took.
 */
class LogicalDeadlineDriverTest {

    private static final Duration WATCHDOG = Duration.ofSeconds(30);
    private static final Duration BOUND = Duration.ofSeconds(10);
    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("contract-topic", 1)), KafkaTarget.of(3, 7));

    /** What a run observed: the wait's result and the logical time it took. */
    private record Observed(Optional<ScenarioEvent.RequestObserved> found, long logicalNanos) {}

    /** One run: a thread of a group of its own (the run) waits on a probe for a request the double is made to record, or not. */
    private static final class Run implements AutoCloseable {
        final ManualTimeSource time = new ManualTimeSource();
        final ObservingBackend backend = new ObservingBackend(ObservingBackend.ALL_OBSERVATION, 64, ObservingBackend.Flaw.NONE)
                .withVirtualTime(time)
                .withLogicalObservationDeadlines();
        final ThreadGroup group = new ThreadGroup("driver-test-run");
        final RunWaits waits = RunWaits.open(group);
        final AtomicBoolean busy = new AtomicBoolean();
        final AtomicReference<LogicalDeadlineDriver> driver = new AtomicReference<>();
        final AtomicReference<Observed> observed = new AtomicReference<>();
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final java.util.concurrent.CountDownLatch driverUp = new java.util.concurrent.CountDownLatch(1);
        Thread invoker;

        void start(java.util.function.Consumer<ClusterSession> beforeWaiting) {
            invoker = new Thread(group, () -> {
                try (LogicalDeadlineDriver d = new LogicalDeadlineDriver(time, group, busy::get, waits);
                        ClusterSession session = backend.start(SPEC)) {
                    driver.set(d);
                    driverUp.countDown();
                    ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());
                    beforeWaiting.accept(session);
                    long start = time.nanoTime();
                    Optional<ScenarioEvent.RequestObserved> found = probe.awaitFirst(ScenarioEvent.RequestObserved.class, BOUND);
                    observed.set(new Observed(found, time.nanoTime() - start));
                } catch (Throwable t) {
                    failure.set(t);
                    driverUp.countDown();
                }
            }, "run-invoker");
            invoker.setDaemon(true);
            invoker.start();
        }

        Observed finish() throws InterruptedException {
            invoker.join(WATCHDOG.toMillis());
            assertThat(invoker.isAlive()).as("the run ended").isFalse();
            assertThat(failure.get()).isNull();
            return observed.get();
        }

        @Override
        public void close() {
            invoker.interrupt();
            waits.close();
        }
    }

    /**
     * Nothing can cause the request: the only thread of the run waits for it. The clock moves to the deadline of the wait, exactly
     * there and in one move, and the wait ends with the absence it was bounded for. No real time passed that the test waited for.
     */
    @Test
    void aWaitForAnEventNobodyCanCauseEndsAtItsLogicalDeadlineInOneExactMove() throws Exception {
        try (Run run = new Run()) {
            run.start(session -> {});
            Observed observed = run.finish();

            assertThat(observed.found()).isEmpty();
            assertThat(observed.logicalNanos()).as("exactly the bound, not a step more or less").isEqualTo(BOUND.toNanos());
            assertThat(run.driver.get().advances()).as("one move, to the deadline of the wait").isEqualTo(1);
            run.time.assertNoOutstandingWork();
        }
    }

    /**
     * While the double has a recording on its way to a subscriber the run is not idle, whatever the threads' states: the driver
     * evaluates the run again and again and does not move the clock; when the recording has been delivered it does, once.
     */
    @Test
    void aRecordingOnItsWayHoldsTheClockBack() throws Exception {
        try (Run run = new Run()) {
            run.busy.set(true);
            run.start(session -> {});
            run.driverUp.await();
            run.time.awaitWaiters(1);
            int seen = run.driver.get().evaluations();
            awaitEvaluations(run, seen + 3);

            assertThat(run.driver.get().advances()).as("the double is not idle: the clock has not moved").isZero();
            assertThat(run.observed.get()).as("and the wait has not ended").isNull();

            run.busy.set(false);
            Observed observed = run.finish();
            assertThat(observed.found()).isEmpty();
            assertThat(observed.logicalNanos()).isEqualTo(BOUND.toNanos());
        }
    }

    /**
     * Another actor of the run that is still running (about to record the event) holds the clock back as well; the wait is then
     * ended by the event it causes, and the clock never moved.
     */
    @Test
    void aRunningActorThatIsAboutToCauseTheEventHoldsTheClockBackAndTheWaitEndsWithTheEvent() throws Exception {
        try (Run run = new Run()) {
            AtomicBoolean go = new AtomicBoolean();
            AtomicBoolean spinning = new AtomicBoolean();
            run.start(session -> {
                Thread actor = new Thread(() -> {
                    spinning.set(true);
                    while (!go.get()) {
                        Thread.onSpinWait();
                    }
                    run.backend.traffic().sendRequest(session);
                }, "actor");
                actor.setDaemon(true);
                actor.start();
            });
            run.driverUp.await();
            while (!spinning.get()) {
                Thread.onSpinWait();
            }
            run.time.awaitWaiters(1);
            awaitEvaluations(run, run.driver.get().evaluations() + 3);
            assertThat(run.driver.get().advances()).as("an actor of the run can still act: idle is not completed").isZero();

            go.set(true);
            Observed observed = run.finish();
            assertThat(observed.found()).as("the late event is seen").isPresent();
            assertThat(run.driver.get().advances()).isZero();
            assertThat(observed.logicalNanos()).isZero();
        }
    }

    /**
     * The window a thread-state reading cannot see: an actor that has been released from its wait but has not run yet still reports
     * {@code WAITING}. Here the window is held open on purpose and for as long as the test likes: the actor's condition holds from the
     * moment it registers its wait (so there is no instant at which it is blocked, and the driver may not move the clock then), and the
     * thread stays parked until the test unparks it. The driver must see it as running and not move the clock, however many times it
     * looks (hundreds of evaluations: a rule that only held for a few milliseconds would fail here); once the actor has run and ended,
     * nothing else can cause the event and the clock moves, once, to the deadline.
     */
    @Test
    void anActorReleasedFromARegisteredWaitButNotYetRunningHoldsTheClockBackForAsLongAsItIsNotRunning() throws Exception {
        try (Run run = new Run()) {
            AtomicBoolean released = new AtomicBoolean(true);
            AtomicBoolean parked = new AtomicBoolean();
            AtomicReference<Thread> actor = new AtomicReference<>();
            run.start(session -> {
                Thread thread = new Thread(() -> {
                    RunWaits.waiting(released::get, () -> {
                        parked.set(true);
                        while (true) {
                            java.util.concurrent.locks.LockSupport.park();
                            if (Thread.currentThread().isInterrupted() || stopParking.get()) {
                                break;
                            }
                        }
                        return null;
                    });
                }, "released-actor");
                thread.setDaemon(true);
                actor.set(thread);
                thread.start();
            });
            run.driverUp.await();
            while (!parked.get()) {
                Thread.onSpinWait();
            }
            run.time.awaitWaiters(1);
            awaitThreadState(actor.get(), Thread.State.WAITING);

            // Released from the start (the condition holds) and parked: the other half of the rule, a thread that waits and whose condition
            // does not hold, is the next test.
            int seen = run.driver.get().evaluations();
            awaitEvaluations(run, seen + 400);
            assertThat(actor.get().getState()).as("the window is open: the actor is still parked, not running").isEqualTo(Thread.State.WAITING);
            assertThat(run.driver.get().advances()).as("a released actor is about to run: the clock does not move").isZero();
            assertThat(run.observed.get()).isNull();

            stopParking.set(true);
            java.util.concurrent.locks.LockSupport.unpark(actor.get());
            Observed observed = run.finish();
            assertThat(observed.found()).isEmpty();
            assertThat(observed.logicalNanos()).as("then the wait ends at its deadline, exactly").isEqualTo(BOUND.toNanos());
            assertThat(run.driver.get().advances()).isEqualTo(1);
        }
    }

    private final AtomicBoolean stopParking = new AtomicBoolean();

    /**
     * The other half: an actor in a registered wait whose condition does not hold is blocked. It does not hold the clock back, and no
     * stability window is waited for (it is not asked for a registered wait): the run's wait ends at its deadline, in one move.
     */
    @Test
    void anActorBlockedInARegisteredWaitDoesNotHoldTheClockBack() throws Exception {
        try (Run run = new Run()) {
            java.util.concurrent.CountDownLatch never = new java.util.concurrent.CountDownLatch(1);
            AtomicBoolean waiting = new AtomicBoolean();
            AtomicReference<Thread> actor = new AtomicReference<>();
            run.start(session -> {
                Thread thread = new Thread(() -> {
                    try {
                        waiting.set(true);
                        RunWaits.await(never);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }, "blocked-actor");
                thread.setDaemon(true);
                actor.set(thread);
                thread.start();
            });
            Observed observed = run.finish();
            assertThat(waiting.get()).isTrue();
            assertThat(observed.found()).as("nothing can cause the event").isEmpty();
            assertThat(observed.logicalNanos()).isEqualTo(BOUND.toNanos());
            assertThat(run.driver.get().advances()).isEqualTo(1);
            actor.get().interrupt();
        }
    }

    private static void awaitThreadState(Thread thread, Thread.State state) {
        long watchdog = System.nanoTime() + WATCHDOG.toNanos();
        while (thread.getState() != state) {
            assertThat(System.nanoTime()).as("the thread reaches " + state).isLessThan(watchdog);
            Thread.onSpinWait();
        }
    }

    private static void awaitEvaluations(Run run, int atLeast) {
        long watchdog = System.nanoTime() + WATCHDOG.toNanos();
        while (run.driver.get().evaluations() < atLeast) {
            assertThat(System.nanoTime()).as("the driver evaluates the run").isLessThan(watchdog);
            Thread.onSpinWait();
        }
    }
}
