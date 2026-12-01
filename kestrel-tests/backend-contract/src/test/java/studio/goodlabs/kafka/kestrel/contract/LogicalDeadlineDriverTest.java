// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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

        {
            backend.bindToRun(waits);
        }
        volatile java.util.function.BooleanSupplier busy = () -> false;
        final AtomicReference<LogicalDeadlineDriver> driver = new AtomicReference<>();
        final AtomicReference<Observed> observed = new AtomicReference<>();
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final java.util.concurrent.CountDownLatch driverUp = new java.util.concurrent.CountDownLatch(1);
        Thread invoker;

        void start(java.util.function.Consumer<ClusterSession> beforeWaiting) {
            invoker = new Thread(group, () -> {
                try (LogicalDeadlineDriver d = new LogicalDeadlineDriver(time, waits, () -> busy.getAsBoolean() || backend.deliveryInFlight(), backend::isDeliveryThread);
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
            waits.start(invoker);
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
            run.busy = () -> true;
            run.start(session -> {});
            run.driverUp.await();
            run.time.awaitWaiters(1);
            int seen = run.driver.get().evaluations();
            awaitEvaluations(run, seen + 3);

            assertThat(run.driver.get().advances()).as("the double is not idle: the clock has not moved").isZero();
            assertThat(run.observed.get()).as("and the wait has not ended").isNull();

            run.busy = () -> false;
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
                RunWaits.startActor(actor);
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
                RunWaits.startActor(thread);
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
                RunWaits.startActor(thread);
            });
            Observed observed = run.finish();
            assertThat(waiting.get()).isTrue();
            assertThat(observed.found()).as("nothing can cause the event").isEmpty();
            assertThat(observed.logicalNanos()).isEqualTo(BOUND.toNanos());
            assertThat(run.driver.get().advances()).isEqualTo(1);
            actor.get().interrupt();
        }
    }

    /**
     * What cannot be shown to be blocked can act. An actor of the run in a wait that is not registered (here a parked thread nobody
     * registered) holds the clock back, however long its state stays the same: there is no stability window left in which it would
     * be taken for blocked. Once it has ended nothing else can cause the event, and the clock moves, once, to the deadline.
     */
    @Test
    void anActorInAWaitThatIsNotRegisteredHoldsTheClockBackAndNoElapsedTimeChangesThat() throws Exception {
        try (Run run = new Run()) {
            AtomicBoolean parked = new AtomicBoolean();
            AtomicReference<Thread> actor = new AtomicReference<>();
            AtomicBoolean stop = new AtomicBoolean();
            run.start(session -> {
                Thread thread = new Thread(() -> {
                    parked.set(true);
                    while (!stop.get()) {
                        java.util.concurrent.locks.LockSupport.park();
                    }
                }, "unregistered-actor");
                thread.setDaemon(true);
                actor.set(thread);
                RunWaits.startActor(thread);
            });
            run.driverUp.await();
            while (!parked.get()) {
                Thread.onSpinWait();
            }
            run.time.awaitWaiters(1);
            awaitThreadState(actor.get(), Thread.State.WAITING);

            awaitEvaluations(run, run.driver.get().evaluations() + 400);
            assertThat(run.driver.get().advances()).as("a wait that is not registered is not shown to be blocked: the clock stays").isZero();
            assertThat(run.observed.get()).isNull();

            stop.set(true);
            java.util.concurrent.locks.LockSupport.unpark(actor.get());
            Observed observed = run.finish();
            assertThat(observed.found()).isEmpty();
            assertThat(observed.logicalNanos()).isEqualTo(BOUND.toNanos());
            assertThat(run.driver.get().advances()).isEqualTo(1);
        }
    }

    /** The invoker too: a run whose invoker waits in a construct that is not registered is not quiescent, and nothing moves. */
    @Test
    void aRunWhoseInvokerWaitsWithoutRegisteringIsNotQuiescent() throws Exception {
        ManualTimeSource time = new ManualTimeSource();
        time.schedule(Duration.ofSeconds(5), "a deadline exists", () -> {});
        ThreadGroup group = new ThreadGroup("unregistered-invoker-run");
        RunWaits waits = RunWaits.open(group);
        Object monitor = new Object();
        AtomicBoolean waiting = new AtomicBoolean();
        AtomicBoolean go = new AtomicBoolean();
        AtomicReference<LogicalDeadlineDriver> driver = new AtomicReference<>();
        Thread invoker = new Thread(group, () -> {
            try (LogicalDeadlineDriver d = new LogicalDeadlineDriver(time, waits, () -> false)) {
                driver.set(d);
                synchronized (monitor) {
                    waiting.set(true);
                    while (!go.get()) {
                        monitor.wait();
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, "unregistered-invoker");
        invoker.setDaemon(true);
        waits.start(invoker);
        try {
            while (!waiting.get() || driver.get() == null) {
                Thread.onSpinWait();
            }
            awaitThreadState(invoker, Thread.State.WAITING);
            int seen = driver.get().evaluations();
            long watchdog = System.nanoTime() + WATCHDOG.toNanos();
            while (driver.get().evaluations() < seen + 400) {
                assertThat(System.nanoTime()).isLessThan(watchdog);
                Thread.onSpinWait();
            }
            assertThat(driver.get().advances()).as("an invoker that waits in an unregistered wait is not blocked").isZero();
            assertThat(time.outstanding()).as("the deadline was not reached").isNotEmpty();
        } finally {
            go.set(true);
            synchronized (monitor) {
                monitor.notifyAll();
            }
            invoker.join(WATCHDOG.toMillis());
            waits.close();
        }
    }

    /**
     * A decision to move is taken again where the clock is owned, immediately before it moves. Here the double is idle when the driver
     * first looks and busy when the clock, which owns advancement by then, asks again (a recording that started in between): nothing
     * moves, however many times that happens. Once the double stays idle the clock moves, once.
     */
    @Test
    void aDecisionThatNoLongerHoldsWhereTheClockIsOwnedIsNotActedOn() throws Exception {
        try (Run run = new Run()) {
            java.util.concurrent.atomic.AtomicInteger asked = new java.util.concurrent.atomic.AtomicInteger();
            AtomicBoolean settled = new AtomicBoolean();
            run.busy = () -> !settled.get() && asked.incrementAndGet() % 2 == 0;
            run.start(session -> {});
            run.driverUp.await();
            run.time.awaitWaiters(1);
            awaitEvaluations(run, run.driver.get().evaluations() + 400);
            assertThat(asked.get()).as("the driver took the decision and the clock asked again, over and over").isGreaterThan(100);
            assertThat(run.driver.get().advances()).as("the second look said no every time: nothing moved").isZero();
            assertThat(run.observed.get()).isNull();

            settled.set(true);
            Observed observed = run.finish();
            assertThat(observed.found()).isEmpty();
            assertThat(observed.logicalNanos()).isEqualTo(BOUND.toNanos());
            assertThat(run.driver.get().advances()).isEqualTo(1);
        }
    }

    /**
     * The threads of a run are looked at one after another, so one look is not a consistent picture: a thread looked at later can have
     * released one looked at earlier, and have blocked itself before it is looked at. Here exactly that is made to happen between the
     * first look and the second: the actor, seen blocked, is released, runs, and enters a different wait, which the second look sees
     * blocked as well. A driver that went by one look, or by the second alone, would take the run for quiescent although the actor acted
     * in between. The two looks differ (the actor is in another wait: waits are numbered), the run is not taken for quiescent that time,
     * and the clock moves only when the looks agree.
     */
    @Test
    void aThreadReleasedAndBlockedAgainBetweenTwoLooksIsNotTakenForOneThatStayedBlocked() throws Exception {
        ManualTimeSource time = new ManualTimeSource();
        AtomicBoolean deadlineRan = new AtomicBoolean();
        time.schedule(Duration.ofSeconds(5), "the deadline", () -> deadlineRan.set(true));
        ThreadGroup group = new ThreadGroup("two-looks-run");
        RunWaits waits = RunWaits.open(group);
        AtomicBoolean firstWaitOver = new AtomicBoolean();
        AtomicBoolean secondWaitOver = new AtomicBoolean();
        AtomicBoolean invokerReleased = new AtomicBoolean();
        AtomicBoolean actorInSecondWait = new AtomicBoolean();
        AtomicBoolean hooked = new AtomicBoolean();
        AtomicReference<Thread> actor = new AtomicReference<>();
        AtomicReference<LogicalDeadlineDriver> driver = new AtomicReference<>();
        Runnable betweenLooks = () -> {
            if (hooked.compareAndSet(false, true)) {
                firstWaitOver.set(true);
                java.util.concurrent.locks.LockSupport.unpark(actor.get());
                long watchdog = System.nanoTime() + WATCHDOG.toNanos();
                while (!actorInSecondWait.get()) {
                    assertThat(System.nanoTime()).as("the actor enters its second wait").isLessThan(watchdog);
                    Thread.onSpinWait();
                }
                awaitThreadState(actor.get(), Thread.State.WAITING);
            }
        };
        Thread invoker = new Thread(group, () -> {
            Thread thread = new Thread(() -> {
                RunWaits.waiting(firstWaitOver::get, () -> {
                    while (!firstWaitOver.get()) {
                        java.util.concurrent.locks.LockSupport.park();
                    }
                    return null;
                });
                RunWaits.waiting(secondWaitOver::get, () -> {
                    actorInSecondWait.set(true);
                    while (!secondWaitOver.get()) {
                        java.util.concurrent.locks.LockSupport.park();
                    }
                    return null;
                });
            }, "released-and-blocked-again");
            thread.setDaemon(true);
            actor.set(thread);
            RunWaits.startActor(thread);
            try (LogicalDeadlineDriver d = new LogicalDeadlineDriver(time, waits, () -> false, betweenLooks)) {
                driver.set(d);
                RunWaits.waiting(invokerReleased::get, () -> {
                    while (!invokerReleased.get()) {
                        java.util.concurrent.locks.LockSupport.park();
                    }
                    return null;
                });
            }
        }, "two-looks-invoker");
        invoker.setDaemon(true);
        waits.start(invoker);
        try {
            long watchdog = System.nanoTime() + WATCHDOG.toNanos();
            while (!deadlineRan.get()) {
                assertThat(System.nanoTime()).as("the run is quiescent once the looks agree, and the clock moves").isLessThan(watchdog);
                Thread.onSpinWait();
            }
            // The deadline's task ran inside the advance; the driver counts the advance when it returns. Synchronize on that, not on the task.
            while (driver.get().advances() < 1) {
                assertThat(System.nanoTime()).as("the advance is counted").isLessThan(watchdog);
                Thread.onSpinWait();
            }
            assertThat(driver.get().snapshotRejections()).as("the first decision was refused: the two looks differed").isGreaterThanOrEqualTo(1);
            assertThat(driver.get().advances()).as("and the clock moved once the looks agreed").isEqualTo(1);
        } finally {
            secondWaitOver.set(true);
            java.util.concurrent.locks.LockSupport.unpark(actor.get());
            invokerReleased.set(true);
            java.util.concurrent.locks.LockSupport.unpark(invoker);
            invoker.join(WATCHDOG.toMillis());
            waits.close();
        }
    }

    /**
     * What the two looks cannot see, the double refuses: a stimulus from a thread that is not of the run (here the test's own thread, which
     * is outside the group the run is made of) could release a blocked thread of the run between the looks and the move, and no look would
     * know of the thread. A double on logical deadlines accepts stimuli only from the threads of its run.
     */
    @Test
    void aStimulusFromAThreadOutsideTheRunIsRefusedWhereItEntersTheDouble() throws Exception {
        try (Run run = new Run()) {
            // The run is held open while the stimulus is attempted: an idle run is quiescent, and the driver would conclude the invoker's
            // wait before this thread looked at it.
            run.busy = () -> true;
            AtomicReference<ClusterSession> session = new AtomicReference<>();
            run.start(session::set);
            run.driverUp.await();
            run.time.awaitWaiters(1);

            assertThatThrownBy(() -> run.backend.traffic().sendRequest(session.get())).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("not a thread of the run")
                    .hasMessageContaining("accepts stimuli only from the threads of its run");

            run.busy = () -> false;
            Observed observed = run.finish();
            assertThat(observed.found()).as("the refused stimulus recorded nothing").isEmpty();
        }
    }

    /**
     * Membership of some run is not ownership of this one. A thread of another run (a contract run on another thread of the same build) may
     * not stimulate this run's double: this run's driver cannot know about it. And a double on logical deadlines that is bound to no run
     * refuses every stimulus.
     */
    @Test
    void aStimulusFromAThreadOfAnotherRunOrFromNoRunIsRefused() throws Exception {
        try (Run run = new Run()) {
            run.busy = () -> true; // held open while the stimuli are attempted, as above
            AtomicReference<ClusterSession> session = new AtomicReference<>();
            run.start(session::set);
            run.driverUp.await();
            run.time.awaitWaiters(1);

            ThreadGroup otherGroup = new ThreadGroup("another-run");
            RunWaits other = RunWaits.open(otherGroup);
            AtomicReference<Throwable> refused = new AtomicReference<>();
            Thread thread = new Thread(otherGroup, () -> {
                try {
                    run.backend.traffic().sendRequest(session.get());
                } catch (Throwable t) {
                    refused.set(t);
                }
            }, "a-thread-of-another-run");
            other.start(thread);
            thread.join(WATCHDOG.toMillis());
            other.close();
            assertThat(refused.get()).as("a thread of another run is not a thread of this one").isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("not a thread of the run this double is driven for");

            ObservingBackend unbound = new ObservingBackend(ObservingBackend.ALL_OBSERVATION, 64, ObservingBackend.Flaw.NONE)
                    .withVirtualTime(new ManualTimeSource())
                    .withLogicalObservationDeadlines();
            try (ClusterSession own = unbound.start(SPEC)) {
                assertThatThrownBy(() -> unbound.traffic().sendRequest(own)).isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("not bound to a run");
            }

            run.busy = () -> false;
            Observed observed = run.finish();
            assertThat(observed.found()).as("nothing was recorded by either refused stimulus").isEmpty();
        }
    }

    /**
     * The double's delivery threads are those it created, known by identity. A thread of the run that merely carries the name of one is an
     * actor like any other: it is looked at, and an unregistered one holds the clock back. (Excluded by name, it would have been taken for
     * a delivery thread and ignored.)
     */
    @Test
    void aThreadThatOnlyCarriesTheNameOfADeliveryThreadIsLookedAtLikeAnyOther() throws Exception {
        try (Run run = new Run()) {
            AtomicBoolean parked = new AtomicBoolean();
            AtomicReference<Thread> actor = new AtomicReference<>();
            AtomicBoolean stop = new AtomicBoolean();
            run.start(session -> {
                Thread thread = new Thread(() -> {
                    parked.set(true);
                    while (!stop.get()) {
                        java.util.concurrent.locks.LockSupport.park();
                    }
                }, "observing-double-delivery");
                thread.setDaemon(true);
                actor.set(thread);
                RunWaits.startActor(thread);
            });
            run.driverUp.await();
            while (!parked.get()) {
                Thread.onSpinWait();
            }
            run.time.awaitWaiters(1);
            awaitThreadState(actor.get(), Thread.State.WAITING);

            assertThat(run.backend.isDeliveryThread(actor.get())).as("it is not one of the double's threads").isFalse();
            awaitEvaluations(run, run.driver.get().evaluations() + 400);
            assertThat(run.driver.get().advances()).as("an unregistered actor holds the clock, whatever it is called").isZero();

            stop.set(true);
            java.util.concurrent.locks.LockSupport.unpark(actor.get());
            Observed observed = run.finish();
            assertThat(observed.found()).isEmpty();
            assertThat(run.driver.get().advances()).isEqualTo(1);
        }
    }

    @Test
    void aThreadInTheSameGroupWithoutRegistrationCannotStimulateTheDouble() throws Exception {
        try (Run run = new Run()) {
            run.busy = () -> true;
            AtomicReference<ClusterSession> session = new AtomicReference<>();
            AtomicReference<Throwable> refused = new AtomicReference<>();
            run.start(session::set);
            run.driverUp.await();
            run.time.awaitWaiters(1);
            Thread raw = new Thread(run.group, () -> {
                try { run.backend.traffic().sendRequest(session.get()); }
                catch (Throwable t) { refused.set(t); }
            }, "unowned-same-group-actor");
            raw.setDaemon(true);
            raw.start(); // deliberate bypass, not part of the supported execution model
            raw.join(WATCHDOG.toMillis());
            assertThat(raw.isAlive()).isFalse();
            assertThat(refused.get()).isInstanceOf(IllegalStateException.class).hasMessageContaining("not a thread of the run");
            assertThat(run.waits.infrastructureFailure()).isSameAs(refused.get());
            run.busy = () -> false;
            assertThat(run.finish().found()).isEmpty();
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
