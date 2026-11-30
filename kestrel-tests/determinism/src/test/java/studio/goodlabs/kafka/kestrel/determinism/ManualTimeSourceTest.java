// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.determinism;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import org.junit.jupiter.api.Test;

/** The deterministic time source is itself verified: a test that relies on it must be able to trust it. */
class ManualTimeSourceTest {

    private static final Duration SECOND = Duration.ofSeconds(1);

    @Test
    void workRunsAtItsOwnLogicalTimeNotAtTheTarget() {
        ManualTimeSource time = new ManualTimeSource();
        long start = time.nanoTime();
        List<Long> seen = new ArrayList<>();
        time.schedule(SECOND.multipliedBy(3), "third", () -> seen.add(time.nanoTime() - start));
        time.schedule(SECOND, "first", () -> seen.add(time.nanoTime() - start));
        time.schedule(SECOND.multipliedBy(2), "second", () -> seen.add(time.nanoTime() - start));

        time.advance(SECOND.multipliedBy(10));

        assertThat(seen).containsExactly(SECOND.toNanos(), SECOND.multipliedBy(2).toNanos(), SECOND.multipliedBy(3).toNanos());
        assertThat(time.nanoTime() - start).as("and the clock ends at the target").isEqualTo(SECOND.multipliedBy(10).toNanos());
    }

    @Test
    void workNotYetDueDoesNotRun() {
        ManualTimeSource time = new ManualTimeSource();
        AtomicInteger ran = new AtomicInteger();
        time.schedule(SECOND, "later", ran::incrementAndGet);

        time.advance(SECOND.minusNanos(1));
        assertThat(ran).as("one nanosecond before its deadline").hasValue(0);

        time.advance(Duration.ofNanos(1));
        assertThat(ran).as("at its deadline").hasValue(1);

        time.advance(SECOND);
        assertThat(ran).as("exactly once").hasValue(1);
    }

    @Test
    void workWithEqualDeadlinesAllRunExactlyOnce() {
        ManualTimeSource time = new ManualTimeSource();
        AtomicInteger ran = new AtomicInteger();
        for (int i = 0; i < 5; i++) {
            time.schedule(SECOND, "tie " + i, ran::incrementAndGet);
        }
        time.advance(SECOND);
        assertThat(ran).as("no order is asserted, only that none is lost or doubled").hasValue(5);
    }

    @Test
    void workScheduledByWorkRunsInTheSameAdvanceIfItIsDueWithinIt() {
        ManualTimeSource time = new ManualTimeSource();
        long start = time.nanoTime();
        List<String> order = new ArrayList<>();
        time.schedule(SECOND, "outer", () -> {
            order.add("outer@" + (time.nanoTime() - start) / SECOND.toNanos());
            time.schedule(SECOND, "inner", () -> order.add("inner@" + (time.nanoTime() - start) / SECOND.toNanos()));
            time.schedule(SECOND.multipliedBy(10), "far", () -> order.add("far"));
        });

        time.advance(SECOND.multipliedBy(3));

        assertThat(order).containsExactly("outer@1", "inner@2");
        assertThat(time.outstanding()).as("the one beyond the window is still outstanding").containsExactly("far");
    }

    @Test
    void cancelledWorkNeverRunsAndFinishedWorkCannotBeCancelled() {
        ManualTimeSource time = new ManualTimeSource();
        AtomicInteger ran = new AtomicInteger();
        ManualTimeSource.Handle cancelled = time.schedule(SECOND, "cancelled", ran::incrementAndGet);
        ManualTimeSource.Handle finished = time.schedule(SECOND, "finished", ran::incrementAndGet);

        assertThat(cancelled.cancel()).isTrue();
        assertThat(cancelled.cancel()).as("a second cancel changes nothing").isFalse();
        time.advance(SECOND);

        assertThat(ran).hasValue(1);
        assertThat(finished.isDone()).isTrue();
        assertThat(finished.cancel()).as("it ran: it cannot be taken back").isFalse();
        assertThat(cancelled.isDone()).isFalse();
        assertThat(time.outstanding()).isEmpty();
    }

    @Test
    void aFailingTaskDoesNotStopTheOthersAndIsReported() {
        ManualTimeSource time = new ManualTimeSource();
        long start = time.nanoTime();
        AtomicInteger ran = new AtomicInteger();
        time.schedule(SECOND, "bad", () -> {
            throw new IllegalArgumentException("boom");
        });
        time.schedule(SECOND.multipliedBy(2), "good", ran::incrementAndGet);

        assertThatThrownBy(() -> time.advance(SECOND.multipliedBy(5)))
                .isInstanceOf(IllegalStateException.class)
                .hasRootCauseMessage("boom");
        assertThat(ran).as("the work after the failure still ran").hasValue(1);
        assertThat(time.nanoTime() - start).as("and time reached the target").isEqualTo(SECOND.multipliedBy(5).toNanos());
    }

    @Test
    void timeIsMonotonicAndNeverRunsBackwards() {
        ManualTimeSource time = new ManualTimeSource();
        long previous = time.nanoTime();
        for (int i = 0; i < 20; i++) {
            time.advance(Duration.ofMillis(i));
            assertThat(time.nanoTime()).isGreaterThanOrEqualTo(previous);
            previous = time.nanoTime();
        }
        assertThatThrownBy(() -> time.advance(Duration.ofNanos(-1))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> time.schedule(Duration.ofNanos(-1), "past", () -> {})).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void theWallClockMovesWithVirtualTimeFromAFixedEpoch() {
        ManualTimeSource time = new ManualTimeSource(Instant.parse("2030-06-01T00:00:00Z"), 10);
        assertThat(time.clock().instant()).isEqualTo(Instant.parse("2030-06-01T00:00:00Z"));
        time.advance(Duration.ofMinutes(5));
        assertThat(time.clock().instant()).isEqualTo(Instant.parse("2030-06-01T00:05:00Z"));
    }

    @Test
    void aRunawayFailsTheAdvanceInsteadOfHangingIt() {
        ManualTimeSource time = new ManualTimeSource(Instant.parse("2030-01-01T00:00:00Z"), 50);
        Runnable[] again = new Runnable[1];
        again[0] = () -> time.schedule(Duration.ZERO, "again", again[0]);
        time.schedule(Duration.ZERO, "again", again[0]);

        assertThatThrownBy(() -> time.advance(Duration.ZERO))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("runaway");
    }

    @Test
    void twoEnvironmentsDoNotInterfere() {
        ManualTimeSource a = new ManualTimeSource();
        ManualTimeSource b = new ManualTimeSource();
        AtomicInteger ranInB = new AtomicInteger();
        b.schedule(SECOND, "b", ranInB::incrementAndGet);
        long bBefore = b.nanoTime();

        a.advance(SECOND.multipliedBy(100));

        assertThat(ranInB).as("advancing one environment runs nothing in another").hasValue(0);
        assertThat(b.nanoTime()).isEqualTo(bBefore);
        assertThat(b.outstanding()).containsExactly("b");
        assertThat(a.outstanding()).isEmpty();
    }

    @Test
    void outstandingWorkIsReportedAtTeardown() {
        ManualTimeSource time = new ManualTimeSource();
        time.schedule(SECOND, "never advanced to", () -> {});

        assertThatThrownBy(time::close).isInstanceOf(AssertionError.class).hasMessageContaining("never advanced to");
    }

    @Test
    void aThreadInATimedMonitorWaitIsWokenWhenItsDeadlineIsReachedAndAdvanceWaitsForIt() throws Exception {
        ManualTimeSource time = new ManualTimeSource();
        Object monitor = new Object();
        CountDownLatch waiting = new CountDownLatch(1);
        AtomicBoolean returned = new AtomicBoolean();
        AtomicLong elapsed = new AtomicLong();
        Thread waiter = new Thread(() -> {
            synchronized (monitor) {
                long start = time.nanoTime();
                waiting.countDown();
                try {
                    time.waitUntil(monitor, time.nanoTime() + SECOND.multipliedBy(5).toNanos());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                elapsed.set(time.nanoTime() - start);
                returned.set(true);
            }
        });
        waiter.start();
        waiting.await();
        // A state of the system, not a duration: the waiter has registered its timed wait. Without it the advance below can come
        // before the waiter has read the clock for its deadline, and the deadline is then four seconds later than the test means.
        time.awaitWaiters(1);

        time.advance(SECOND.multipliedBy(4));
        assertThat(returned).as("not yet due").isFalse();
        time.advance(SECOND);

        // What advance guarantees is that the woken waiter has left its wait; what the thread does next is ordered only by what the
        // test synchronizes on, so the thread is joined before its own results are read.
        assertThat(time.outstanding()).as("advance returned only after the waiter left its wait").isEmpty();
        joinOrFail(waiter);
        assertThat(returned).as("the waiter resumed from its wait").isTrue();
        assertThat(elapsed).as("it saw exactly its own deadline").hasValue(SECOND.multipliedBy(5).toNanos());
    }

    @Test
    void aThreadInAConditionWaitIsWokenByItsDeadlineOrEarlierByASignalWithoutLeavingWorkBehind() throws Exception {
        ManualTimeSource time = new ManualTimeSource();
        ReentrantLock lock = new ReentrantLock();
        Condition changed = lock.newCondition();
        boolean[] flag = new boolean[1];
        CountDownLatch inside = new CountDownLatch(1);
        List<String> outcome = Collections.synchronizedList(new ArrayList<>());
        Thread waiter = new Thread(() -> {
            lock.lock();
            try {
                inside.countDown();
                while (!flag[0]) {
                    time.awaitUntil(lock, changed, time.nanoTime() + SECOND.multipliedBy(30).toNanos());
                    outcome.add(flag[0] ? "signalled" : "woken");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                lock.unlock();
            }
        });
        waiter.start();
        inside.await();
        lock.lock();
        lock.unlock(); // the waiter has released the lock inside its wait

        lock.lock();
        try {
            flag[0] = true;
            changed.signalAll();
        } finally {
            lock.unlock();
        }
        joinOrFail(waiter);

        assertThat(outcome).containsExactly("signalled");
        assertThat(time.outstanding()).as("the deadline of a wait that ended early is not left pending").isEmpty();
    }

    @Test
    void anExecutorRunsOnlyWhatTheTestLetsRun() {
        ManualExecutor executor = new ManualExecutor();
        List<String> ran = new ArrayList<>();
        executor.execute(() -> {
            ran.add("a");
            executor.execute(() -> ran.add("c"));
        });
        executor.execute(() -> ran.add("b"));

        assertThat(ran).isEmpty();
        assertThat(executor.pending()).isEqualTo(2);
        assertThat(executor.runOne()).isTrue();
        assertThat(ran).containsExactly("a");

        executor.runAll();
        assertThat(ran).containsExactly("a", "b", "c");
        assertThat(executor.runOne()).isFalse();
        executor.assertIdle();
    }

    @Test
    void anExecutorReportsWorkNeverRunAndStopsARunaway() {
        ManualExecutor executor = new ManualExecutor(20);
        executor.execute(() -> {});
        assertThatThrownBy(executor::assertIdle).isInstanceOf(AssertionError.class);

        Runnable[] again = new Runnable[1];
        again[0] = () -> executor.execute(again[0]);
        executor.execute(again[0]);
        assertThatThrownBy(executor::runAll).isInstanceOf(IllegalStateException.class).hasMessageContaining("runaway");
    }

    @Test
    void awaitWaitersReturnsWhenAThreadIsBlockedAndNotBefore() throws Exception {
        ManualTimeSource time = new ManualTimeSource();
        Object monitor = new Object();
        AtomicBoolean blocked = new AtomicBoolean();
        Thread waiter = new Thread(() -> {
            synchronized (monitor) {
                blocked.set(true);
                try {
                    time.waitUntil(monitor, time.nanoTime() + SECOND.toNanos());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });
        waiter.start();

        time.awaitWaiters(1);
        assertThat(time.outstanding()).as("the thread is inside its wait").hasSize(1);
        time.advance(SECOND);
        joinOrFail(waiter);
        assertThat(blocked).isTrue();
        assertThat(time.outstanding()).isEmpty();
    }

    @Test
    void awaitWaiterWithDeadlineIdentifiesOneParticularWait() throws Exception {
        ManualTimeSource time = new ManualTimeSource();
        long start = time.nanoTime();
        Object monitor = new Object();
        AtomicBoolean returned = new AtomicBoolean();
        Thread waiter = new Thread(() -> {
            synchronized (monitor) {
                try {
                    time.waitUntil(monitor, time.nanoTime() + SECOND.multipliedBy(5).toNanos());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                returned.set(true);
            }
        });
        waiter.start();

        time.awaitWaiterWithDeadline(start + SECOND.multipliedBy(5).toNanos());
        time.advance(SECOND.multipliedBy(5).minusNanos(1));
        time.awaitWaiterWithDeadline(start + SECOND.multipliedBy(5).toNanos());
        assertThat(returned).as("one nanosecond before the deadline it is still the same wait").isFalse();

        time.advance(Duration.ofNanos(1));
        joinOrFail(waiter);
        assertThat(returned).isTrue();
    }

    /**
     * A thread that does not finish within a real-time bound is a failure of what it ran, reported with its stack. It is
     * interrupted so that a broken scheduler fails a test instead of hanging the build.
     */
    private static void joinOrFail(Thread thread) throws InterruptedException {
        thread.join(10_000);
        if (thread.isAlive()) {
            StackTraceElement[] stack = thread.getStackTrace();
            thread.interrupt();
            throw new AssertionError("'" + thread.getName() + "' did not finish; it was at "
                    + (stack.length > 0 ? stack[0] : "an unknown place"));
        }
    }

    /**
     * The deadline a caller fixed is absolute. Time that passes between the caller computing it and the wait registering must not
     * move it later: a wait whose deadline has by then been reached returns at once instead of waiting a further duration.
     * Each wait runs on its own thread, so an implementation that blocks fails here rather than hanging the test.
     */
    @Test
    void aDeadlineAlreadyReachedWhenTheWaitIsEnteredReturnsAtOnce() throws Exception {
        ManualTimeSource time = new ManualTimeSource();
        long deadline = time.nanoTime() + SECOND.multipliedBy(5).toNanos();
        time.advance(SECOND.multipliedBy(5)); // the clock reaches the deadline before the waiter registers
        AtomicBoolean monitorReturned = new AtomicBoolean();
        AtomicBoolean conditionReturned = new AtomicBoolean();
        Object monitor = new Object();
        Thread onMonitor = new Thread(() -> {
            synchronized (monitor) {
                try {
                    time.waitUntil(monitor, deadline);
                    monitorReturned.set(true);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }, "monitor-wait");
        Thread onCondition = new Thread(() -> {
            ReentrantLock lock = new ReentrantLock();
            lock.lock();
            try {
                time.awaitUntil(lock, lock.newCondition(), deadline);
                conditionReturned.set(true);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                lock.unlock();
            }
        }, "condition-wait");
        onMonitor.start();
        onCondition.start();
        try {
            joinOrFail(onMonitor);
            joinOrFail(onCondition);
        } finally {
            onMonitor.interrupt();
            onCondition.interrupt();
        }
        assertThat(monitorReturned).as("the monitor wait returned at once").isTrue();
        assertThat(conditionReturned).as("the condition wait returned at once").isTrue();
        time.assertNoOutstandingWork();
    }

    /** Two threads advancing at once would let work scheduled for one second observe six: the second advance is refused. */
    @Test
    void anAdvanceWhileAnotherThreadIsAdvancingIsRefusedAndTheFirstKeepsItsDeadlines() throws Exception {
        ManualTimeSource time = new ManualTimeSource();
        CountDownLatch insideTask = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicLong firstRanAt = new AtomicLong(-1);
        long origin = time.nanoTime();
        time.schedule(SECOND, "first", () -> {
            firstRanAt.set(time.nanoTime() - origin);
            insideTask.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        Thread first = new Thread(() -> time.advance(Duration.ofSeconds(10)), "first-advancer");
        first.start();
        try {
            assertThat(insideTask.await(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(() -> time.advance(Duration.ofSeconds(5)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("first-advancer");
        } finally {
            release.countDown();
            joinOrFail(first);
        }
        assertThat(firstRanAt.get()).as("the work ran at its own deadline").isEqualTo(SECOND.toNanos());
        assertThat(time.nanoTime() - origin).isEqualTo(Duration.ofSeconds(10).toNanos());
    }

    /**
     * A woken waiter can go on to advance the clock itself before the driver's advance that woke it has returned. That is the end
     * of one advance, not two owners: the test's advance waits for it and then runs, from the clock the driver left. A driver's
     * advance while a test advances is still refused.
     */
    @Test
    void aTestAdvanceThatArrivesWhileADriverAdvanceIsFinishingWaitsForItInsteadOfBeingRefused() throws Exception {
        ManualTimeSource time = new ManualTimeSource();
        CountDownLatch insideTask = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        long origin = time.nanoTime();
        time.schedule(SECOND, "woken waiter", () -> {
            insideTask.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        Thread driver = new Thread(() -> time.advanceAsDriver(SECOND), "driver-advancer");
        driver.start();
        AtomicBoolean testAdvanced = new AtomicBoolean();
        Thread test = new Thread(() -> {
            time.advance(Duration.ofSeconds(2));
            testAdvanced.set(true);
        }, "test-advancer");
        try {
            assertThat(insideTask.await(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(() -> time.advanceAsDriver(SECOND)).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("driver-advancer");
            test.start();
            long watchdog = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (test.getState() != Thread.State.TIMED_WAITING) { // blocked in its turn, a state and not a duration
                assertThat(System.nanoTime()).as("the test's advance waits for the driver's").isLessThan(watchdog);
                Thread.onSpinWait();
            }
            assertThat(testAdvanced.get()).as("it waits for the driver's advance, which has not ended").isFalse();
        } finally {
            release.countDown();
            joinOrFail(driver);
            joinOrFail(test);
        }
        assertThat(testAdvanced.get()).isTrue();
        assertThat(time.nanoTime() - origin).isEqualTo(Duration.ofSeconds(3).toNanos());
    }

    @Test
    void aScheduledTaskThatAdvancesTheClockItRunsOnIsRefused() {
        ManualTimeSource time = new ManualTimeSource();
        time.schedule(SECOND, "reentrant", () -> time.advance(SECOND));

        assertThatThrownBy(() -> time.advance(SECOND))
                .isInstanceOf(IllegalStateException.class)
                .hasRootCauseInstanceOf(IllegalStateException.class)
                .hasStackTraceContaining("cannot advance it at the same time");
    }

    @Test
    void aDeadlineStillAheadWhenTheWaitIsEnteredEndsExactlyThere() throws Exception {
        ManualTimeSource time = new ManualTimeSource();
        long origin = time.nanoTime();
        long deadline = origin + SECOND.multipliedBy(5).toNanos();
        time.advance(SECOND.multipliedBy(2)); // time passed after the caller computed its deadline, before the wait
        AtomicLong returnedAt = new AtomicLong(-1);
        Object monitor = new Object();
        Thread waiter = new Thread(() -> {
            synchronized (monitor) {
                try {
                    time.waitUntil(monitor, deadline);
                    returnedAt.set(time.nanoTime() - origin);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });
        waiter.start();
        time.awaitWaiterWithDeadline(deadline);
        time.advance(SECOND.multipliedBy(3));
        joinOrFail(waiter);
        assertThat(returnedAt.get()).as("it ended at the deadline the caller fixed, not 5 s after the clock it entered on")
                .isEqualTo(SECOND.multipliedBy(5).toNanos());
    }

    /**
     * The harness that moves the clock because nothing else can does it in one ownership of advancement: it reads the next deadline
     * and moves to exactly it, never past, and moves nothing when there is none. (Moving by a duration computed from an earlier reading
     * could be stale by the time it ran.)
     */
    @Test
    void advancingToTheNextDeadlineMovesExactlyThereAndNothingWhenThereIsNone() {
        ManualTimeSource time = new ManualTimeSource();
        assertThat(time.advanceToNextDeadlineAsDriver()).as("no deadline: nothing to move to").isFalse();
        long start = time.nanoTime();
        AtomicBoolean first = new AtomicBoolean();
        AtomicBoolean second = new AtomicBoolean();
        time.schedule(SECOND.multipliedBy(7), "later", () -> second.set(true));
        time.schedule(SECOND.multipliedBy(3), "sooner", () -> first.set(true));

        assertThat(time.advanceToNextDeadlineAsDriver()).isTrue();
        assertThat(time.nanoTime() - start).as("exactly the sooner deadline").isEqualTo(SECOND.multipliedBy(3).toNanos());
        assertThat(first).isTrue();
        assertThat(second).as("the later work is not run").isFalse();

        assertThat(time.advanceToNextDeadlineAsDriver()).isTrue();
        assertThat(time.nanoTime() - start).isEqualTo(SECOND.multipliedBy(7).toNanos());
        assertThat(second).isTrue();
        assertThat(time.advanceToNextDeadlineAsDriver()).as("nothing left").isFalse();
    }

    /**
     * Owning advancement and being a driver are one fact, so an advance that is refused leaves nothing behind. A thread whose driver
     * advance was refused (another thread owned the clock) must be an ordinary test advance when it advances later: a second test
     * advance that meets it is refused at once, not waited for as though it were a finishing driver.
     */
    @Test
    void aRefusedDriverAdvanceLeavesNoRegistrationSoALaterOrdinaryAdvanceIsNotTakenForADriversOne() throws Exception {
        ManualTimeSource time = new ManualTimeSource();

        // Another thread owns advancement, inside a task that does not end until released.
        CountDownLatch ownerInTask = new CountDownLatch(1);
        CountDownLatch releaseOwner = new CountDownLatch(1);
        time.schedule(SECOND, "held by the owner", () -> {
            ownerInTask.countDown();
            awaitUninterruptibly(releaseOwner);
        });
        Thread owner = new Thread(() -> time.advance(SECOND), "the-owner");
        owner.start();
        ownerInTask.await();
        assertThatThrownBy(time::advanceToNextDeadlineAsDriver).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("already being advanced by the-owner");
        releaseOwner.countDown();
        owner.join();

        // This thread now owns an ordinary advance, inside a task that does not end until released; another test advance meets it.
        CountDownLatch inTask = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicReference<Throwable> refused = new AtomicReference<>();
        AtomicLong refusedAfterNanos = new AtomicLong();
        Thread other = new Thread(() -> {
            awaitUninterruptibly(inTask);
            long started = System.nanoTime();
            try {
                time.advance(Duration.ofNanos(1));
            } catch (Throwable t) {
                refused.set(t);
            } finally {
                refusedAfterNanos.set(System.nanoTime() - started);
                release.countDown();
            }
        }, "the-other-test-advance");
        other.start();
        time.schedule(SECOND, "held by this thread", () -> {
            inTask.countDown();
            awaitUninterruptibly(release);
        });
        time.advance(SECOND);
        other.join();

        assertThat(refused.get()).as("two test advances are refused").isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("already being advanced by")
                .hasMessageNotContaining("by the driver");
        assertThat(Duration.ofNanos(refusedAfterNanos.get())).as("at once: it was not waited for as a driver's advance")
                .isLessThan(Duration.ofSeconds(10));
    }

    /**
     * The harness's decision to move the clock is re-validated while it owns advancement and before anything moves: a condition that no
     * longer holds moves nothing and runs nothing, and is evaluated once, under ownership (an advance attempted from inside it is
     * refused, which only an owner can show).
     */
    @Test
    void anAdvanceThatIsNoLongerWarrantedWhenItOwnsAdvancementMovesNothing() {
        ManualTimeSource time = new ManualTimeSource();
        long start = time.nanoTime();
        AtomicBoolean ran = new AtomicBoolean();
        time.schedule(SECOND, "due", () -> ran.set(true));
        AtomicLong evaluations = new AtomicLong();
        AtomicReference<Throwable> underOwnership = new AtomicReference<>();

        boolean moved = time.advanceToNextDeadlineIf(() -> {
            evaluations.incrementAndGet();
            try {
                time.advance(Duration.ofNanos(1));
            } catch (IllegalStateException e) {
                underOwnership.set(e);
            }
            return false;
        });

        assertThat(moved).isFalse();
        assertThat(evaluations).hasValue(1);
        assertThat(underOwnership.get()).as("the condition ran while advancement was owned").isNotNull();
        assertThat(time.nanoTime()).as("nothing moved").isEqualTo(start);
        assertThat(ran).as("nothing ran").isFalse();
        assertThat(time.advanceToNextDeadlineIf(() -> true)).as("and the clock is not left owned").isTrue();
        assertThat(ran).isTrue();
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        try {
            if (!latch.await(30, java.util.concurrent.TimeUnit.SECONDS)) {
                throw new AssertionError("a latch was not released within 30 s of real time");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
