// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.Test;

/**
 * What a registered wait says about itself has to cover every way the thread can resume, and has to be read as one fact: a thread that
 * stopped at a timed latch because the real-time timeout expired, or was interrupted, is released although the latch never reached zero;
 * and a thread that left one wait for another while the first was being asked about is not answered for in terms of the first.
 */
class RunWaitsTest {

    @Test
    void aTimedLatchWaitIsReleasedByTheLatchByInterruptionAndByTheExpiryOfItsTimeout() {
        CountDownLatch latch = new CountDownLatch(1);
        Thread waiter = new Thread(() -> {});
        long expires = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);

        assertThat(RunWaits.latchReleased(latch, waiter, expires).getAsBoolean()).as("nothing has ended the wait").isFalse();
        assertThat(RunWaits.latchReleased(latch, waiter, System.nanoTime() - 1).getAsBoolean()).as("its timeout has expired").isTrue();
        waiter.interrupt();
        assertThat(RunWaits.latchReleased(latch, waiter, expires).getAsBoolean()).as("the thread was interrupted").isTrue();
        latch.countDown();
        assertThat(RunWaits.latchReleased(latch, new Thread(() -> {}), expires).getAsBoolean()).as("the latch reached zero").isTrue();
    }

    /** Inside a run the timeout is the harness's watchdog on the test: its expiry is an infrastructure failure, never a detection. */
    @Test
    void aLatchWaitThatExpiresInsideARunIsAnInfrastructureWatchdogAndOutsideOneIsFalse() throws Exception {
        CountDownLatch never = new CountDownLatch(1);
        assertThat(RunWaits.await(never, 20, TimeUnit.MILLISECONDS)).as("outside a run it is the plain await").isFalse();

        ThreadGroup group = new ThreadGroup("latch-run");
        RunWaits waits = RunWaits.open(group);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread thread = new Thread(group, () -> {
            try {
                RunWaits.await(never, 20, TimeUnit.MILLISECONDS);
            } catch (Throwable t) {
                failure.set(t);
            }
        }, "waits-on-a-latch");
        waits.start(thread);
        thread.join(30_000);
        waits.close();

        assertThat(failure.get()).as("expiry inside a run").isInstanceOf(ObservationProbe.WatchdogExpired.class)
                .isNotInstanceOf(AssertionError.class);
    }

    @Test
    void aThreadThatLeftTheWaitItWasAskedAboutIsNotAnsweredForInTermsOfIt() throws Exception {
        ThreadGroup group = new ThreadGroup("look-run");
        RunWaits waits = RunWaits.open(group);
        AtomicBoolean go = new AtomicBoolean();
        AtomicBoolean inSecondWait = new AtomicBoolean();
        AtomicBoolean finish = new AtomicBoolean();
        AtomicReference<Thread> waiter = new AtomicReference<>();
        AtomicBoolean asked = new AtomicBoolean();
        Thread thread = new Thread(group, () -> {
            RunWaits.waiting(
                    () -> {
                        // Evaluated by the observer: it releases the waiter and does not return until the waiter is in another wait.
                        if (asked.compareAndSet(false, true)) {
                            go.set(true);
                            LockSupport.unpark(waiter.get());
                            while (!inSecondWait.get()) {
                                Thread.onSpinWait();
                            }
                        }
                        return false;
                    },
                    () -> {
                        while (!go.get()) {
                            LockSupport.park();
                        }
                        return null;
                    });
            RunWaits.waiting(finish::get, () -> {
                inSecondWait.set(true);
                while (!finish.get()) {
                    LockSupport.park();
                }
                return null;
            });
        }, "changes-its-wait");
        waiter.set(thread);
        waits.start(thread);
        try {
            long watchdog = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            Optional<RunWaits.Look> look = Optional.empty();
            while (look.isEmpty()) {
                assertThat(System.nanoTime()).isLessThan(watchdog);
                look = waits.look(thread);
            }
            assertThat(look.get().consistent()).as("the thread was in another wait when the answer about the first was made").isFalse();
            assertThat(waits.look(thread).map(RunWaits.Look::registration).orElse(0L)).as("and the second wait is a different one")
                    .isNotEqualTo(look.get().registration());
        } finally {
            finish.set(true);
            LockSupport.unpark(thread);
            thread.join(30_000);
            waits.close();
        }
    }

    @Test
    void aRunOwnsOnlyExplicitlyRegisteredActorsInItsGroupOrDescendants() throws Exception {
        ThreadGroup a = new ThreadGroup("run-a");
        ThreadGroup below = new ThreadGroup(a, "below-run-a");
        ThreadGroup b = new ThreadGroup("run-b");
        RunWaits waitsA = RunWaits.open(a);
        try {
            Thread inA = new Thread(a, () -> {});
            Thread inBelow = new Thread(below, () -> {});
            Thread inB = new Thread(b, () -> {});
            assertThat(waitsA.owns(inA)).as("group membership alone is not registration").isFalse();
            assertThat(waitsA.owns(inBelow)).isFalse();
            waitsA.register(inA);
            waitsA.register(inBelow);
            assertThat(waitsA.owns(inA)).isTrue();
            assertThat(waitsA.owns(inBelow)).isTrue();
            assertThatThrownBy(() -> waitsA.register(inA)).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> waitsA.register(inB)).isInstanceOf(IllegalStateException.class);
            assertThat(waitsA.owns(inB)).as("a thread of another group, run or not").isFalse();
            assertThat(waitsA.owns(Thread.currentThread())).as("the test's own thread is outside").isFalse();
            assertThatThrownBy(() -> RunWaits.open(a)).as("a run is opened once").isInstanceOf(IllegalStateException.class);
        } finally {
            waitsA.close();
        }
    }
}
