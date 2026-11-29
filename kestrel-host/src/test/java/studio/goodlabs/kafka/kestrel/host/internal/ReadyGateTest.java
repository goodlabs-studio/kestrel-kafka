// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * The stream's backpressure wait: delivery stops while the transport is not ready, goes on when it says it is, ends on
 * cancellation while blocked, and cannot lose a readiness that arrives as the sender is about to wait. No test sleeps: every
 * step is a latch, a thread state or a join with a real-time watchdog that turns a hang into a failure.
 */
class ReadyGateTest {

    private static final long WATCHDOG_MS = 10_000;

    private final List<Thread> workers = new ArrayList<>();

    /** Whatever a failed assertion left running is interrupted and must end, so no test leaves a thread behind. */
    @AfterEach
    void endWorkers() throws InterruptedException {
        for (Thread worker : workers) {
            worker.interrupt();
            worker.join(WATCHDOG_MS);
            assertThat(worker.isAlive()).as("%s ended", worker.getName()).isFalse();
        }
    }

    private static void join(Thread t) throws InterruptedException {
        t.join(WATCHDOG_MS);
        if (t.isAlive()) {
            t.interrupt();
            throw new AssertionError(t.getName() + " did not finish: the wait is not woken");
        }
    }

    private static void waitUntilWaiting(Thread t) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(WATCHDOG_MS);
        while (t.getState() != Thread.State.WAITING) {
            if (System.nanoTime() > deadline) {
                t.interrupt();
                throw new AssertionError(t.getName() + " never began to wait; it is " + t.getState());
            }
            Thread.onSpinWait();
        }
    }

    @Test
    void aSenderWaitsWhileTheTransportIsNotReadyAndGoesOnWhenItIs() throws Exception {
        ReadyGate gate = new ReadyGate();
        AtomicBoolean transportReady = new AtomicBoolean();
        AtomicBoolean result = new AtomicBoolean();
        AtomicBoolean returned = new AtomicBoolean();
        Thread sender = new Thread(() -> {
            try {
                result.set(gate.awaitReady(transportReady::get));
                returned.set(true);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, "sender");
        workers.add(sender);
        sender.start();
        waitUntilWaiting(sender);
        assertThat(returned).as("delivery stops while the transport is not ready").isFalse();

        gate.ready(); // a notice while the transport is not ready releases nothing
        waitUntilWaiting(sender);
        assertThat(returned).isFalse();

        transportReady.set(true);
        gate.ready();
        join(sender);
        assertThat(result).as("it resumes on readiness").isTrue();
    }

    @Test
    void cancellationEndsAWaitThatIsBlockedAndEveryLaterOne() throws Exception {
        ReadyGate gate = new ReadyGate();
        AtomicBoolean result = new AtomicBoolean(true);
        Thread sender = new Thread(() -> {
            try {
                result.set(gate.awaitReady(() -> false));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, "sender");
        workers.add(sender);
        sender.start();
        waitUntilWaiting(sender);

        gate.cancel();
        join(sender);
        assertThat(result).as("a cancelled wait does not report ready").isFalse();
        assertThat(gate.cancelled()).isTrue();
        assertThat(gate.awaitReady(() -> true)).as("a later wait on a cancelled call ends at once").isFalse();
    }

    /**
     * The race: the transport becomes ready after the sender has seen it not ready and before it waits. The check is made
     * under the monitor the notice needs, so the notice is delivered after the sender is waiting, never lost between the two.
     */
    @Test
    void aReadinessThatArrivesBetweenTheCheckAndTheWaitIsNotLost() throws Exception {
        ReadyGate gate = new ReadyGate();
        AtomicBoolean transportReady = new AtomicBoolean();
        CountDownLatch checked = new CountDownLatch(1);
        AtomicInteger checks = new AtomicInteger();
        AtomicBoolean result = new AtomicBoolean();
        Thread sender = new Thread(() -> {
            try {
                result.set(gate.awaitReady(() -> {
                    boolean ready = transportReady.get();
                    if (checks.incrementAndGet() == 1) {
                        checked.countDown(); // the sender has seen "not ready" and is about to wait
                    }
                    return ready;
                }));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, "sender");
        workers.add(sender);
        sender.start();
        assertThat(checked.await(WATCHDOG_MS, TimeUnit.MILLISECONDS)).isTrue();

        transportReady.set(true);
        gate.ready(); // blocks until the sender is waiting, because the sender holds the monitor until then
        join(sender);
        assertThat(result).isTrue();
    }
}
