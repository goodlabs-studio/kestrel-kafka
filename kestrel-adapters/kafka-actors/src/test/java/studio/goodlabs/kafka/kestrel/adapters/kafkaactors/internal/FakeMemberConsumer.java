// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;

/**
 * A consumer under the test's control. Its poll blocks (as a real poll would) until it is woken, unless a scripted failure is set; a
 * stubborn variant ignores wake-ups until it is released. Every wake-up and close is appended, in order, to a shared event log so the
 * tests assert the ordering of those calls and the arguments they received, not how long anything took.
 */
final class FakeMemberConsumer implements MemberConsumer {
    final String name;
    final List<String> log;
    final CountDownLatch entered = new CountDownLatch(1);
    private boolean wakeupPending; // like the real consumer: one pending flag, consumed by the next blocking call
    final CountDownLatch release = new CountDownLatch(1);
    volatile boolean ignoreWakeups;
    volatile Supplier<RuntimeException> pollFailure;
    volatile Duration closeTimeout;
    volatile boolean interruptedAtClose;
    volatile int closes;
    /** Polls that return empty, immediately, before pollFailure (if any) takes effect: successful poll cycles the worker completed. */
    volatile int emptyPollsFirst;
    final CountDownLatch polledEmpty = new CountDownLatch(1);
    /** Commits that throw WakeupException before one succeeds: a wake-up left pending when the thread was not inside poll. */
    volatile int wakeupsPendingAtCommit;
    volatile int commitAttempts;
    /** When set, a commit blocks inside commitSync, after being admitted, until this is counted down. */
    volatile CountDownLatch commitGate;
    final CountDownLatch commitEntered = new CountDownLatch(1);
    /** When set, a poll that consumed a wake-up waits here before it returns, so the thread is still inside poll after the wake-up is gone. */
    volatile CountDownLatch holdAfterWake;
    final CountDownLatch wokenInPoll = new CountDownLatch(1);
    /** When set, the next poll that is woken fails with this instead (once), leaving the wake-up pending as a real consumer does. */
    volatile Supplier<RuntimeException> failAfterWake;
    /** A shared logical clock: the order in which tests observe events across threads, with no reference to elapsed time. */
    static final java.util.concurrent.atomic.AtomicInteger TICK = new java.util.concurrent.atomic.AtomicInteger();
    volatile int commitSettledAt;
    final List<Duration> commitTimeouts = new java.util.concurrent.CopyOnWriteArrayList<>();

    FakeMemberConsumer(String name, List<String> log) { this.name = name; this.log = log; }

    @Override public void subscribe(List<String> topics, ConsumerRebalanceListener listener) { /* not needed */ }

    @Override public ConsumerRecords<byte[], byte[]> poll(Duration timeout) {
        entered.countDown();
        if (timeout.isZero()) {
            // a poll that cannot block: it meets a pending wake-up, as a real consumer's does, and otherwise returns at once
            synchronized (this) { if (wakeupPending) { wakeupPending = false; throw new WakeupException(); } }
            return ConsumerRecords.empty();
        }
        if (emptyPollsFirst > 0) { emptyPollsFirst--; polledEmpty.countDown(); return ConsumerRecords.empty(); }
        var failure = pollFailure;
        if (failure != null) throw failure.get();
        try {
            if (ignoreWakeups) { while (release.getCount() > 0) release.await(); return ConsumerRecords.empty(); }
            synchronized (this) {
                long left = TimeUnit.SECONDS.toNanos(ControlledPeer.WATCHDOG_SECONDS);
                long end = System.nanoTime() + left;
                while (!wakeupPending) {
                    left = end - System.nanoTime();
                    if (left <= 0) throw new IllegalStateException("the fake consumer was never woken");
                    TimeUnit.NANOSECONDS.timedWait(this, left);
                }
                var other = failAfterWake;
                if (other != null) { failAfterWake = null; throw other.get(); } // poll fails for another reason; the wake-up stays pending
                wakeupPending = false; // consumed: the next poll blocks again
            }
            var hold = holdAfterWake;
            if (hold != null) { wokenInPoll.countDown(); hold.await(); } // consumed, but poll has not yet returned to its caller
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        throw new WakeupException();
    }

    @Override public Set<TopicPartition> assignment() { return Set.of(); }

    @Override public void commitSync(Duration timeout) {
        commitAttempts++;
        commitTimeouts.add(timeout);
        commitEntered.countDown();
        var gate = commitGate;
        if (gate != null) {
            try { if (!gate.await(ControlledPeer.WATCHDOG_SECONDS, TimeUnit.SECONDS)) throw new IllegalStateException("the commit gate was never opened"); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }
        commitSettledAt = TICK.incrementAndGet();
        if (wakeupsPendingAtCommit > 0) { wakeupsPendingAtCommit--; throw new WakeupException(); }
        // like the real consumer: a wake-up left pending is met by this blocking call, after its request has already been sent
        synchronized (this) { if (wakeupPending) { wakeupPending = false; throw new WakeupException(); } }
    }

    @Override public void wakeup() {
        synchronized (log) { log.add("wakeup:" + name); }
        synchronized (this) { wakeupPending = true; notifyAll(); }
    }

    @Override public void close(Duration timeout) {
        interruptedAtClose = Thread.currentThread().isInterrupted();
        closeTimeout = timeout;
        closes++;
        synchronized (log) { log.add("close:" + name); }
    }
}
