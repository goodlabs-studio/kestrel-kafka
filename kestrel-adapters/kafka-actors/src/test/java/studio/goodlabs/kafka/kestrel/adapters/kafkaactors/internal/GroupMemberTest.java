// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.common.KafkaException;
import org.junit.jupiter.api.Test;

/**
 * A group member's lifecycle and evidence contract, against a controlled consumer. The assertions are about what the member did (which
 * calls, in which order, with which arguments, and who still owns what), never about how long anything took.
 */
class GroupMemberTest {
    private static final long FAR = TimeUnit.SECONDS.toNanos(ControlledPeer.WATCHDOG_SECONDS);

    private static GroupMember member(String name, FakeMemberConsumer consumer, int maxFaults) {
        return new GroupMember(name, "t", consumer, maxFaults);
    }

    private static GroupMember startedMember(String name, FakeMemberConsumer consumer) throws InterruptedException {
        var member = new GroupMember(name, "t", consumer);
        member.start();
        if (!consumer.entered.await(ControlledPeer.WATCHDOG_SECONDS, TimeUnit.SECONDS)) {
            member.close(System.nanoTime() + FAR); // never leave a started worker behind
            throw new AssertionError("the poll worker of " + name + " is not polling");
        }
        return member;
    }

    // ---- evidence retention -------------------------------------------------------------------------------------------------

    @Test void faultsWithinTheRetentionLimitAreReadBackInFull() {
        var member = member("m", new FakeMemberConsumer("m", new ArrayList<>()), 3);
        for (int i = 0; i < 3; i++) member.record(new KafkaException("failure " + i));
        assertEquals(3, member.faultsSoFar().size());
        assertEquals(3, member.errorsSoFar().size());
    }

    @Test void anErrorBeyondTheRetentionLimitMakesEveryReadFailInsteadOfSilentlyOmittingIt() {
        var member = member("m", new FakeMemberConsumer("m", new ArrayList<>()), 3);
        for (int i = 0; i < 4; i++) member.record(new KafkaException("failure " + i));
        var failure = assertThrows(IllegalStateException.class, member::faultsSoFar);
        assertTrue(failure.getMessage().contains("not retained"), failure.getMessage());
        assertThrows(IllegalStateException.class, member::errorsSoFar);
        assertThrows(IllegalStateException.class, () -> member.await(() -> true, 100, "anything"));
    }

    @Test void evidenceLossFailsTheTerminalCheckWithoutAnyErrorCheckingAction() {
        var member = member("m", new FakeMemberConsumer("m", new ArrayList<>()), 2);
        for (int i = 0; i < 3; i++) member.record(new KafkaException("failure " + i));
        assertThrows(IllegalStateException.class, member::verifyTerminal);
    }

    @Test void aPollWorkerFailureAfterTheLastSuccessfulObservationFailsTheTerminalCheck() {
        var member = member("m", new FakeMemberConsumer("m", new ArrayList<>()), 3);
        member.verifyTerminal();
        member.failed(new IllegalStateException("poll thread died"));
        var failure = assertThrows(IllegalStateException.class, member::verifyTerminal);
        assertTrue(failure.getMessage().contains("failed"), failure.getMessage());
    }

    @Test void aCleanMemberPassesTheTerminalCheck() {
        member("m", new FakeMemberConsumer("m", new ArrayList<>()), 3).verifyTerminal();
    }

    // ---- close: deadline, interruption, signalling, ownership ----------------------------------------------------------------

    @Test void anExhaustedBudgetGivesTheConsumerCloseNoTimeAtAll() {
        var consumer = new FakeMemberConsumer("m", new ArrayList<>());
        var member = member("m", consumer, 3); // never started: nothing to wait for
        member.close(System.nanoTime() - 1);
        assertEquals(Duration.ZERO, consumer.closeTimeout, "an expired deadline must not be granted a fresh minimum");
        assertEquals(1, consumer.closes);
    }

    @Test void theConsumerCloseNeverReceivesMoreThanTheTimeLeftOnTheSharedDeadline() {
        var consumer = new FakeMemberConsumer("m", new ArrayList<>());
        var member = member("m", consumer, 3);
        long deadline = System.nanoTime() + FAR;
        member.close(deadline);
        assertTrue(consumer.closeTimeout.toNanos() <= FAR, "received " + consumer.closeTimeout);
        assertTrue(consumer.closeTimeout.toNanos() > 0, "time remained, so the close was given some of it");
    }

    @Test void closingWithTheInterruptFlagAlreadySetClosesTheConsumerWithTheFlagClearedAndRestoresItAfterwards() {
        var consumer = new FakeMemberConsumer("m", new ArrayList<>());
        var member = member("m", consumer, 3); // never started: the worker is already finished
        Thread.currentThread().interrupt();
        try {
            member.close(System.nanoTime() + FAR);
            assertEquals(1, consumer.closes);
            assertFalse(consumer.interruptedAtClose, "the consumer is closed without a pending interruption that would abort it");
            assertTrue(Thread.currentThread().isInterrupted(), "the caller's interruption is preserved");
        } finally { Thread.interrupted(); }
    }

    @Test void everyMemberIsSignalledToStopBeforeAnyConsumerIsClosedAndAllShareTheDeadline() throws Exception {
        var log = new ArrayList<String>();
        var owned = new LinkedHashMap<String, GroupMember>();
        var consumers = new ArrayList<FakeMemberConsumer>();
        try {
            for (int i = 0; i < 3; i++) {
                var consumer = new FakeMemberConsumer("m" + i, log);
                consumers.add(consumer);
                owned.put("m" + i, startedMember("m" + i, consumer));
            }
            long start = System.nanoTime();
            long deadline = start + FAR;

            var failures = GroupMember.closeAll(owned, deadline);

            assertTrue(failures.isEmpty(), failures.toString());
            assertTrue(owned.isEmpty(), "closed members are released");
            // Each member's first stop signal (a later close may repeat it harmlessly) precedes the first consumer close of any member.
            int lastFirstWakeup = -1;
            int firstClose = Integer.MAX_VALUE;
            for (var consumer : consumers) lastFirstWakeup = Math.max(lastFirstWakeup, log.indexOf("wakeup:" + consumer.name));
            for (int i = 0; i < log.size(); i++) if (log.get(i).startsWith("close:")) { firstClose = i; break; }
            assertTrue(lastFirstWakeup >= 0 && lastFirstWakeup < firstClose, "all stop signals precede the first close: " + log);
            for (var consumer : consumers) {
                assertEquals(1, consumer.closes);
                assertTrue(consumer.closeTimeout.toNanos() <= deadline - start, consumer.name + " was given " + consumer.closeTimeout + ", more than the shared budget");
            }
        } finally {
            GroupMember.closeAll(owned, System.nanoTime() + FAR); // whatever an assertion left running is stopped; idempotent for closed members
        }
    }

    @Test void aMemberWhoseWorkerWillNotStopStaysOwnedItsConsumerIsLeftAloneAndALaterCloseCompletes() throws Exception {
        var log = new ArrayList<String>();
        var consumer = new FakeMemberConsumer("stubborn", log);
        consumer.ignoreWakeups = true; // its poll does not return on wake-up, as a hung native poll would not
        var owned = new LinkedHashMap<String, GroupMember>();
        owned.put("stubborn", startedMember("stubborn", consumer));
        try {
            var failures = GroupMember.closeAll(owned, System.nanoTime() - 1); // an already-expired deadline: the failure is immediate
            assertEquals(1, failures.size());
            assertTrue(owned.containsKey("stubborn"), "ownership is retained when the member could not be stopped");
            assertEquals(0, consumer.closes, "the consumer is not closed underneath its still-running owner");
        } finally {
            consumer.release.countDown();
        }
        var retry = GroupMember.closeAll(owned, System.nanoTime() + FAR);
        assertTrue(retry.isEmpty(), retry.toString());
        assertTrue(owned.isEmpty());
        assertEquals(1, consumer.closes, "closed exactly once, by the retry");
    }

    // ---- commit and the wake-up that delivers it ---------------------------------------------------------------------------

    @Test void aWakeUpLeftPendingByTheCommitRequestIsNotTheCommitsOutcomeNorAnObservedError() throws Exception {
        var consumer = new FakeMemberConsumer("m", new ArrayList<>());
        consumer.wakeupsPendingAtCommit = 1; // the poll thread was not inside poll when it was woken, so the commit itself met the wake-up
        var member = startedMember("m", consumer);
        try {
            member.commit(ControlledPeer.WATCHDOG_SECONDS * 1000);
            assertEquals(2, consumer.commitAttempts, "the commit was attempted again once the wake-up had been consumed");
            assertTrue(member.faultsSoFar().isEmpty(), "our own wake-up is not a client error the plan could assert on");
            assertTrue(member.errorsSoFar().isEmpty());
        } finally {
            member.close(System.nanoTime() + FAR);
        }
    }

    @Test void aCommitQueuedWhileTheThreadIsRunningAnotherLeavesNoWakeUpForTheRunningCommitSoNoRequestIsSentTwice() throws Exception {
        var consumer = new FakeMemberConsumer("m", new ArrayList<>());
        var gate = new java.util.concurrent.CountDownLatch(1);
        consumer.commitGate = gate;
        var member = startedMember("m", consumer);
        var pool = java.util.concurrent.Executors.newFixedThreadPool(2);
        try {
            var first = pool.submit(() -> { member.commit(ControlledPeer.WATCHDOG_SECONDS * 1000); return null; });
            assertTrue(consumer.commitEntered.await(ControlledPeer.WATCHDOG_SECONDS, TimeUnit.SECONDS), "the poll thread is inside the first commit");
            var waiter = new java.util.concurrent.atomic.AtomicReference<Thread>();
            var second = pool.submit(() -> { waiter.set(Thread.currentThread()); member.commit(ControlledPeer.WATCHDOG_SECONDS * 1000); return null; });
            // the second commit has queued its task and decided about waking once its caller waits for the task to finish
            long end = System.nanoTime() + FAR;
            while (waiter.get() == null || waiter.get().getState() != Thread.State.TIMED_WAITING) {
                assertTrue(System.nanoTime() < end, "the second commit never reached its wait");
                Thread.onSpinWait();
            }
            gate.countDown();
            first.get(ControlledPeer.WATCHDOG_SECONDS, TimeUnit.SECONDS);
            second.get(ControlledPeer.WATCHDOG_SECONDS, TimeUnit.SECONDS);
            assertEquals(2, consumer.commitAttempts, "each commit was sent once: a wake-up for the second was not left for the first to meet");
        } finally {
            gate.countDown();
            pool.shutdownNow();
            member.close(System.nanoTime() + FAR);
        }
    }

    @Test void twoCommitsQueuedWithinOnePollingIntervalWakeThePollOnceSoNeitherMeetsALeftoverWakeUp() throws Exception {
        var consumer = new FakeMemberConsumer("m", new ArrayList<>());
        var hold = new java.util.concurrent.CountDownLatch(1);
        consumer.holdAfterWake = hold;
        var member = startedMember("m", consumer);
        var pool = java.util.concurrent.Executors.newFixedThreadPool(2);
        try {
            var first = pool.submit(() -> { member.commit(ControlledPeer.WATCHDOG_SECONDS * 1000); return null; });
            assertTrue(consumer.wokenInPoll.await(ControlledPeer.WATCHDOG_SECONDS, TimeUnit.SECONDS), "the first wake-up was consumed inside poll");
            var waiter = new java.util.concurrent.atomic.AtomicReference<Thread>();
            var second = pool.submit(() -> { waiter.set(Thread.currentThread()); member.commit(ControlledPeer.WATCHDOG_SECONDS * 1000); return null; });
            long end = System.nanoTime() + FAR;
            while (waiter.get() == null || waiter.get().getState() != Thread.State.TIMED_WAITING) {
                assertTrue(System.nanoTime() < end, "the second commit never reached its wait");
                Thread.onSpinWait();
            }
            consumer.holdAfterWake = null;
            hold.countDown();
            first.get(ControlledPeer.WATCHDOG_SECONDS, TimeUnit.SECONDS);
            second.get(ControlledPeer.WATCHDOG_SECONDS, TimeUnit.SECONDS);
            assertEquals(2, consumer.commitAttempts, "each commit was sent once: the second wake-up was not left pending for the first to meet");
        } finally {
            hold.countDown();
            pool.shutdownNow();
            member.close(System.nanoTime() + FAR);
        }
    }

    @Test void aPollThatFailsForAnotherReasonAsItIsWokenStillLeavesNoWakeUpForTheCommit() throws Exception {
        var consumer = new FakeMemberConsumer("m", new ArrayList<>());
        consumer.failAfterWake = () -> new KafkaException("the poll failed");
        var member = startedMember("m", consumer);
        try {
            member.commit(ControlledPeer.WATCHDOG_SECONDS * 1000);
            assertEquals(1, consumer.commitAttempts, "the commit was sent once: the wake-up the failed poll left pending was consumed before it");
        } finally {
            member.close(System.nanoTime() + FAR);
        }
    }

    @Test void everyCommitAttemptIsGivenOnlyTheTimeLeftOnOneDeadlineAndNeverARenewedBudget() throws Exception {
        var consumer = new FakeMemberConsumer("m", new ArrayList<>());
        consumer.wakeupsPendingAtCommit = 2;
        var member = startedMember("m", consumer);
        try {
            long deadline = System.nanoTime() + FAR;
            member.commit(deadline, FAR);
            assertEquals(3, consumer.commitAttempts);
            long previous = FAR;
            for (var given : consumer.commitTimeouts) {
                assertTrue(given.toNanos() <= previous, "an attempt received " + given + " after one that received " + previous);
                previous = given.toNanos();
            }
        } finally {
            member.close(System.nanoTime() + FAR);
        }
    }

    @Test void aCommitWhoseDeadlineHasPassedIssuesNoCommitAtAll() throws Exception {
        var consumer = new FakeMemberConsumer("m", new ArrayList<>());
        consumer.wakeupsPendingAtCommit = 1;
        var member = startedMember("m", consumer);
        try {
            assertThrows(java.util.concurrent.TimeoutException.class, () -> member.commit(System.nanoTime() - 1, FAR));
            assertEquals(0, consumer.commitAttempts, "no attempt starts once the one deadline has passed");
        } finally {
            member.close(System.nanoTime() + FAR);
        }
    }

    @Test void anAbandonedCommitIsNeverIssuedLaterWhenThePollThreadFinallyGetsToIt() throws Exception {
        var consumer = new FakeMemberConsumer("m", new ArrayList<>());
        consumer.ignoreWakeups = true; // the poll thread is inside a poll that does not return, so it cannot take the commit up
        var member = startedMember("m", consumer);
        try {
            Thread.currentThread().interrupt(); // the caller is interrupted while it waits: the action is abandoned
            try { assertThrows(InterruptedException.class, () -> member.commit(System.nanoTime() + FAR, FAR)); }
            finally { Thread.interrupted(); }
        } finally {
            consumer.release.countDown(); // the poll thread proceeds and drains whatever is still queued
            member.close(System.nanoTime() + FAR); // joins the poll thread, so it has seen its queue
        }
        assertEquals(0, consumer.commitAttempts, "the abandoned commit was cancelled, not left queued");
    }

    // ---- commit cancellation and the behavioural deadline -------------------------------------------------------------------

    private java.util.concurrent.ExecutorService caller;

    @org.junit.jupiter.api.BeforeEach void startCallers() {
        caller = java.util.concurrent.Executors.newCachedThreadPool(r -> {
            var t = new Thread(r, "kestrel-test-commit-caller");
            t.setDaemon(true);
            return t;
        });
    }

    /** Every caller task is ended, whatever an assertion left running, and its termination is verified. */
    @org.junit.jupiter.api.AfterEach void stopCallers() throws InterruptedException {
        caller.shutdownNow();
        assertTrue(caller.awaitTermination(ControlledPeer.WATCHDOG_SECONDS, TimeUnit.SECONDS), "a commit caller thread did not end");
    }

    @Test void aCommitAbandonedWhileItsAttemptIsAdmittedWaitsForTheAttemptAndIsNeverReportedAsSuccessful() throws Exception {
        var consumer = new FakeMemberConsumer("m", new ArrayList<>());
        consumer.commitGate = new java.util.concurrent.CountDownLatch(1); // the admitted attempt is inside the native call
        var member = startedMember("m", consumer);
        var callerThread = new java.util.concurrent.atomic.AtomicReference<Thread>();
        var failedAt = new java.util.concurrent.atomic.AtomicInteger();
        var abandonedWithAttemptOutstanding = new java.util.concurrent.CompletableFuture<Boolean>();
        member.onAbandoned = abandonedWithAttemptOutstanding::complete;
        var outcome = caller.submit(() -> {
            callerThread.set(Thread.currentThread());
            try { member.commit(System.nanoTime() + FAR, FAR); }
            catch (Exception abandoned) { failedAt.set(FakeMemberConsumer.TICK.incrementAndGet()); throw abandoned; }
            return null;
        });
        try {
            assertTrue(consumer.commitEntered.await(ControlledPeer.WATCHDOG_SECONDS, TimeUnit.SECONDS), "the attempt was admitted and is inside commitSync");
            callerThread.get().interrupt(); // the caller gives up while the admitted native call is still applying its effect
            assertTrue(abandonedWithAttemptOutstanding.get(ControlledPeer.WATCHDOG_SECONDS, TimeUnit.SECONDS),
                    "the gate accepted the abandonment and reported the admitted attempt as still outstanding");
            assertEquals(0, consumer.commitSettledAt, "the native attempt has not settled when the abandonment was accepted");
            consumer.commitGate.countDown(); // only now does the call settle (here it succeeds: its effect was applied)
            var failure = assertThrows(java.util.concurrent.ExecutionException.class, () -> outcome.get(ControlledPeer.WATCHDOG_SECONDS, TimeUnit.SECONDS));
            assertTrue(failure.getCause() instanceof InterruptedException, "an abandoned commit fails even though its attempt succeeded: " + failure.getCause());
            assertEquals(1, consumer.commitAttempts, "the admitted attempt was the last: abandonment admits no further attempt");
            assertTrue(consumer.commitSettledAt != 0 && consumer.commitSettledAt < failedAt.get(),
                    "the abandoned commit failed only after its admitted attempt had settled (settled at " + consumer.commitSettledAt + ", failed at " + failedAt.get() + ")");
        } finally {
            consumer.commitGate.countDown();
            member.close(System.nanoTime() + FAR);
        }
    }

    @Test void aCommitThatCompletesAfterItsBehaviouralDeadlineIsAFailureNotASuccess() throws Exception {
        var now = new java.util.concurrent.atomic.AtomicLong();
        var consumer = new FakeMemberConsumer("m", new ArrayList<>());
        consumer.commitGate = new java.util.concurrent.CountDownLatch(1);
        var member = new GroupMember("m", "t", consumer, 3, now::get);
        member.start();
        try {
            assertTrue(consumer.entered.await(ControlledPeer.WATCHDOG_SECONDS, TimeUnit.SECONDS));
            long deadline = TimeUnit.SECONDS.toNanos(10); // on the controlled clock; the caller waits for completion, not for this to elapse
            var outcome = caller.submit(() -> { member.commit(deadline, FAR); return null; });
            assertTrue(consumer.commitEntered.await(ControlledPeer.WATCHDOG_SECONDS, TimeUnit.SECONDS), "the attempt is inside commitSync");
            now.set(TimeUnit.SECONDS.toNanos(20)); // the behavioural deadline passes while the attempt is outstanding
            consumer.commitGate.countDown(); // and the attempt then completes successfully
            var failure = assertThrows(java.util.concurrent.ExecutionException.class, () -> outcome.get(ControlledPeer.WATCHDOG_SECONDS, TimeUnit.SECONDS));
            assertTrue(failure.getCause() instanceof java.util.concurrent.TimeoutException, "completion after the deadline must not be accepted: " + failure.getCause());
            assertEquals(1, consumer.commitAttempts);
        } finally {
            consumer.commitGate.countDown();
            member.close(System.nanoTime() + FAR);
        }
    }

    @Test void aCommitThatCompletedInTimeIsSuccessfulEvenWhenItsResultIsCollectedAfterTheDeadline() throws Exception {
        // The clock the caller reads says "late" after the caller's first reading, as if it were scheduled long after the commit
        // completed; the clock the worker reads, when the commit completes, says "in time".
        long deadline = TimeUnit.SECONDS.toNanos(10);
        var callerReads = new java.util.concurrent.atomic.AtomicInteger();
        java.util.function.LongSupplier clock = () -> {
            if (Thread.currentThread().getName().startsWith("kestrel-member-")) return 0L;
            return callerReads.getAndIncrement() == 0 ? 0L : TimeUnit.SECONDS.toNanos(20);
        };
        var consumer = new FakeMemberConsumer("m", new ArrayList<>());
        var member = new GroupMember("m", "t", consumer, 3, clock);
        member.start();
        try {
            assertTrue(consumer.entered.await(ControlledPeer.WATCHDOG_SECONDS, TimeUnit.SECONDS));
            member.commit(deadline, FAR); // returns normally: the worker completed it at 0, well before the deadline
            assertEquals(1, consumer.commitAttempts);
        } finally {
            member.close(System.nanoTime() + FAR);
        }
    }
}
