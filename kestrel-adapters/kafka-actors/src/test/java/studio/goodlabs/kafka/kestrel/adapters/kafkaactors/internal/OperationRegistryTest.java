// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * The session's ownership boundary for outstanding operations, verified against controlled operation states: what is recorded is the
 * ordering of the cancel and terminate calls, the deadline each receives, and which operations remain owned. No real thread's speed
 * decides any outcome.
 */
class OperationRegistryTest {
    /** An operation whose termination is decided by the test; every call is appended to a shared event log. */
    private static final class Controlled implements OperationRegistry.Managed {
        final String owner;
        final String name;
        final List<String> log;
        boolean stops;
        boolean ended;
        long deadlineReceived = Long.MIN_VALUE;
        Controlled(String owner, String name, boolean stops, List<String> log) { this.owner = owner; this.name = name; this.stops = stops; this.log = log; }
        @Override public String owner() { return owner; }
        @Override public String name() { return name; }
        @Override public void cancel() { log.add("cancel:" + name); }
        @Override public boolean terminate(long deadlineNanos) {
            log.add("terminate:" + name);
            deadlineReceived = deadlineNanos;
            if (stops) ended = true;
            return ended;
        }
        @Override public boolean terminated() { return ended; }
    }

    @Test void everyOperationIsCancelledBeforeAnyIsWaitedForAndEachReceivesTheSameDeadline() {
        var log = new ArrayList<String>();
        var registry = new OperationRegistry();
        var a = new Controlled("x", "a", true, log);
        var b = new Controlled("x", "b", true, log);
        registry.register(ActionId.generated(1), a);
        registry.register(ActionId.generated(2), b);

        assertTrue(registry.terminate(null, 12_345L).isEmpty());

        assertEquals(List.of("cancel:a", "cancel:b", "terminate:a", "terminate:b"), log, "all stop signals precede the first wait");
        assertEquals(12_345L, a.deadlineReceived);
        assertEquals(12_345L, b.deadlineReceived, "one shared absolute deadline, not a budget per operation");
        assertTrue(registry.isEmpty());
    }

    @Test void onlyOperationsConfirmedTerminatedAreReleasedAndFailuresAreAggregated() {
        var log = new ArrayList<String>();
        var registry = new OperationRegistry();
        var stuck = new Controlled("x", "stuck", false, log);
        var ok = new Controlled("x", "ok", true, log);
        var stuckToo = new Controlled("x", "stuck-too", false, log);
        registry.register(ActionId.generated(1), stuck);
        registry.register(ActionId.generated(2), ok);
        registry.register(ActionId.generated(3), stuckToo);

        var failures = registry.terminate("x", 1L);

        assertEquals(2, failures.size(), "every operation was attempted and both failures are reported");
        assertEquals(2, registry.size(), "only the operation that terminated left the registry");
        assertEquals(List.of("cancel:stuck", "cancel:ok", "cancel:stuck-too", "terminate:stuck", "terminate:ok", "terminate:stuck-too"), log);

        stuck.stops = true;
        stuckToo.stops = true;
        assertTrue(registry.terminate("x", 2L).isEmpty(), "ownership was retained, so a retry can complete the cleanup");
        assertTrue(registry.isEmpty());
    }

    @Test void cleanupOfOneOwnerNeverTouchesAnotherOwnersOperations() {
        var log = new ArrayList<String>();
        var registry = new OperationRegistry();
        registry.register(ActionId.generated(1), new Controlled("a", "of-a", true, log));
        registry.register(ActionId.generated(2), new Controlled("b", "of-b", true, log));

        assertTrue(registry.terminate("a", 1L).isEmpty());

        assertEquals(List.of("cancel:of-a", "terminate:of-a"), log);
        assertEquals(1, registry.size());
    }

    @Test void signalCancelsWithoutWaitingOrReleasing() {
        var log = new ArrayList<String>();
        var registry = new OperationRegistry();
        registry.register(ActionId.generated(1), new Controlled("a", "of-a", true, log));
        registry.register(ActionId.generated(2), new Controlled("b", "of-b", true, log));

        registry.signal(null);

        assertEquals(List.of("cancel:of-a", "cancel:of-b"), log);
        assertEquals(2, registry.size());
    }

    @Test void releaseRequiresTheOperationToHaveTerminated() {
        var registry = new OperationRegistry();
        var live = new Controlled("a", "live", false, new ArrayList<>());
        registry.register(ActionId.generated(5), live);
        assertThrows(IllegalStateException.class, () -> registry.release(ActionId.generated(5)));
        assertEquals(1, registry.size());
        live.ended = true;
        registry.release(ActionId.generated(5));
        assertTrue(registry.isEmpty());
    }

    @Test void aDuplicateRegistrationIsRejectedWhileItsWorkerHasNeverBeenStarted() {
        var registry = new OperationRegistry();
        var release = new CountDownLatch(1);
        var first = new AsyncOperation<Integer>("a", "kestrel-test-first", () -> { release.await(); return 1; }, release::countDown);
        var second = new AsyncOperation<Integer>("a", "kestrel-test-second", () -> 2, () -> { });
        registry.register(ActionId.generated(9), first, 1_000).start();
        try {
            assertThrows(IllegalStateException.class, () -> registry.register(ActionId.generated(9), second, 1_000));
            assertFalse(second.started(), "a rejected registration leaves no worker behind: it was never started");
        } finally {
            assertTrue(registry.terminate(null, System.nanoTime() + TimeUnit.SECONDS.toNanos(ControlledPeer.WATCHDOG_SECONDS)).isEmpty());
        }
    }

    @Test void anOperationAlreadyStartedCannotBeRegistered() {
        var registry = new OperationRegistry();
        var op = new AsyncOperation<Integer>("a", "kestrel-test-started", () -> 1, () -> { }).start();
        try {
            assertThrows(IllegalStateException.class, () -> registry.register(ActionId.generated(1), op, 1_000));
        } finally {
            op.cancel();
            op.terminate(System.nanoTime() + TimeUnit.SECONDS.toNanos(ControlledPeer.WATCHDOG_SECONDS));
        }
    }

    @Test void launchOwnsTheOperationBeforeItsWorkerRuns() throws Exception {
        var registry = new OperationRegistry();
        var release = new CountDownLatch(1);
        var entered = new CountDownLatch(1);
        var ownedWhenTheWorkerEntered = new java.util.concurrent.atomic.AtomicBoolean();
        var op = registry.launch(ActionId.generated(3), "a", "kestrel-test-launch", () -> {
            ownedWhenTheWorkerEntered.set(registry.get(ActionId.generated(3)) != null);
            entered.countDown();
            release.await();
            return 1;
        }, release::countDown, 1_000);
        try {
            assertTrue(entered.await(ControlledPeer.WATCHDOG_SECONDS, TimeUnit.SECONDS), "the worker entered its body");
            assertTrue(ownedWhenTheWorkerEntered.get(), "the registry already owned the operation when its worker first ran");
            assertTrue(op.started());
        } finally {
            assertTrue(registry.terminate(null, System.nanoTime() + TimeUnit.SECONDS.toNanos(ControlledPeer.WATCHDOG_SECONDS)).isEmpty());
        }
    }
}
