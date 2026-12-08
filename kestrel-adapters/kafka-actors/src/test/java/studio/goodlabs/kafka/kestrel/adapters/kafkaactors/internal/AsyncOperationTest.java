// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.requests.MetadataRequest;
import org.apache.kafka.common.requests.MetadataResponse;
import org.junit.jupiter.api.Test;

/**
 * The lifecycle of operations that outlive their starting action. Every assertion rests on observed evidence (the peer received the
 * request, the peer saw the connection close, a latch recorded that a worker entered its body); the deadlines used are watchdogs that
 * bound a failing test or deliberately already-expired deadlines, never a measure of how long something took.
 */
class AsyncOperationTest {
    private static long watchdog() { return System.nanoTime() + TimeUnit.SECONDS.toNanos(ControlledPeer.WATCHDOG_SECONDS); }

    private static AsyncOperation<MetadataResponse> blockedMetadataRead(WireConnection wire, String owner) {
        return new AsyncOperation<>(owner, "kestrel-test-" + owner, () -> wire.call(MetadataResponse.class, ApiKeys.METADATA, (short) 9,
                new MetadataRequest.Builder(List.of(), false, (short) 9, (short) 9), "test", 120_000), wire::close);
    }

    @Test void cancellingAWorkerWhoseRequestWasReceivedButNeverAnsweredClosesItsConnectionAndTerminatesIt() throws Exception {
        try (var peer = new ControlledPeer(1)) {
            var wire = WireConnection.open(peer.address(), 5_000);
            var op = blockedMetadataRead(wire, "old").start();
            try {
                peer.awaitRequests(); // the complete Metadata request reached the peer, which now withholds the answer
                assertFalse(op.terminated(), "the worker is blocked on the unanswered request");
                op.cancel();
                peer.awaitClosed(); // the peer observed the connection being closed
                assertTrue(op.terminate(watchdog()), "the worker ends once its socket is closed");
            } finally {
                op.cancel();
                wire.close();
                op.terminate(watchdog());
            }
        }
    }

    @Test void severalWorkersBlockedOnWithheldResponsesAreAllClosedAndTerminatedWithinOneSharedDeadline() throws Exception {
        int count = 4;
        try (var peer = new ControlledPeer(count)) {
            var wires = new ArrayList<WireConnection>();
            var ops = new ArrayList<AsyncOperation<MetadataResponse>>();
            try {
                for (int i = 0; i < count; i++) {
                    var wire = WireConnection.open(peer.address(), 5_000);
                    wires.add(wire);
                    ops.add(blockedMetadataRead(wire, "actor-" + i).start());
                }
                peer.awaitRequests();
                ops.forEach(AsyncOperation::cancel);
                peer.awaitClosed();
                long shared = watchdog();
                for (var op : ops) assertTrue(op.terminate(shared), op.name() + " must terminate");
            } finally {
                ops.forEach(AsyncOperation::cancel);
                wires.forEach(WireConnection::close);
                for (var op : ops) op.terminate(watchdog());
            }
        }
    }

    @Test void anAwaitWhoseDeadlineHasExpiredFailsAtOnceAndLeavesTheWorkerRunningAndOwned() throws Exception {
        var release = new CountDownLatch(1);
        var running = new CountDownLatch(1);
        var op = new AsyncOperation<Integer>("a", "kestrel-test-a", () -> { running.countDown(); release.await(); return 1; }, release::countDown).start();
        try {
            assertTrue(running.await(ControlledPeer.WATCHDOG_SECONDS, TimeUnit.SECONDS), "the worker entered its body");
            assertThrows(TimeoutException.class, () -> op.await(0));
            assertFalse(op.terminated(), "an expired await must not abandon a live worker");
        } finally {
            op.cancel();
            assertTrue(op.terminate(watchdog()));
        }
    }

    @Test void aCompletedAwaitReturnsItsResultOnlyOnceTheWorkerHasEnded() throws Exception {
        var op = new AsyncOperation<Integer>("a", "kestrel-test-a", () -> 7, () -> { }).start();
        try {
            assertEquals(7, op.await(TimeUnit.SECONDS.toMillis(ControlledPeer.WATCHDOG_SECONDS)));
            assertTrue(op.terminated(), "the result may only be taken once the thread has ended");
        } finally {
            op.cancel();
            op.terminate(watchdog());
        }
    }

    @Test void aFailedOperationSurfacesItsFailureAfterItsWorkerEnded() throws Exception {
        var op = new AsyncOperation<Integer>("a", "kestrel-test-a", () -> { throw new java.io.IOException("peer reset"); }, () -> { }).start();
        try {
            var failure = assertThrows(java.io.IOException.class, () -> op.await(TimeUnit.SECONDS.toMillis(ControlledPeer.WATCHDOG_SECONDS)));
            assertEquals("peer reset", failure.getMessage());
            assertTrue(op.terminated());
        } finally {
            op.cancel();
            op.terminate(watchdog());
        }
    }

    @Test void aWorkerThatIgnoresCancellationIsReportedAsNotTerminatedAtAnExpiredDeadlineAndEndsOnceReleased() throws Exception {
        var release = new CountDownLatch(1);
        var running = new CountDownLatch(1);
        // Neither the interrupt nor the unblock hook ends this worker; only the release does.
        var op = new AsyncOperation<Integer>("a", "kestrel-test-stubborn", () -> {
            running.countDown();
            while (release.getCount() > 0) { try { release.await(); } catch (InterruptedException ignored) { /* keeps waiting */ } }
            return 1;
        }, () -> { }).start();
        try {
            assertTrue(running.await(ControlledPeer.WATCHDOG_SECONDS, TimeUnit.SECONDS), "the worker entered its body before it was cancelled");
            op.cancel();
            assertFalse(op.terminate(System.nanoTime() - 1), "against an already-expired deadline a live worker is reported, never assumed stopped");
        } finally {
            release.countDown();
            assertTrue(op.terminate(watchdog()));
        }
    }
}
