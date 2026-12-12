// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.junit5;

import java.util.Map;
import java.util.concurrent.CountDownLatch;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendProvider;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.backends.inmemory.InMemoryBackend;

/**
 * A backend whose creation does not return until the test lets it, so that a run is deterministically still going while a test
 * asserts what the extension does about it: the run's thread tells the test it has arrived ({@link #entered()}) and then waits, and
 * cancelling the run interrupts it. Nothing here depends on elapsed time.
 */
public final class BlockingBackendProvider implements BackendProvider {

    private static volatile CountDownLatch entered = new CountDownLatch(1);
    private static volatile CountDownLatch release = new CountDownLatch(1);

    static void reset() {
        entered = new CountDownLatch(1);
        release = new CountDownLatch(1);
    }

    /** Counts down once a run is inside the backend, blocked. */
    static CountDownLatch entered() {
        return entered;
    }

    @Override
    public String name() {
        return "blocking";
    }

    @Override
    public ClusterBackend create(Map<String, String> config) {
        entered.countDown();
        try {
            release.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("the run was cancelled while the backend was being created", e);
        }
        return new InMemoryBackend();
    }
}
