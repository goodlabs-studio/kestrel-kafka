// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterHandle;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityRegistry;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterRequest;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;

/**
 * ADR-0014 P3: a mutation racing {@code close()} either completes before the release or fails {@code Closed}; it never
 * reaches a released session. Deterministic: latches and a bounded spin, no sleeps.
 */
class ClusterHandleCloseCoordinationTest {

    private final RecordingBackend backend = new RecordingBackend();
    private final ExecutorService threads = Executors.newCachedThreadPool();

    @Test
    void closeWaitsForAMutationInFlightAndALaterMutationFailsClosed() throws Exception {
        ClusterHandle handle = new ClusterOpeningService(backend, CompatibilityRegistry.knowingNothing())
                .open(ClusterRequest.of(new ClusterSpecification(1, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(3, 7))))
                .opened().orElseThrow();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch gate = new CountDownLatch(1);
        backend.mutationScript = m -> {
            if (m instanceof ClusterMutation.CreateTopic create && create.topic().name().equals("slow")) {
                entered.countDown();
                try {
                    gate.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                backend.events.add("mutation-end");
            }
        };
        Future<?> mutation = threads.submit(() -> handle.mutations().execute(new ClusterMutation.CreateTopic(new TopicSpec("slow", 1))));
        assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue();

        Future<?> closer = threads.submit(handle::close);
        // Spin (bounded) until the close has begun: from then on a new mutation is refused, never sent.
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        int attempt = 0;
        boolean refused = false;
        while (!refused && System.nanoTime() < deadline) {
            try {
                handle.mutations().execute(new ClusterMutation.CreateTopic(new TopicSpec("late" + attempt++, 1)));
            } catch (BackendError.Closed closed) {
                refused = true;
            }
        }

        assertThat(refused).as("a mutation that arrives once close has begun fails Closed").isTrue();
        assertThat(backend.sessionsClosed.get()).as("the release waits for the mutation in flight").isZero();
        gate.countDown();
        mutation.get(10, TimeUnit.SECONDS);
        closer.get(10, TimeUnit.SECONDS);
        assertThat(backend.events).as("the mutation completed before the release").containsExactly("mutation-end", "close");
        assertThatThrownBy(() -> handle.mutations()).isInstanceOf(BackendError.Closed.class);
        threads.shutdownNow();
    }
}
