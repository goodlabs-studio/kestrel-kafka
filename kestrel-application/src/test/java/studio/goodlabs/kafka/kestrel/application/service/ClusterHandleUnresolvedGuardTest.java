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
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterHandle;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityRegistry;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterRequest;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;

/**
 * Given a mutation whose effect is unknown ({@code BackendError.Unresolved}), when the caller sends a
 * mutation that conflicts with it, then the handle refuses it before it reaches the backend: a second
 * change on top of an unknown one would make the cluster's state unknowable. The guard lasts until the
 * handle's session ends (the remote surface reconciles by operation; Java has no such call, so a caller
 * that needs to continue opens a new cluster). A mutation on another boundary, a definite refusal and a
 * read are unaffected (docs/design/java-remote-mapping.md section 2.2).
 */
class ClusterHandleUnresolvedGuardTest {

    private static final BackendError.Unresolved UNRESOLVED = new BackendError.Unresolved(
            "executing mutation", BackendError.Unresolved.Cause.TIMEOUT, "no answer", null);

    private final RecordingBackend backend = new RecordingBackend();

    private ClusterHandle open() {
        return new ClusterOpeningService(backend, CompatibilityRegistry.knowingNothing())
                .open(ClusterRequest.of(new ClusterSpecification(3, List.of(new TopicSpec("orders", 2)), KafkaTarget.of(3, 7))))
                .opened()
                .orElseThrow();
    }

    private static ClusterMutation create(String topic) {
        return new ClusterMutation.CreateTopic(new TopicSpec(topic, 1));
    }

    @Test
    void aConflictingMutationIsRefusedAfterAnUnresolvedOneAndNeverReachesTheBackend() {
        ClusterHandle handle = open();
        backend.mutationScript = m -> {
            throw UNRESOLVED;
        };
        assertThatThrownBy(() -> handle.mutations().execute(create("payments"))).isSameAs(UNRESOLVED);
        backend.mutationScript = m -> {};

        assertThatThrownBy(() -> handle.mutations().execute(new ClusterMutation.DeleteTopic("payments")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("payments")
                .hasMessageContaining("unresolved");

        assertThat(backend.mutationsReceived).as("only the first mutation was sent").hasSize(1);
    }

    @Test
    void aLeaderMoveOnTheSameTopicConflictsWithAnUnresolvedTopicMutation() {
        ClusterHandle handle = open();
        backend.mutationScript = m -> {
            throw UNRESOLVED;
        };
        assertThatThrownBy(() -> handle.mutations().execute(new ClusterMutation.DeleteTopic("orders")))
                .isSameAs(UNRESOLVED);
        backend.mutationScript = m -> {};

        assertThatThrownBy(() -> handle.mutations().execute(
                        new ClusterMutation.MoveLeader(new TopicPartition("orders", 0), new BrokerId(1))))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void anyBrokerMutationConflictsWithAnUnresolvedBrokerMutation() {
        ClusterHandle handle = open();
        backend.mutationScript = m -> {
            throw UNRESOLVED;
        };
        assertThatThrownBy(() -> handle.mutations().execute(ClusterMutation.AddBroker.next())).isSameAs(UNRESOLVED);
        backend.mutationScript = m -> {};

        assertThatThrownBy(() -> handle.mutations().execute(new ClusterMutation.RemoveBroker(new BrokerId(2))))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void aMutationOnAnotherBoundaryIsNotRefused() {
        ClusterHandle handle = open();
        backend.mutationScript = m -> {
            throw UNRESOLVED;
        };
        assertThatThrownBy(() -> handle.mutations().execute(create("payments"))).isSameAs(UNRESOLVED);
        backend.mutationScript = m -> {};

        handle.mutations().execute(create("shipping"));
        handle.mutations().execute(ClusterMutation.AddBroker.next());

        assertThat(backend.mutationsReceived).hasSize(3);
    }

    @Test
    void aDefiniteRefusalLeavesNothingUnresolvedSoTheSameMutationMayBeTriedAgain() {
        ClusterHandle handle = open();
        backend.mutationScript = m -> {
            throw new BackendError.AlreadyExists("topic payments exists");
        };
        assertThatThrownBy(() -> handle.mutations().execute(create("payments")))
                .isInstanceOf(BackendError.AlreadyExists.class);
        backend.mutationScript = m -> {};

        handle.mutations().execute(new ClusterMutation.DeleteTopic("payments"));

        assertThat(backend.mutationsReceived).hasSize(2);
    }

    // --- concurrency: the conflict boundary is reserved for the whole call (ADR-0014 P3, P7) ---

    private static final long BOUND_SECONDS = 10;

    /** Runs {@code first} on its own thread and returns once the backend call has begun and is held. */
    private Future<?> startHeld(ExecutorService pool, ClusterHandle handle, ClusterMutation first,
            CountDownLatch entered, CountDownLatch release, Supplier<RuntimeException> outcome) throws Exception {
        backend.mutationScript = m -> {
            if (m == first) {
                entered.countDown();
                try {
                    if (!release.await(BOUND_SECONDS, TimeUnit.SECONDS)) {
                        throw new AssertionError("the test never released the first mutation");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
                RuntimeException result = outcome.get();
                if (result != null) {
                    throw result;
                }
            }
        };
        Future<?> running = pool.submit(() -> handle.mutations().execute(first));
        if (!entered.await(BOUND_SECONDS, TimeUnit.SECONDS)) {
            throw new AssertionError("the first mutation never reached the backend");
        }
        return running;
    }

    @Test
    void aConflictingMutationWhileOneIsInFlightIsRefusedAndNeverReachesTheBackendEvenIfTheFirstEndsUnresolved()
            throws Exception {
        ClusterHandle handle = open();
        ExecutorService pool = Executors.newCachedThreadPool();
        try {
            ClusterMutation first = create("payments");
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            Future<?> running = startHeld(pool, handle, first, entered, release, () -> UNRESOLVED);

            assertThatThrownBy(() -> handle.mutations().execute(new ClusterMutation.DeleteTopic("payments")))
                    .as("the boundary is reserved by the call in flight")
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("in flight");
            release.countDown();
            assertThatThrownBy(() -> running.get(BOUND_SECONDS, TimeUnit.SECONDS)).hasCause(UNRESOLVED);

            assertThatThrownBy(() -> handle.mutations().execute(new ClusterMutation.DeleteTopic("payments")))
                    .as("and once the first ended unresolved the boundary stays refused")
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("unresolved");
            assertThat(backend.mutationsReceived).as("only the first reached the backend").containsExactly(first);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void mutationsOnIndependentBoundariesProceedWhileAnotherIsInFlight() throws Exception {
        ClusterHandle handle = open();
        ExecutorService pool = Executors.newCachedThreadPool();
        try {
            ClusterMutation first = create("payments");
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            Future<?> running = startHeld(pool, handle, first, entered, release, () -> null);

            handle.mutations().execute(create("shipping"));
            handle.mutations().execute(ClusterMutation.AddBroker.next());

            release.countDown();
            running.get(BOUND_SECONDS, TimeUnit.SECONDS);
            assertThat(backend.mutationsReceived).hasSize(3);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void theReservationIsReleasedWhenTheFirstEndsWithADefiniteErrorSoTheBoundaryIsUsableAgain() throws Exception {
        ClusterHandle handle = open();
        ExecutorService pool = Executors.newCachedThreadPool();
        try {
            ClusterMutation first = create("payments");
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            BackendError.AlreadyExists refusal = new BackendError.AlreadyExists("topic payments exists");
            Future<?> running = startHeld(pool, handle, first, entered, release, () -> refusal);
            release.countDown();
            assertThatThrownBy(() -> running.get(BOUND_SECONDS, TimeUnit.SECONDS)).hasCause(refusal);

            handle.mutations().execute(new ClusterMutation.DeleteTopic("payments"));

            assertThat(backend.mutationsReceived).hasSize(2);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void theReservationIsReleasedWhenTheBackendCallThrowsAnUncheckedFailure() {
        ClusterHandle handle = open();
        backend.mutationScript = m -> {
            throw new IllegalArgumentException("defect");
        };
        assertThatThrownBy(() -> handle.mutations().execute(create("payments"))).isInstanceOf(IllegalArgumentException.class);
        backend.mutationScript = m -> {};

        handle.mutations().execute(create("payments"));

        assertThat(backend.mutationsReceived).hasSize(2);
    }

    @Test
    void theGuardEndsWithTheSessionSoANewClusterStartsClean() {
        ClusterHandle first = open();
        backend.mutationScript = m -> {
            throw UNRESOLVED;
        };
        assertThatThrownBy(() -> first.mutations().execute(create("payments"))).isSameAs(UNRESOLVED);
        backend.mutationScript = m -> {};
        first.close();

        assertThatThrownBy(() -> first.mutations()).isInstanceOf(BackendError.Closed.class);
        open().mutations().execute(create("payments"));
    }
}
