// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;

/**
 * Required of a backend that advertises {@code cluster.mutation.move-leader}, and of it alone: a leader
 * move changes the leader a client sees, and one that cannot be applied fails instead of doing nothing.
 * The general {@link CoreCapabilities#CLUSTER_MUTATION} promises no particular kind, so it is proven by
 * {@link MutationCapabilityContract}, and a backend that mutates only topics is not asked to move leaders.
 *
 * <p>The effect is read from the cluster as a client would read it, so the backend's test class
 * supplies a {@link LeaderView}; a backend that advertises leader moves without one fails, because
 * nothing else can show that the move happened.
 */
public interface ClusterMutationContract extends BackendContractFixture {

    CapabilityId MOVE_LEADER = new CapabilityId("cluster.mutation.move-leader");

    /** How a client of the cluster learns who leads a partition. */
    interface LeaderView {
        int leaderOf(ClusterSession session, TopicPartition partition);
    }

    /** The backend's way of asking the cluster for a leader. */
    default Optional<LeaderView> leaderView() {
        return Optional.empty();
    }

    private void assumeMutationAdvertised() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(MOVE_LEADER),
                "moving a leader is not advertised, so its contract does not apply");
    }

    private LeaderView requireLeaderView() {
        return leaderView().orElseThrow(() -> new AssertionError(
                "the backend advertises leader moves but its test class supplies no LeaderView to prove it"));
    }

    private ClusterSpecification threeBrokers() {
        return new ClusterSpecification(3, List.of(new TopicSpec("contract-topic", 1)), KafkaTarget.of(3, 7));
    }

    @Test
    default void movingALeaderChangesTheLeaderAClientSees() {
        assumeMutationAdvertised();
        LeaderView view = requireLeaderView();

        try (ClusterSession session = createBackend().start(threeBrokers())) {
            TopicPartition partition = new TopicPartition("contract-topic", 0);
            int before = view.leaderOf(session, partition);
            int target = (before + 1) % 3;

            session.mutations().execute(new ClusterMutation.MoveLeader(partition, new BrokerId(target)));

            assertThat(view.leaderOf(session, partition)).as("the leader after the move").isEqualTo(target);
        }
    }

    @Test
    default void aMutationThatCannotBeAppliedFailsInsteadOfDoingNothing() {
        assumeMutationAdvertised();

        try (ClusterSession session = createBackend().start(threeBrokers())) {
            assertThatThrownBy(() -> session.mutations().execute(new ClusterMutation.MoveLeader(
                            new TopicPartition("no-such-topic", 0), new BrokerId(0))))
                    .as("a partition that does not exist is not-found (#160)")
                    .isInstanceOf(BackendError.NotFound.class);
        }
    }
}
