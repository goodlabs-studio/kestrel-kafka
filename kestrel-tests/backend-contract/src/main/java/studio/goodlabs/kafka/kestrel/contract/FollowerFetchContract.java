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
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;

/**
 * Required of a backend that advertises {@code cluster.mutation.set-followers} (ask 10, follower fetch): naming a broker a
 * follower of a partition lets it serve Fetch for it, and nothing else changes.
 *
 * <ul>
 *   <li>Given three brokers and a partition one of them leads, a broker that does not lead answers a Fetch for the partition
 *       with {@code NOT_LEADER_OR_FOLLOWER} to begin with; once it is named it serves the partition, the leader still does,
 *       a broker that was not named still does not, and naming none restores the leader alone;
 *   <li>a broker the cluster does not have, or a partition it does not have, is an error and changes nothing, never a no-op.
 * </ul>
 *
 * The answers are read as a client reads them: a Fetch written by hand and sent to each broker, so no client library
 * interprets or retries the error.
 */
public interface FollowerFetchContract extends BackendContractFixture {

    CapabilityId SET_FOLLOWERS = new CapabilityId("cluster.mutation.set-followers");
    TopicPartition PARTITION = new TopicPartition("contract-topic", 0);
    int NOT_LEADER_OR_FOLLOWER = 6;

    /** How a backend's test class learns who leads a partition and what each broker answers to a Fetch for it. */
    interface FollowerView {

        int leaderOf(ClusterSession session, TopicPartition partition);

        /**
         * The error code in the answer of the broker {@code broker} (an index into the bootstrap addresses) to one Fetch of
         * {@code partition} from offset 0 written by hand, 0 for none.
         */
        int fetchErrorFrom(ClusterSession session, int broker, TopicPartition partition);
    }

    default Optional<FollowerView> followerView() {
        return Optional.empty();
    }

    private FollowerView requireView() {
        return followerView().orElseThrow(() -> new AssertionError(
                "the backend advertises set-followers but its test class supplies no FollowerView to prove it"));
    }

    private static ClusterSpecification threeBrokers() {
        return new ClusterSpecification(3, List.of(new TopicSpec(PARTITION.topic(), 1)), KafkaTarget.of(3, 7));
    }

    private static ClusterMutation followers(int... brokers) {
        return new ClusterMutation.SetFollowers(PARTITION, java.util.Arrays.stream(brokers).mapToObj(BrokerId::new).toList());
    }

    private void assumeAdvertised() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(SET_FOLLOWERS), "no follower change is advertised");
    }

    @Test
    default void aNamedFollowerServesFetchUntilTheLeaderAloneIsRestored() {
        assumeAdvertised();
        FollowerView view = requireView();
        try (ClusterSession session = createBackend().start(threeBrokers())) {
            int leader = view.leaderOf(session, PARTITION);
            int follower = (leader + 1) % 3;
            int bystander = (leader + 2) % 3;
            assertThat(view.fetchErrorFrom(session, leader, PARTITION)).as("the leader serves its partition").isZero();
            assertThat(view.fetchErrorFrom(session, follower, PARTITION))
                    .as("a broker that does not lead answers NOT_LEADER_OR_FOLLOWER to begin with").isEqualTo(NOT_LEADER_OR_FOLLOWER);

            session.mutations().execute(followers(follower));
            assertThat(view.fetchErrorFrom(session, follower, PARTITION)).as("the named follower serves the partition").isZero();
            assertThat(view.fetchErrorFrom(session, bystander, PARTITION))
                    .as("a broker that was not named still does not").isEqualTo(NOT_LEADER_OR_FOLLOWER);
            assertThat(view.fetchErrorFrom(session, leader, PARTITION)).as("the leader still serves").isZero();
            assertThat(view.leaderOf(session, PARTITION)).as("who leads is not changed").isEqualTo(leader);

            session.mutations().execute(followers());
            assertThat(view.fetchErrorFrom(session, follower, PARTITION))
                    .as("naming none restores the leader alone").isEqualTo(NOT_LEADER_OR_FOLLOWER);
        }
    }

    @Test
    default void aBrokerOrAPartitionTheClusterDoesNotHaveIsAnErrorAndChangesNothing() {
        assumeAdvertised();
        FollowerView view = requireView();
        try (ClusterSession session = createBackend().start(threeBrokers())) {
            int leader = view.leaderOf(session, PARTITION);
            int follower = (leader + 1) % 3;
            assertThatThrownBy(() -> session.mutations().execute(followers(9)))
                    .as("a broker the cluster does not have").isInstanceOf(BackendError.class);
            assertThatThrownBy(() -> session.mutations().execute(
                            new ClusterMutation.SetFollowers(new TopicPartition("absent", 0), List.of(new BrokerId(follower)))))
                    .as("a partition the cluster does not have").isInstanceOf(BackendError.class);
            assertThat(view.fetchErrorFrom(session, follower, PARTITION))
                    .as("a refused change changed nothing").isEqualTo(NOT_LEADER_OR_FOLLOWER);
        }
    }
}
