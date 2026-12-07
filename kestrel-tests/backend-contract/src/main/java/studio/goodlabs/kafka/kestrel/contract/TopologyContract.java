// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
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
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * Required of a backend that advertises {@code state.read.topology} (D1-11) or
 * {@code state.field.topology.leader-epoch} (D5b-12): the topology the backend holds is read as a witness at a
 * frontier, and it is true. A topic the backend does not have is not a topic with no partitions; the leaders are the
 * ones a client sees in Metadata (through the {@link ClusterMutationContract.LeaderView} the test class supplies, an
 * unmodified Kafka client); a group's coordinator is the one a client is told (through the
 * {@link CoordinatorRehashContract.CoordinatorView}); and a mutation shows in the next read.
 *
 * <p>Concurrent mutations (D1-13): the backend serialises them, in an order it does not promise, and every mutation is
 * accounted for. Of several creations of one topic exactly one succeeds and the others are already-exists; creations
 * of distinct topics all happen; leader moves of one partition to different brokers all succeed, the leader is one
 * of the targets and the leader epoch counts the moves.
 */
public interface TopologyContract extends BackendContractFixture {

    CapabilityId TOPOLOGY = StateQuery.capabilityOf("topology");
    CapabilityId LEADER_EPOCH = new CapabilityId("state.field.topology.leader-epoch");
    CapabilityId TRANSACTION_COORDINATOR = new CapabilityId("state.field.topology.transaction-coordinator");
    CapabilityId SHARE_COORDINATOR = new CapabilityId("state.field.topology.share-coordinator");

    /** Whether this contract applies to a capability. */
    static boolean isTopologyId(CapabilityId id) {
        return id.equals(TOPOLOGY) || id.equals(LEADER_EPOCH) || id.equals(TRANSACTION_COORDINATOR) || id.equals(SHARE_COORDINATOR);
    }

    private boolean advertised(CapabilityId id) {
        return createBackend().capabilities().supports(id);
    }

    private void assumeAdvertised(CapabilityId id) {
        Assumptions.assumeTrue(advertised(id), id + " is not advertised, so its contract does not apply");
    }

    private ClusterSpecification cluster(int brokers, int partitions) {
        return new ClusterSpecification(brokers, List.of(new TopicSpec("contract-topic", partitions)), KafkaTarget.of(3, 7));
    }

    private static StateValue.TopologyValue read(ClusterSession session, Set<String> topics, Set<String> groups) {
        StateSnapshot snapshot = session.state().snapshot(
                new StateRequest(new StateQuery.Topology(topics, groups), ConsistencyGuarantee.AT_LEAST_FRONTIER));
        assertThat(snapshot.answer()).as("the backend answers a topology read").isInstanceOf(StateAnswer.Present.class);
        assertThat(snapshot.frontier()).as("the witness relates to a frontier").isPresent();
        return (StateValue.TopologyValue) ((StateAnswer.Present) snapshot.answer()).value();
    }

    private static StateValue.TopologyValue read(ClusterSession session, String... topics) {
        return read(session, Set.of(topics), Set.of());
    }

    private static StateValue.TopicTopology topic(StateValue.TopologyValue value, String name) {
        return value.topics().stream().filter(t -> t.topic().equals(name)).findFirst().orElseThrow();
    }

    private static StateValue.PartitionLeader partition(StateValue.TopicTopology topic, int partition) {
        return topic.partitions().stream().filter(p -> p.partition() == partition).findFirst().orElseThrow();
    }

    @Test
    default void aTopicTheBackendDoesNotHaveIsNotATopicWithNoPartitions() {
        assumeAdvertised(TOPOLOGY);
        try (ClusterSession session = createBackend().start(cluster(1, 1))) {
            StateValue.TopologyValue value = read(session, "contract-topic", "never-created");

            assertThat(topic(value, "contract-topic").exists()).isTrue();
            StateValue.TopicTopology absent = topic(value, "never-created");
            assertThat(absent.exists()).isFalse();
            assertThat(absent.partitions()).isEmpty();
            assertThat(absent.topicId()).isEmpty();
        }
    }

    @Test
    default void theTopologyNamesTheBrokersThePartitionsAndTheirLeaders() {
        assumeAdvertised(TOPOLOGY);
        try (ClusterSession session = createBackend().start(cluster(3, 2))) {
            StateValue.TopologyValue value = read(session, "contract-topic");

            assertThat(value.brokers()).as("the brokers there are, in id order").hasSize(3).isSorted();
            StateValue.TopicTopology topic = topic(value, "contract-topic");
            assertThat(topic.topicId()).as("this incarnation of the topic").isNotBlank();
            assertThat(topic.replicationFactor()).isPositive();
            assertThat(topic.partitions()).extracting(StateValue.PartitionLeader::partition).containsExactly(0, 1);
            assertThat(topic.partitions()).allSatisfy(p -> assertThat(value.brokers()).contains(p.leader()));
        }
    }

    @Test
    default void theLeadersAreTheOnesAClientSees() {
        assumeAdvertised(TOPOLOGY);
        ClusterMutationContract.LeaderView view = topologyLeaderView().orElseThrow(() -> new AssertionError(
                "the backend advertises the topology witness but its test class supplies no LeaderView to show it is true"));
        try (ClusterSession session = createBackend().start(cluster(3, 2))) {
            StateValue.TopicTopology topic = topic(read(session, "contract-topic"), "contract-topic");

            for (StateValue.PartitionLeader leader : topic.partitions()) {
                assertThat(view.leaderOf(session, new TopicPartition("contract-topic", leader.partition())))
                        .as("the leader of partition %d a client sees", leader.partition())
                        .isEqualTo(leader.leader());
            }
        }
    }

    default Optional<ClusterMutationContract.LeaderView> topologyLeaderView() {
        return Optional.empty();
    }

    default Optional<CoordinatorRehashContract.CoordinatorView> topologyCoordinatorView() {
        return Optional.empty();
    }

    @Test
    default void aGroupsCoordinatorIsABrokerAndTheOneAClientIsTold() {
        assumeAdvertised(TOPOLOGY);
        CoordinatorRehashContract.CoordinatorView view = topologyCoordinatorView().orElseThrow(() -> new AssertionError(
                "the backend advertises the topology witness but its test class supplies no CoordinatorView to show it is true"));
        try (ClusterSession session = createBackend().start(cluster(3, 1))) {
            StateValue.TopologyValue value = read(session, Set.of(), Set.of("g-one", "g-two"));

            assertThat(value.coordinators()).extracting(StateValue.GroupCoordinator::group).containsExactly("g-one", "g-two");
            for (StateValue.GroupCoordinator coordinator : value.coordinators()) {
                assertThat(value.brokers()).contains(coordinator.coordinator());
                assertThat(view.coordinatorOf(session, coordinator.group()))
                        .as("the coordinator of %s a client is told", coordinator.group())
                        .isEqualTo(coordinator.coordinator());
            }
        }
    }

    @Test
    default void aTransactionalIdsCoordinatorIsABrokerAndTheOneAClientIsToldNotTheGroupsOfTheSameName() {
        assumeAdvertised(TRANSACTION_COORDINATOR);
        CoordinatorRehashContract.CoordinatorView view = topologyCoordinatorView().orElseThrow(() -> new AssertionError(
                "the backend advertises the transaction coordinator witness but its test class supplies no CoordinatorView to show it is true"));
        try (ClusterSession session = createBackend().start(cluster(3, 1))) {
            Set<String> names = Set.of("same-name", "t-two");
            StateValue.TopologyValue value = (StateValue.TopologyValue) ((StateAnswer.Present) session.state().snapshot(
                    new StateRequest(new StateQuery.Topology(Set.of(), Set.of("same-name"), names), ConsistencyGuarantee.AT_LEAST_FRONTIER)).answer()).value();

            assertThat(value.transactionCoordinators()).extracting(StateValue.TransactionCoordinator::transactionalId).containsExactlyInAnyOrder("same-name", "t-two");
            for (StateValue.TransactionCoordinator coordinator : value.transactionCoordinators()) {
                assertThat(value.brokers()).contains(coordinator.coordinator());
                assertThat(view.coordinatorOfTransaction(session, coordinator.transactionalId()))
                        .as("the transaction coordinator of %s a client is told", coordinator.transactionalId())
                        .isEqualTo(coordinator.coordinator());
            }
            if (createBackend().capabilities().supports(CoordinatorMoveContract.MOVE_TRANSACTION_COORDINATOR)) {
                int group = value.coordinators().get(0).coordinator();
                int transaction = value.transactionCoordinators().stream().filter(c -> c.transactionalId().equals("same-name")).findFirst().orElseThrow().coordinator();
                int target = (transaction + 1) % 3;
                session.mutations().execute(new ClusterMutation.MoveTransactionCoordinator("same-name", Optional.of(new BrokerId(target))));
                StateValue.TopologyValue after = (StateValue.TopologyValue) ((StateAnswer.Present) session.state().snapshot(
                        new StateRequest(new StateQuery.Topology(Set.of(), Set.of("same-name"), Set.of("same-name")), ConsistencyGuarantee.AT_LEAST_FRONTIER)).answer()).value();
                assertThat(after.transactionCoordinators().get(0).coordinator()).as("the transactional namespace moved").isEqualTo(target);
                assertThat(after.coordinators().get(0).coordinator()).as("the group of the same spelling did not move").isEqualTo(group);
                assertThat(view.coordinatorOfTransaction(session, "same-name")).as("and a client is told so").isEqualTo(target);
            }
        }
    }

    @Test
    default void aSharePartitionsCoordinatorIsABrokerAndTheOneAClientIsToldUnderTheFullKey() {
        assumeAdvertised(SHARE_COORDINATOR);
        CoordinatorRehashContract.CoordinatorView view = topologyCoordinatorView().orElseThrow(() -> new AssertionError(
                "the backend advertises the share coordinator witness but its test class supplies no CoordinatorView to show it is true"));
        try (ClusterSession session = createBackend().start(new ClusterSpecification(3, List.of(new TopicSpec("contract-topic", 1)), KafkaTarget.of(4, 1)))) {
            StateValue.TopicTopology topic = topic(read(session, "contract-topic"), "contract-topic");
            var key = new studio.goodlabs.kafka.kestrel.domain.kafka.ShareCoordinatorKey("share-group", "contract-topic", 0);
            StateValue.TopologyValue value = (StateValue.TopologyValue) ((StateAnswer.Present) session.state().snapshot(
                    new StateRequest(new StateQuery.Topology(Set.of("contract-topic"), Set.of(), Set.of(), Set.of(key)), ConsistencyGuarantee.AT_LEAST_FRONTIER)).answer()).value();
            assertThat(value.shareCoordinators()).extracting(StateValue.ShareCoordinator::key).containsExactly(key);
            StateValue.ShareCoordinator share = value.shareCoordinators().get(0);
            assertThat(share.topicId()).as("the witness names the incarnation the client sees").isEqualTo(topic.topicId());
            assertThat(value.brokers()).contains(share.coordinator());
            assertThat(view.coordinatorOfShare(session, key.wireKey(share.topicId())))
                    .as("the share coordinator a client is told for the full key")
                    .isEqualTo(share.coordinator());
        }
    }

    @Test
    default void aLeaderMoveIsReportedWithTheNewLeaderAndALargerLeaderEpoch() {
        assumeAdvertised(LEADER_EPOCH);
        assumeAdvertised(ClusterMutationContract.MOVE_LEADER);
        try (ClusterSession session = createBackend().start(cluster(3, 2))) {
            StateValue.TopicTopology before = topic(read(session, "contract-topic"), "contract-topic");
            StateValue.PartitionLeader moved = partition(before, 0);
            assertThat(moved.leaderEpoch()).as("the epoch is reported when the field is advertised").isPresent();
            int target = (moved.leader() + 1) % 3;

            session.mutations().execute(new ClusterMutation.MoveLeader(new TopicPartition("contract-topic", 0), new BrokerId(target)));

            StateValue.TopicTopology after = topic(read(session, "contract-topic"), "contract-topic");
            assertThat(partition(after, 0).leader()).isEqualTo(target);
            assertThat(partition(after, 0).leaderEpoch().getAsInt())
                    .as("a new leader is the next epoch: one move that changes the leader bumps the epoch once")
                    .isEqualTo(moved.leaderEpoch().getAsInt() + 1);
            assertThat(partition(after, 1)).as("the other partition did not move").isEqualTo(partition(before, 1));
        }
    }

    @Test
    default void aTopicDeletedAndCreatedAgainIsAnotherIncarnation() {
        assumeAdvertised(TOPOLOGY);
        assumeAdvertised(TopicsContract.CREATE_TOPIC);
        assumeAdvertised(TopicsContract.DELETE_TOPIC);
        try (ClusterSession session = createBackend().start(cluster(1, 1))) {
            String first = topic(read(session, "contract-topic"), "contract-topic").topicId();

            session.mutations().execute(new ClusterMutation.DeleteTopic("contract-topic"));
            assertThat(topic(read(session, "contract-topic"), "contract-topic").exists()).isFalse();
            session.mutations().execute(new ClusterMutation.CreateTopic(new TopicSpec("contract-topic", 1)));

            assertThat(topic(read(session, "contract-topic"), "contract-topic").topicId())
                    .as("the identity of the topic is of this incarnation")
                    .isNotEqualTo(first);
        }
    }

    @Test
    default void theBrokersFollowTheClusterAsOneIsAddedAndRemoved() {
        assumeAdvertised(TOPOLOGY);
        assumeAdvertised(BrokerLifecycleContract.ADD_BROKER);
        assumeAdvertised(BrokerLifecycleContract.REMOVE_BROKER);
        try (ClusterSession session = createBackend().start(cluster(2, 1))) {
            assertThat(read(session, "contract-topic").brokers()).hasSize(2);

            session.mutations().execute(new ClusterMutation.AddBroker(OptionalInt.empty()));
            List<Integer> three = read(session, "contract-topic").brokers();
            assertThat(three).hasSize(3);

            // The controller cannot be removed, so remove the newest broker.
            int removed = three.get(three.size() - 1);
            session.mutations().execute(new ClusterMutation.RemoveBroker(new BrokerId(removed)));
            assertThat(read(session, "contract-topic").brokers()).hasSize(2).doesNotContain(removed);
        }
    }

    // --- D1-13: concurrent mutations ---

    private static <T> List<Throwable> runConcurrently(int count, java.util.function.IntFunction<Runnable> task) throws Exception {
        RunWaits.Gate start = new RunWaits.Gate(1);
        List<Thread> actors = new ArrayList<>();
        List<RunWaits.Task<Throwable>> futures = new ArrayList<>();
        try {
            for (int i = 0; i < count; i++) {
                Runnable work = task.apply(i);
                RunWaits.Task<Throwable> future = new RunWaits.Task<>(() -> {
                    RunWaits.await(start);
                    try {
                        work.run();
                        return null;
                    } catch (Throwable t) {
                        return t;
                    }
                });
                Thread actor = RunWaits.fork("topology-contract-" + i, future);
                actors.add(actor);
                futures.add(future);
            }
            start.countDown();
            List<Throwable> outcomes = new ArrayList<>();
            for (RunWaits.Task<Throwable> future : futures) {
                outcomes.add(RunWaits.get(future, 60, TimeUnit.SECONDS));
            }
            return outcomes;
        } finally {
            for (Thread actor : actors) if (actor.isAlive()) actor.interrupt();
            for (Thread actor : actors) {
                RunWaits.join(actor, 60_000);
                if (actor.isAlive()) throw new IllegalStateException("topology actor did not terminate: " + actor.getName());
            }
        }
    }

    @Test
    default void ofSeveralConcurrentCreationsOfOneTopicExactlyOneHappens() throws Exception {
        assumeAdvertised(TOPOLOGY);
        assumeAdvertised(TopicsContract.CREATE_TOPIC);
        try (ClusterSession session = createBackend().start(cluster(1, 1))) {
            List<Throwable> outcomes = runConcurrently(8, i ->
                    () -> session.mutations().execute(new ClusterMutation.CreateTopic(new TopicSpec("raced", 1))));

            assertThat(outcomes.stream().filter(java.util.Objects::isNull).count()).as("exactly one creation wins").isEqualTo(1);
            assertThat(outcomes.stream().filter(java.util.Objects::nonNull))
                    .as("every other one is already-exists, not a failure of another kind")
                    .allSatisfy(t -> assertThat(t).isInstanceOf(BackendError.AlreadyExists.class));
            assertThat(topic(read(session, "raced"), "raced").exists()).isTrue();
        }
    }

    @Test
    default void concurrentCreationsOfDistinctTopicsAllHappen() throws Exception {
        assumeAdvertised(TOPOLOGY);
        assumeAdvertised(TopicsContract.CREATE_TOPIC);
        try (ClusterSession session = createBackend().start(cluster(1, 1))) {
            List<Throwable> outcomes = runConcurrently(8, i ->
                    () -> session.mutations().execute(new ClusterMutation.CreateTopic(new TopicSpec("distinct-" + i, 1))));

            assertThat(outcomes).as("no creation of a distinct topic fails").containsOnlyNulls();
            Set<String> names = java.util.stream.IntStream.range(0, 8).mapToObj(i -> "distinct-" + i).collect(Collectors.toSet());
            StateValue.TopologyValue value = read(session, names, Set.of());
            assertThat(value.topics()).allSatisfy(t -> assertThat(t.exists()).isTrue());
            assertThat(value.topics().stream().map(StateValue.TopicTopology::topicId).collect(Collectors.toSet()))
                    .as("each is its own topic")
                    .hasSize(8);
        }
    }

    @Test
    default void concurrentLeaderMovesOfOnePartitionAllSucceedAndTheEpochCountsThem() throws Exception {
        assumeAdvertised(LEADER_EPOCH);
        assumeAdvertised(ClusterMutationContract.MOVE_LEADER);
        try (ClusterSession session = createBackend().start(cluster(3, 1))) {
            int startEpoch = partition(topic(read(session, "contract-topic"), "contract-topic"), 0).leaderEpoch().orElse(0);
            int moves = 6;
            // The order the moves are applied in is not promised, so only the totals are asserted.
            List<Throwable> outcomes = runConcurrently(moves, i -> () -> session.mutations().execute(
                    new ClusterMutation.MoveLeader(new TopicPartition("contract-topic", 0), new BrokerId(i % 3))));

            assertThat(outcomes).as("a leader move is not refused because another is in flight").containsOnlyNulls();
            StateValue.PartitionLeader end = partition(topic(read(session, "contract-topic"), "contract-topic"), 0);
            assertThat(end.leader()).as("the leader is one of the targets").isBetween(0, 2);
            assertThat(end.leaderEpoch().getAsInt() - startEpoch)
                    .as("the epoch counts the moves that changed the leader, at most one per move")
                    .isBetween(1, moves);
        }
    }
}
