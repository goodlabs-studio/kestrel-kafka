// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * The life of a consumer group, driven by unmodified Kafka consumers and witnessed through the group state
 * (D4-05, D4-06, D4-09, D4-10, D4-14, D4-15, D4-16). Required of a backend that advertises
 * {@code state.read.group-state}; the tests about the protocol also need {@code state.field.group-state.protocol}.
 *
 * <ul>
 *   <li>session timeout: a member that stops heartbeating without leaving is removed, the group rebalances and its
 *       partitions go to the member that is left (D4-05);
 *   <li>rebalance: a member that joins or leaves moves the epoch forward and the assignments stay disjoint and
 *       complete (D4-06);
 *   <li>eager and cooperative: the client's own callbacks show what each assignor revokes, and the witness shows the
 *       assignment that results (D4-09, D4-10), so the contract does not assume which one a backend runs;
 *   <li>consumer protocol: a group of members of the KIP-848 protocol is reported as that protocol with a member epoch
 *       that moves with membership, and is run by ConsumerGroupHeartbeat, never by JoinGroup (D4-14, D4-15, D4-16).
 * </ul>
 *
 * <p>Not driven, so the traceability stays Partial: fencing of a stale member epoch (a client that is fenced
 * recovers by itself, so the contract cannot make one stay fenced), and rebalances triggered by the coordinator moving
 * or by topology change.
 */
public interface GroupLifecycleContract extends BackendContractFixture {

    CapabilityId PROTOCOL = new CapabilityId("state.field.group-state.protocol");
    String TOPIC = "contract-topic";
    int PARTITIONS = 4;

    /** Which group protocol a member speaks. */
    enum Protocol {
        CLASSIC,
        CONSUMER
    }

    /** Which assignment strategy a classic member asks for: eager revokes everything, cooperative only what moves. */
    enum Strategy {
        EAGER,
        COOPERATIVE
    }

    /** A member of a group: an unmodified consumer polling in the background, with its rebalances recorded. */
    interface LifecycleMember extends AutoCloseable {
        /** The partitions this member owns now, as its own callbacks say. */
        Set<Integer> owned();

        /** Each partition set the member was asked to give up, in order, empty sets left out. */
        List<Set<Integer>> revocations();

        /** Waits, event-driven, until the member owns at least {@code count} partitions. */
        boolean awaitOwned(int count, Duration bound);

        /** Stops the member without telling the group: no LeaveGroup, so only the session timeout removes it. */
        void abandon();

        /** The member leaves the group and stops. */
        @Override
        void close();
    }

    /** How a backend's test class makes group members. */
    interface GroupLifecycleTraffic {
        /**
         * Starts a member of {@code group} that reads {@code contract-topic} and polls in the background. For the
         * classic protocol {@code sessionTimeout} is the member's {@code session.timeout.ms} (heartbeats at a third of it).
         */
        LifecycleMember start(ClusterSession session, String group, Protocol protocol, Strategy strategy, Duration sessionTimeout);
    }

    default Optional<GroupLifecycleTraffic> groupLifecycleTraffic() {
        return Optional.empty();
    }

    private GroupLifecycleTraffic requireTraffic() {
        return groupLifecycleTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises the group state witness but its test class supplies no GroupLifecycleTraffic to drive it"));
    }

    private void assumeGroupState() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(GroupStateContract.GROUP_STATE),
                "the group state witness is not advertised, so the life of a group is not asked of the backend");
    }

    private void assumeProtocolField() {
        assumeGroupState();
        Assumptions.assumeTrue(createBackend().capabilities().supports(PROTOCOL),
                "the group protocol is not advertised, so its contract does not apply");
    }

    private ClusterSpecification fourPartitions() {
        return new ClusterSpecification(1, List.of(new TopicSpec(TOPIC, PARTITIONS)), KafkaTarget.of(3, 7));
    }

    private static StateValue.GroupStateValue read(ClusterSession session, String group) {
        StateSnapshot snapshot = session.state().snapshot(
                new StateRequest(new StateQuery.GroupState(group), ConsistencyGuarantee.AT_LEAST_FRONTIER));
        assertThat(snapshot.answer()).isInstanceOf(StateAnswer.Present.class);
        return (StateValue.GroupStateValue) ((StateAnswer.Present) snapshot.answer()).value();
    }

    /** Reads the group until {@code condition} holds, for at most {@code bound}; returns the last reading. */
    private static StateValue.GroupStateValue awaitGroup(
            ClusterSession session, String group, Duration bound, Predicate<StateValue.GroupStateValue> condition) {
        long deadline = System.nanoTime() + bound.toNanos();
        StateValue.GroupStateValue last = read(session, group);
        while (!condition.test(last) && System.nanoTime() < deadline) {
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
            last = read(session, group);
        }
        return last;
    }

    private static Set<Integer> assignedPartitions(StateValue.GroupMemberState member) {
        return member.assignment().getOrDefault(TOPIC, Set.of());
    }

    /** Every partition is assigned to exactly one member. */
    private static void assertDisjointAndComplete(StateValue.GroupStateValue group) {
        Set<Integer> seen = new HashSet<>();
        for (StateValue.GroupMemberState member : group.members()) {
            for (int partition : assignedPartitions(member)) {
                assertThat(seen.add(partition)).as("partition %d is assigned to one member only", partition).isTrue();
            }
        }
        assertThat(seen).as("every partition is assigned").containsExactlyInAnyOrder(0, 1, 2, 3);
    }

    // --- D4-05: session timeout ---

    @Test
    default void aMemberThatStopsHeartbeatingExpiresAndItsPartitionsGoToTheMemberThatIsLeft() {
        assumeGroupState();
        GroupLifecycleTraffic traffic = requireTraffic();
        try (ClusterSession session = createBackend().start(fourPartitions());
                LifecycleMember keeper = traffic.start(session, "expiry", Protocol.CLASSIC, Strategy.EAGER, Duration.ofSeconds(6));
                LifecycleMember leaver = traffic.start(session, "expiry", Protocol.CLASSIC, Strategy.EAGER, Duration.ofSeconds(6))) {
            StateValue.GroupStateValue both = awaitGroup(session, "expiry", Duration.ofSeconds(60),
                    g -> g.members().size() == 2 && g.members().stream().allMatch(m -> !assignedPartitions(m).isEmpty()));
            assertThat(both.members()).as("both members hold partitions before one stops").hasSize(2);
            long before = both.epoch();

            leaver.abandon();

            StateValue.GroupStateValue after = awaitGroup(session, "expiry", Duration.ofSeconds(45),
                    g -> g.members().size() == 1 && assignedPartitions(g.members().get(0)).size() == PARTITIONS);
            assertThat(after.members()).as("the member that stopped heartbeating was removed by the session timeout").hasSize(1);
            assertThat(assignedPartitions(after.members().get(0))).as("its partitions went to the member that is left").hasSize(PARTITIONS);
            assertThat(after.epoch()).as("the expiry was a rebalance").isGreaterThan(before);
            assertThat(keeper.awaitOwned(PARTITIONS, Duration.ofSeconds(30))).as("the client agrees").isTrue();
        }
    }

    // --- D4-06: rebalance on membership ---

    @Test
    default void aMemberThatJoinsOrLeavesMovesTheEpochAndTheAssignmentStaysDisjointAndComplete() {
        assumeGroupState();
        GroupLifecycleTraffic traffic = requireTraffic();
        try (ClusterSession session = createBackend().start(fourPartitions());
                LifecycleMember first = traffic.start(session, "churn", Protocol.CLASSIC, Strategy.EAGER, Duration.ofSeconds(10))) {
            StateValue.GroupStateValue alone = awaitGroup(session, "churn", Duration.ofSeconds(60),
                    g -> g.members().size() == 1 && assignedPartitions(g.members().get(0)).size() == PARTITIONS);
            assertDisjointAndComplete(alone);

            long joinedEpoch;
            try (LifecycleMember second = traffic.start(session, "churn", Protocol.CLASSIC, Strategy.EAGER, Duration.ofSeconds(10))) {
                StateValue.GroupStateValue two = awaitGroup(session, "churn", Duration.ofSeconds(60),
                        g -> g.members().size() == 2 && g.members().stream().allMatch(m -> !assignedPartitions(m).isEmpty()));
                assertThat(two.members()).as("a joining member is part of the group").hasSize(2);
                assertDisjointAndComplete(two);
                assertThat(two.epoch()).as("a join is a rebalance").isGreaterThan(alone.epoch());
                joinedEpoch = two.epoch();
                assertThat(second.owned()).isNotEmpty();
            }

            StateValue.GroupStateValue left = awaitGroup(session, "churn", Duration.ofSeconds(60),
                    g -> g.members().size() == 1 && assignedPartitions(g.members().get(0)).size() == PARTITIONS);
            assertDisjointAndComplete(left);
            assertThat(left.epoch()).as("a leave is a rebalance").isGreaterThan(joinedEpoch);
            assertThat(first.awaitOwned(PARTITIONS, Duration.ofSeconds(30))).isTrue();
        }
    }

    // --- D4-09 / D4-10: eager and cooperative ---

    private TwoMembers twoMembers(GroupLifecycleTraffic traffic, ClusterSession session, String group, Strategy strategy) {
        LifecycleMember first = traffic.start(session, group, Protocol.CLASSIC, strategy, Duration.ofSeconds(10));
        assertThat(first.awaitOwned(PARTITIONS, Duration.ofSeconds(60))).as("the first member owns every partition").isTrue();
        Set<Integer> before = new HashSet<>(first.owned());
        LifecycleMember second = traffic.start(session, group, Protocol.CLASSIC, strategy, Duration.ofSeconds(10));
        awaitGroup(session, group, Duration.ofSeconds(60),
                g -> g.members().size() == 2 && g.members().stream().allMatch(m -> !assignedPartitions(m).isEmpty()));
        assertThat(second.awaitOwned(1, Duration.ofSeconds(60))).isTrue();
        // The first member has given up what moved by now, and the broker's assignment is final.
        StateValue.GroupStateValue settled = awaitGroup(session, group, Duration.ofSeconds(30),
                g -> g.members().size() == 2 && g.members().stream().mapToInt(m -> assignedPartitions(m).size()).sum() == PARTITIONS);
        assertDisjointAndComplete(settled);
        return new TwoMembers(first, second, before);
    }

    /** The two members of a group and what the first owned before the second joined. */
    record TwoMembers(LifecycleMember first, LifecycleMember second, Set<Integer> firstBefore) implements AutoCloseable {
        @Override
        public void close() {
            second.close();
            first.close();
        }
    }

    @Test
    default void anEagerAssignorRevokesEverythingTheFirstMemberOwnedEvenWhatItKeeps() {
        assumeGroupState();
        GroupLifecycleTraffic traffic = requireTraffic();
        try (ClusterSession session = createBackend().start(fourPartitions());
                TwoMembers members = twoMembers(traffic, session, "eager", Strategy.EAGER)) {
            Set<Integer> revoked = new HashSet<>();
            members.first().revocations().forEach(revoked::addAll);

            assertThat(revoked).as("eager: every partition the first member owned was revoked").containsAll(members.firstBefore());
            assertThat(members.first().owned()).as("the first member got some back").isNotEmpty();
            assertThat(members.first().owned()).as("it was revoked what it keeps").isSubsetOf(revoked);
        }
    }

    @Test
    default void aCooperativeAssignorRevokesOnlyWhatMovesAndTheRestIsNeverRevoked() {
        assumeGroupState();
        GroupLifecycleTraffic traffic = requireTraffic();
        try (ClusterSession session = createBackend().start(fourPartitions());
                TwoMembers members = twoMembers(traffic, session, "cooperative", Strategy.COOPERATIVE)) {
            Set<Integer> revoked = new HashSet<>();
            members.first().revocations().forEach(revoked::addAll);

            assertThat(revoked).as("cooperative: the partitions that moved were revoked").isNotEmpty();
            assertThat(revoked).as("and they are the ones the second member now owns").isEqualTo(members.second().owned());
            assertThat(members.first().owned()).as("what the first member kept was never revoked").doesNotContainAnyElementsOf(revoked);
            assertThat(members.first().owned()).isNotEmpty();
        }
    }

    // --- D4-14 / D4-15 / D4-16: the consumer protocol ---

    @Test
    default void aClassicGroupIsReportedAsClassicAndAGroupNobodyJoinedHasNoProtocol() {
        assumeProtocolField();
        GroupLifecycleTraffic traffic = requireTraffic();
        try (ClusterSession session = createBackend().start(fourPartitions())) {
            assertThat(read(session, "nobody").protocol()).as("a group nobody joined").isEmpty();
            try (LifecycleMember member = traffic.start(session, "classic-group", Protocol.CLASSIC, Strategy.EAGER, Duration.ofSeconds(10))) {
                StateValue.GroupStateValue group = awaitGroup(session, "classic-group", Duration.ofSeconds(60),
                        g -> g.members().size() == 1 && !assignedPartitions(g.members().get(0)).isEmpty());
                assertThat(group.protocol()).hasValue("classic");
                assertThat(member.owned()).isNotEmpty();
            }
        }
    }

    @Test
    default void aConsumerProtocolGroupIsReportedAsSuchWithAMemberEpochThatMovesWithMembership() {
        assumeProtocolField();
        GroupLifecycleTraffic traffic = requireTraffic();
        try (ClusterSession session = createBackend().start(fourPartitions())) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());
            try (LifecycleMember first = traffic.start(session, "kip848", Protocol.CONSUMER, Strategy.EAGER, Duration.ofSeconds(10))) {
                StateValue.GroupStateValue alone = awaitGroup(session, "kip848", Duration.ofSeconds(60),
                        g -> g.members().size() == 1 && assignedPartitions(g.members().get(0)).size() == PARTITIONS);
                assertThat(alone.protocol()).as("the group runs the consumer protocol").hasValue("consumer");
                assertThat(alone.epoch()).as("a member epoch once a member joined").isPositive();

                try (LifecycleMember second = traffic.start(session, "kip848", Protocol.CONSUMER, Strategy.EAGER, Duration.ofSeconds(10))) {
                    StateValue.GroupStateValue two = awaitGroup(session, "kip848", Duration.ofSeconds(60),
                            g -> g.members().size() == 2 && g.members().stream().allMatch(m -> !assignedPartitions(m).isEmpty()));
                    assertDisjointAndComplete(two);
                    assertThat(two.epoch()).as("a join moves the group epoch").isGreaterThan(alone.epoch());
                    assertThat(first.owned()).as("the first member's assignment shrank").hasSizeLessThan(PARTITIONS);
                    assertThat(first.revocations()).as("what moved was revoked from it, and handed to the other member").isNotEmpty();
                    assertThat(second.awaitOwned(1, Duration.ofSeconds(30))).isTrue();
                }
            }
            // The members were run by ConsumerGroupHeartbeat, independently of the classic protocol (D4-14).
            probe.awaitMatching(seen -> seen.stream().anyMatch(e -> e instanceof ScenarioEvent.RequestObserved r
                    && r.api().equals(KafkaApiKey.of(68))), Duration.ofSeconds(10));
            List<ScenarioEvent.RequestObserved> requests = probe.events().stream()
                    .filter(ScenarioEvent.RequestObserved.class::isInstance)
                    .map(ScenarioEvent.RequestObserved.class::cast)
                    .toList();
            assertThat(requests).anyMatch(r -> r.api().equals(KafkaApiKey.of(68)));
            assertThat(requests).as("no member of this group joined by JoinGroup or SyncGroup")
                    .noneMatch(r -> r.api().equals(KafkaApiKey.of(11)) || r.api().equals(KafkaApiKey.of(14)));
        }
    }
}
