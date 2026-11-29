// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * Required of a backend that advertises {@code state.read.group-state} (D4-02, D4-16): the state of a consumer group
 * is read as a witness, with the frontier it relates to, and distinguishes a group the backend has never heard of
 * from one with no members. The state is made by ordinary traffic, through the {@link GroupMembershipTraffic} the
 * backend's test class supplies (for a real backend an unmodified Kafka consumer that joins and is assigned); a
 * backend advertising the witness without it fails, because nothing else could show the witness is true.
 *
 * <ul>
 *   <li>a group nobody ever used does not exist: no state, no epoch, no member;
 *   <li>a group with one member that has been assigned the only partition reports that member with that
 *       assignment, a state, and a positive epoch (a generation or an epoch, whichever the protocol the client
 *       used has), at a frontier;
 *   <li>a static instance id is reported as the member's instance id, and a dynamic member has none;
 *   <li>when the member has left, the group still exists and has no members (not "does not exist"), and its epoch
 *       did not go back.
 * </ul>
 */
public interface GroupStateContract extends BackendContractFixture {

    CapabilityId GROUP_STATE = StateQuery.capabilityOf("group-state");
    String TOPIC = "contract-topic";

    /** How a backend's test class makes a consumer group member exist. */
    interface GroupMembershipTraffic {
        /**
         * Has a consumer of {@code group} subscribe to {@code contract-topic} (one partition), join, and receive its
         * assignment, then returns a handle whose {@code close} makes that consumer leave the group and returns once
         * the leave was acknowledged. A static instance id is used when given.
         */
        Member join(ClusterSession session, String group, Optional<String> instanceId);
    }

    /** A member that is part of a group until it is closed. */
    interface Member extends AutoCloseable {
        @Override
        void close();
    }

    default Optional<GroupMembershipTraffic> groupMembershipTraffic() {
        return Optional.empty();
    }

    private void assumeAdvertised() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(GROUP_STATE),
                "the group state witness is not advertised, so its contract does not apply");
    }

    private GroupMembershipTraffic requireTraffic() {
        return groupMembershipTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises the group state witness but its test class supplies no GroupMembershipTraffic "
                        + "to prove it"));
    }

    private static StateValue.GroupStateValue read(ClusterSession session, String group) {
        StateSnapshot snapshot = session.state().snapshot(
                new StateRequest(new StateQuery.GroupState(group), ConsistencyGuarantee.AT_LEAST_FRONTIER));
        assertThat(snapshot.answer()).as("the backend answers a group state read").isInstanceOf(StateAnswer.Present.class);
        assertThat(snapshot.frontier()).as("the witness relates to a frontier").isPresent();
        return (StateValue.GroupStateValue) ((StateAnswer.Present) snapshot.answer()).value();
    }

    @Test
    default void aGroupNobodyUsedDoesNotExistWhichIsNotTheSameAsHavingNoMembers() {
        assumeAdvertised();
        requireTraffic();
        Assumptions.assumeTrue(createBackend().capabilities().supports(CoreCapabilities.STATE_INSPECTION));
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            StateValue.GroupStateValue group = read(session, "never-used-group");

            assertThat(group.exists()).as("a group nobody used").isFalse();
            assertThat(group.members()).isEmpty();
            assertThat(group.state()).isEmpty();
        }
    }

    @Test
    default void aMemberThatWasAssignedItsPartitionIsReportedWithItsAssignmentAndAnEpoch() {
        assumeAdvertised();
        GroupMembershipTraffic traffic = requireTraffic();
        try (ClusterSession session = createBackend().start(sampleSpec());
                Member member = traffic.join(session, "state-group", Optional.empty())) {
            assertThat(member).as("the member is part of the group until closed").isNotNull();
            StateValue.GroupStateValue group = read(session, "state-group");

            assertThat(group.exists()).isTrue();
            assertThat(group.state()).as("a group whose only member holds its assignment").isEqualTo("Stable");
            assertThat(group.epoch()).as("a generation or an epoch, never zero once a member joined").isPositive();
            assertThat(group.members()).hasSize(1);
            StateValue.GroupMemberState only = group.members().get(0);
            assertThat(only.memberId()).isNotBlank();
            assertThat(only.instanceId()).as("a dynamic member has no instance id").isEmpty();
            assertThat(only.assignment()).containsOnlyKeys(TOPIC);
            assertThat(only.assignment().get(TOPIC)).containsExactly(0);
        }
    }

    @Test
    default void aStaticInstanceIdIsReportedAsTheMembersInstanceId() {
        assumeAdvertised();
        GroupMembershipTraffic traffic = requireTraffic();
        try (ClusterSession session = createBackend().start(sampleSpec());
                Member member = traffic.join(session, "static-group", Optional.of("instance-a"))) {
            assertThat(member).isNotNull();
            StateValue.GroupStateValue group = read(session, "static-group");

            assertThat(group.members()).hasSize(1);
            assertThat(group.members().get(0).instanceId()).hasValue("instance-a");
        }
    }

    @Test
    default void aGroupWhoseMemberLeftStillExistsWithNoMembersAndItsEpochDidNotGoBack() {
        assumeAdvertised();
        GroupMembershipTraffic traffic = requireTraffic();
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            long epochWhileMember;
            try (Member member = traffic.join(session, "leaving-group", Optional.empty())) {
                assertThat(member).isNotNull();
                epochWhileMember = read(session, "leaving-group").epoch();
            }

            StateValue.GroupStateValue after = read(session, "leaving-group");

            assertThat(after.exists()).as("the group outlives its last member").isTrue();
            assertThat(after.members()).isEmpty();
            assertThat(after.epoch()).as("the epoch does not go back").isGreaterThanOrEqualTo(epochWhileMember);
            assertThat(Set.of("Empty", "Dead")).as("the state a group with no members is in").contains(after.state());
        }
    }
}
