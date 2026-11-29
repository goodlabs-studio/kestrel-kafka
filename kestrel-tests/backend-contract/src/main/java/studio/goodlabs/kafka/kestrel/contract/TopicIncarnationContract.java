// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * D1-08 and D5b-06, proven for a backend that advertises topic creation and deletion, the partition and committed
 * offset witnesses and the log start advance, through the {@link StateTraffic} its test class supplies (for a real
 * backend an unmodified Kafka producer and consumer):
 *
 * <ul>
 *   <li>a topic deleted and created again under the same name is a new incarnation: its log starts empty at zero,
 *       and no offset a group committed for the old one is inherited;
 *   <li>a client that reads from below the log start, after it was advanced, is told the position is out of range
 *       (it is not silently moved), and one that reads from the log start gets the first record that is left.
 * </ul>
 */
public interface TopicIncarnationContract extends BackendContractFixture {

    TopicPartition PARTITION = new TopicPartition("contract-topic", 0);

    /** What a client reading one partition from a given position was told. */
    record ReadFrom(boolean outOfRange, java.util.OptionalLong firstOffset) {
        public static ReadFrom rangeError() {
            return new ReadFrom(true, java.util.OptionalLong.empty());
        }

        public static ReadFrom returned(long offset) {
            return new ReadFrom(false, java.util.OptionalLong.of(offset));
        }
    }

    /** How a backend's test class makes a client read a partition from a position, with no automatic reset. */
    interface PositionedReads {
        ReadFrom readFrom(ClusterSession session, long offset);
    }

    default Optional<StateTraffic> incarnationTraffic() {
        return Optional.empty();
    }

    default Optional<PositionedReads> positionedReads() {
        return Optional.empty();
    }

    private boolean has(String id) {
        return createBackend().capabilities().supports(new CapabilityId(id));
    }

    private StateValue.PartitionOffset offsets(ClusterSession session) {
        var answer = session.state()
                .snapshot(StateRequest.unordered(new StateQuery.PartitionOffsets(Set.of(PARTITION))))
                .answer();
        assertThat(answer).isInstanceOf(StateAnswer.Present.class);
        return ((StateValue.PartitionOffsetsValue) ((StateAnswer.Present) answer).value()).offsets().get(PARTITION);
    }

    private java.util.Map<TopicPartition, Long> committed(ClusterSession session, String group) {
        var answer = session.state().snapshot(StateRequest.unordered(StateQuery.CommittedOffsets.allOf(group))).answer();
        assertThat(answer).isInstanceOf(StateAnswer.Present.class);
        return ((StateValue.CommittedOffsetsValue) ((StateAnswer.Present) answer).value()).offsets();
    }

    @Test
    default void aTopicDeletedAndCreatedAgainStartsEmptyAndInheritsNoCommittedOffset() {
        Assumptions.assumeTrue(has("cluster.mutation.create-topic") && has("cluster.mutation.delete-topic")
                && has("state.read.partition-offsets") && has("state.read.committed-offsets"));
        StateTraffic traffic = incarnationTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises what this needs but its test class supplies no StateTraffic"));
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            traffic.produceKeyed(session, List.of("a", "b", "c"));
            traffic.consumeAndCommit(session, "incarnation-group", 3);
            assertThat(offsets(session).highWatermark()).isEqualTo(3);
            assertThat(committed(session, "incarnation-group")).containsEntry(PARTITION, 3L);

            session.mutations().execute(new ClusterMutation.DeleteTopic(PARTITION.topic()));
            session.mutations().execute(new ClusterMutation.CreateTopic(new TopicSpec(PARTITION.topic(), 1)));

            StateValue.PartitionOffset after = offsets(session);
            assertThat(after.logStart()).as("the new incarnation's log start").isZero();
            assertThat(after.highWatermark()).as("the new incarnation is empty").isZero();
            assertThat(committed(session, "incarnation-group"))
                    .as("an offset committed for the old incarnation is not inherited by the new one")
                    .doesNotContainKey(PARTITION);
        }
    }

    @Test
    default void aClientReadingBelowTheAdvancedLogStartIsToldItIsOutOfRangeAndOneAtTheLogStartGetsTheFirstRecordLeft() {
        Assumptions.assumeTrue(has("cluster.mutation.advance-log-start") && has("state.read.partition-offsets"));
        StateTraffic traffic = incarnationTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises what this needs but its test class supplies no StateTraffic"));
        PositionedReads reads = positionedReads().orElseThrow(() -> new AssertionError(
                "the backend advertises advance-log-start but its test class supplies no PositionedReads to prove its effect"));
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            traffic.produceKeyed(session, List.of("a", "b", "c", "d", "e"));
            assertThat(reads.readFrom(session, 0).firstOffset()).as("before the advance, offset 0 is readable").hasValue(0);

            session.mutations().execute(new ClusterMutation.AdvanceLogStart(PARTITION, 3));

            assertThat(reads.readFrom(session, 0).outOfRange()).as("below the log start").isTrue();
            assertThat(reads.readFrom(session, 3).firstOffset()).as("at the log start: the first record left").hasValue(3);
            assertThat(offsets(session).highWatermark()).isEqualTo(5);
        }
    }
}
