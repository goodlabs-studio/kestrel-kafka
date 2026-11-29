// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * Required of a backend that advertises {@code cluster.mutation.advance-log-start} (D5b-08): the log start
 * of a partition moves to the offset asked, the records before it are gone, the high watermark does not
 * move, and a request that cannot be applied fails instead of changing nothing. The effect is read as a
 * state witness ({@code state.read.partition-offsets}), never from the mutation's own return, and the
 * state is made by the {@link StateTraffic} the backend's test class supplies; advertising the mutation
 * without the witness or the traffic fails, because nothing else could show that it happened.
 */
public interface LogStartContract extends BackendContractFixture {

    CapabilityId ADVANCE_LOG_START = new CapabilityId("cluster.mutation.advance-log-start");
    TopicPartition PARTITION = new TopicPartition("contract-topic", 0);

    default Optional<StateTraffic> logStartTraffic() {
        return Optional.empty();
    }

    private void assumeAdvertised() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(ADVANCE_LOG_START),
                "advancing the log start is not advertised, so its contract does not apply");
    }

    private StateTraffic requireTraffic() {
        return logStartTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises advance-log-start but its test class supplies no StateTraffic to prove it"));
    }

    private static StateValue.PartitionOffset offsets(ClusterSession session) {
        var snapshot = session.state().snapshot(
                StateRequest.unordered(new StateQuery.PartitionOffsets(Set.of(PARTITION))));
        assertThat(snapshot.answer()).as("the backend answers the read that proves the mutation")
                .isInstanceOf(StateAnswer.Present.class);
        return ((StateAnswer.Present) snapshot.answer()).value() instanceof StateValue.PartitionOffsetsValue v
                ? v.offsets().get(PARTITION)
                : null;
    }

    private static List<String> keys(int count) {
        List<String> keys = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            keys.add("k" + i);
        }
        return keys;
    }

    @Test
    default void advancingTheLogStartMovesItAndLeavesTheHighWatermark() {
        assumeAdvertised();
        StateTraffic traffic = requireTraffic();
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            traffic.produceKeyed(session, keys(5));
            StateValue.PartitionOffset before = offsets(session);
            assertThat(before.logStart()).isZero();
            assertThat(before.highWatermark()).isEqualTo(5);

            session.mutations().execute(new ClusterMutation.AdvanceLogStart(PARTITION, 3));

            StateValue.PartitionOffset after = offsets(session);
            assertThat(after.logStart()).as("the log start after the advance").isEqualTo(3);
            assertThat(after.highWatermark()).as("the high watermark is not touched").isEqualTo(5);
        }
    }

    @Test
    default void anAdvanceBeyondTheHighWatermarkOrBelowTheLogStartIsRefusedAndChangesNothing() {
        assumeAdvertised();
        StateTraffic traffic = requireTraffic();
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            traffic.produceKeyed(session, keys(4));
            session.mutations().execute(new ClusterMutation.AdvanceLogStart(PARTITION, 2));

            assertThatThrownBy(() -> session.mutations().execute(new ClusterMutation.AdvanceLogStart(PARTITION, 9)))
                    .as("beyond the high watermark")
                    .isInstanceOf(BackendError.InvalidArgument.class);
            assertThatThrownBy(() -> session.mutations().execute(new ClusterMutation.AdvanceLogStart(PARTITION, 1)))
                    .as("below the current log start: the log never gets longer at its start")
                    .isInstanceOf(BackendError.InvalidArgument.class);

            StateValue.PartitionOffset after = offsets(session);
            assertThat(after.logStart()).as("a refused advance leaves the log start").isEqualTo(2);
            assertThat(after.highWatermark()).isEqualTo(4);
        }
    }

    @Test
    default void aPartitionThatDoesNotExistIsNotFound() {
        assumeAdvertised();
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            assertThatThrownBy(() -> session.mutations().execute(
                            new ClusterMutation.AdvanceLogStart(new TopicPartition("no-such-topic", 0), 0)))
                    .isInstanceOf(BackendError.NotFound.class);
        }
    }
}
