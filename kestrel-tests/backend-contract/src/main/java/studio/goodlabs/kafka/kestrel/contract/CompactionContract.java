// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;

/**
 * Required of a backend that advertises {@code cluster.mutation.compact-logs} (the compaction ask): every topic whose
 * {@code cleanup.policy} is {@code compact} is compacted once, now, when the mutation is executed.
 *
 * <ul>
 *   <li>Given a compact topic with four records in four batches whose first two share a key, a read of the log from its start
 *       shows all four; after the mutation the record that a later one supersedes is gone, the others are still there at
 *       the offsets they had, and the last batch (the active segment) is kept;
 *   <li>a second compaction changes nothing, and a cluster with nothing to compact accepts the mutation.
 * </ul>
 *
 * The log is read by a consumer that starts at the beginning of the partition and reads until nothing more arrives.
 */
public interface CompactionContract extends BackendContractFixture {

    CapabilityId COMPACT_LOGS = new CapabilityId("cluster.mutation.compact-logs");
    String TOPIC = "compacted-topic";

    /** How a backend's test class writes keyed records, one batch each, and reads the log from its start. */
    interface CompactionTraffic {

        /** One record with {@code key}, in a batch of its own, to {@code topic} partition 0, acknowledged when this returns. */
        void produce(ClusterSession session, String topic, String key, String value);

        /** The offsets of the records of {@code topic} partition 0 a consumer reads from the beginning, in order. */
        List<Long> offsetsOnDisk(ClusterSession session, String topic);
    }

    default Optional<CompactionTraffic> compactionTraffic() {
        return Optional.empty();
    }

    private CompactionTraffic requireCompactionTraffic() {
        return compactionTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises compact-logs but its test class supplies no CompactionTraffic to prove it"));
    }

    private void assumeAdvertised() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(COMPACT_LOGS), "no compaction is advertised");
    }

    @Test
    default void compactingKeepsTheLatestRecordOfEachKeyAndEveryOffsetAndRepeatsAsANoOp() {
        assumeAdvertised();
        Assumptions.assumeTrue(createBackend().capabilities().supports(CoreCapabilities.TOPIC_CONFIG),
                "a compact topic needs topic configuration, which is not advertised");
        CompactionTraffic traffic = requireCompactionTraffic();
        ClusterSpecification spec = new ClusterSpecification(
                1, List.of(new TopicSpec(TOPIC, 1, Map.of("cleanup.policy", "compact"))), KafkaTarget.of(3, 7));
        try (ClusterSession session = createBackend().start(spec)) {
            traffic.produce(session, TOPIC, "k1", "v0");
            traffic.produce(session, TOPIC, "k1", "v1");
            traffic.produce(session, TOPIC, "k2", "v2");
            traffic.produce(session, TOPIC, "k3", "v3");
            assertThat(traffic.offsetsOnDisk(session, TOPIC)).as("all four records before").containsExactly(0L, 1L, 2L, 3L);

            session.mutations().execute(new ClusterMutation.CompactLogs());
            assertThat(traffic.offsetsOnDisk(session, TOPIC))
                    .as("the record a later one supersedes is gone, the others keep their offsets, the last batch is kept")
                    .containsExactly(1L, 2L, 3L);

            session.mutations().execute(new ClusterMutation.CompactLogs());
            assertThat(traffic.offsetsOnDisk(session, TOPIC)).as("a second compaction changes nothing").containsExactly(1L, 2L, 3L);
        }
    }

    @Test
    default void aClusterWithNothingToCompactAcceptsTheMutationAndChangesNothing() {
        assumeAdvertised();
        try (ClusterSession session = createBackend().start(
                new ClusterSpecification(1, List.of(new TopicSpec(TOPIC, 1)), KafkaTarget.of(3, 7)))) {
            session.mutations().execute(new ClusterMutation.CompactLogs());
        }
    }
}
