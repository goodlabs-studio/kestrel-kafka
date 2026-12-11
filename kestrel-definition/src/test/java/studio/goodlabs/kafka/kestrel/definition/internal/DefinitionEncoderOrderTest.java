// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.definition.internal;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Comparator;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * A set in the domain has no order, so a definition's wire form (and therefore its digest, which keeps the order of a list) must not
 * take one from the set's iteration order, which an immutable set draws per JVM: one definition, one encoding, one digest.
 */
class DefinitionEncoderOrderTest {

    private static final Set<TopicPartition> PARTITIONS = Set.of(
            new TopicPartition("b", 1), new TopicPartition("a", 0), new TopicPartition("c", 2),
            new TopicPartition("a", 1), new TopicPartition("b", 0), new TopicPartition("c", 0), new TopicPartition("a", 2));

    private static List<RemoteProto.TopicPartitionRef> sortedRefs() {
        return PARTITIONS.stream().sorted(Comparator.comparing(TopicPartition::topic).thenComparingInt(TopicPartition::partition))
                .map(p -> RemoteProto.TopicPartitionRef.newBuilder().setTopic(p.topic()).setPartition(p.partition()).build()).toList();
    }

    private static RemoteProto.StateQuery encoded(StateQuery query) {
        var witness = new Step.Witness("w", StateRequest.unordered(query), Step.WitnessTiming.WHEN_REACHED);
        return DefinitionEncoder.step(witness).getWitness().getQuery();
    }

    @Test
    void thePartitionsOfAPartitionOffsetsQueryAreEncodedInTopicThenPartitionOrder() {
        assertThat(encoded(new StateQuery.PartitionOffsets(PARTITIONS)).getPartitionOffsets().getPartitionsList()).isEqualTo(sortedRefs());
    }

    @Test
    void thePartitionsOfACommittedOffsetsQueryAreEncodedInTopicThenPartitionOrder() {
        assertThat(encoded(new StateQuery.CommittedOffsets("g", PARTITIONS)).getCommittedOffsets().getPartitionsList()).isEqualTo(sortedRefs());
    }
}
