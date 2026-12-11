// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.event.PartitionReference;
import studio.goodlabs.kafka.kestrel.domain.event.ProducerIdentity;
import studio.goodlabs.kafka.kestrel.domain.event.TopicReference;

/**
 * A Produce of version 13 and later names its topics only by id (KIP-516). The interposer names them as the broker answers for
 * the id before rules are matched, and keeps an id the broker does not answer for unresolved rather than guessing.
 */
class TopicNameResolutionTest {

    private static final String ORDERS_ID = "q69t6672QWySSbj_dNMTVw";
    private static final String UNKNOWN_ID = "_yT2wCgfS0i9SGy6ZdLTTw";

    @Test
    void aTopicNamedOnlyByIdIsNamedAsTheBrokerAnswersEverywhereTheRequestNamesIt() {
        List<Set<String>> asked = new ArrayList<>();
        TopicNames broker = ids -> {
            asked.add(ids);
            return ids.contains(ORDERS_ID) ? Map.of(ORDERS_ID, "orders") : Map.of();
        };

        RequestDecoder.Decoded resolved = RequestDecoder.resolve(produceTo(byId(ORDERS_ID, 0), byId(UNKNOWN_ID, 1)), broker);

        RequestDecoder.Produce produce = resolved.produce().orElseThrow();
        assertThat(asked).containsExactly(Set.of(ORDERS_ID, UNKNOWN_ID));
        assertThat(produce.matchable()).containsExactly(byName("orders", 0), byId(UNKNOWN_ID, 1));
        assertThat(produce.partitions()).containsExactly(byName("orders", 0), byId(UNKNOWN_ID, 1));
        assertThat(produce.producer().batches()).extracting(ProducerIdentity.ProducedBatch::partition)
                .containsExactly(byName("orders", 0), byId(UNKNOWN_ID, 1));
        assertThat(produce.producer().batches()).extracting(ProducerIdentity.ProducedBatch::baseSequence).containsExactly(0, 1);
        assertThat(resolved.correlationId()).isEqualTo(7);
    }

    @Test
    void anIdTheBrokerDoesNotAnswerForStaysUnresolved() {
        RequestDecoder.Decoded decoded = produceTo(byId(UNKNOWN_ID, 0));

        assertThat(RequestDecoder.resolve(decoded, TopicNames.NONE)).isSameAs(decoded);
    }

    @Test
    void aRequestThatNamesItsTopicsIsNotLookedUp() {
        TopicNames refuses = ids -> {
            throw new AssertionError("a named topic must not be looked up: " + ids);
        };
        RequestDecoder.Decoded decoded = produceTo(byName("orders", 0));

        assertThat(RequestDecoder.resolve(decoded, refuses)).isSameAs(decoded);
    }

    private static PartitionReference byId(String id, int partition) {
        return new PartitionReference(new TopicReference.Unresolved(id), partition);
    }

    private static PartitionReference byName(String name, int partition) {
        return new PartitionReference(new TopicReference.Resolved(name), partition);
    }

    private static RequestDecoder.Decoded produceTo(PartitionReference... partitions) {
        List<ProducerIdentity.ProducedBatch> batches = new ArrayList<>();
        for (int i = 0; i < partitions.length; i++) {
            batches.add(new ProducerIdentity.ProducedBatch(partitions[i], i));
        }
        ProducerIdentity identity = new ProducerIdentity(42L, (short) 0, Optional.empty(), batches, false);
        RequestDecoder.Produce produce = new RequestDecoder.Produce((short) -1, List.of(partitions), false, identity, List.of(partitions));
        return new RequestDecoder.Decoded(true, 7, (short) 0, (short) 13, 128, Optional.of(produce), Optional.empty());
    }
}
