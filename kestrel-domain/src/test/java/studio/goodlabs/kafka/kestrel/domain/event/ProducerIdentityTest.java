// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.event;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class ProducerIdentityTest {

    private static final PartitionReference P0 = new PartitionReference(new TopicReference.Resolved("t"), 0);
    private static final PartitionReference P1 = new PartitionReference(new TopicReference.Resolved("t"), 1);

    @Test
    void aProducerThatIsNotIdempotentDeclaresNothing() {
        assertThat(new ProducerIdentity(-1, (short) -1, Optional.empty(), List.of(), false).declared()).isFalse();
        assertThat(new ProducerIdentity(0, (short) 0, Optional.empty(), List.of(), false).declared())
                .as("id 0 is a real producer id")
                .isTrue();
    }

    @Test
    void theBaseSequencesAreKeptPerBatchAndListedPerPartitionInWireOrder() {
        ProducerIdentity identity = new ProducerIdentity(
                7, (short) 1, Optional.empty(),
                List.of(
                        new ProducerIdentity.ProducedBatch(P0, 5),
                        new ProducerIdentity.ProducedBatch(P1, 9),
                        new ProducerIdentity.ProducedBatch(P0, 6)),
                false);

        assertThat(identity.baseSequencesOf(P0)).containsExactly(5, 6);
        assertThat(identity.baseSequencesOf(P1)).containsExactly(9);
        assertThat(identity.baseSequencesOf(new PartitionReference(new TopicReference.Resolved("t"), 2))).isEmpty();
    }

    @Test
    void aTruncatedBatchListCannotSupportAConclusionAboutTheWholeRequest() {
        ProducerIdentity truncated = new ProducerIdentity(
                7, (short) 1, Optional.empty(), List.of(new ProducerIdentity.ProducedBatch(P0, 5)), true);
        ProducerIdentity complete = new ProducerIdentity(
                7, (short) 1, Optional.empty(), List.of(new ProducerIdentity.ProducedBatch(P0, 5)), false);

        assertThat(truncated.completeBatches()).isEmpty();
        assertThat(complete.completeBatches()).isPresent();
    }

    @Test
    void anEventWithoutAnIdentityIsNotAnEventWithAZeroIdentity() {
        ScenarioEvent.RequestObserved without = new ScenarioEvent.RequestObserved(
                new EventId("e"), 1, java.time.Instant.EPOCH, new RequestId("r"),
                studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds.PRODUCE, (short) 9, 0, List.of(), false,
                Optional.empty());

        assertThat(without.producer()).isEmpty();
    }
}
