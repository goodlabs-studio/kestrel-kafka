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
    void theBaseSequenceIsPerPartition() {
        ProducerIdentity identity = new ProducerIdentity(
                7, (short) 1, Optional.empty(),
                List.of(new ProducerIdentity.ProducedBatch(P0, 5), new ProducerIdentity.ProducedBatch(P1, 9)),
                false);

        assertThat(identity.baseSequenceOf(P0)).contains(5);
        assertThat(identity.baseSequenceOf(P1)).contains(9);
        assertThat(identity.baseSequenceOf(new PartitionReference(new TopicReference.Resolved("t"), 2))).isEmpty();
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
