package studio.goodlabs.kafka.kestrel.domain.event;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * The producer identity a request carried on the wire (ADR-0006), read from the request and
 * never inferred. It is what Kafka deduplicates on, so it is what an assertion about a retry
 * ("the same batch was sent again", "the epoch was bumped") needs.
 *
 * <p>For a Produce the identity lives in each record batch header: {@code producerId} and
 * {@code producerEpoch} are shared by every batch of the request, the base sequence is per
 * partition ({@link #batches()}). The transaction APIs carry the pair as request fields and have
 * no batches. A producer that is not idempotent sends {@code -1}/{@code -1}, which is reported as
 * it is: "this request declared no identity" is a fact, and not the same as the request not being
 * a kind that has one (that is an absent {@code ProducerIdentity}, see
 * {@link ScenarioEvent.RequestObserved#producer()}).
 *
 * <p>{@code batchesTruncated} is true when the backend cut {@code batches} to keep the event
 * within its size bound; the list is then a prefix, and {@link #completeBatches()} is empty.
 */
public record ProducerIdentity(
        long producerId,
        short producerEpoch,
        Optional<String> transactionalId,
        List<ProducedBatch> batches,
        boolean batchesTruncated) {

    public ProducerIdentity {
        Objects.requireNonNull(transactionalId, "transactionalId");
        batches = List.copyOf(batches);
    }

    /** Whether the request declared a producer identity at all (an idempotent or transactional producer). */
    public boolean declared() {
        return producerId >= 0;
    }

    /** The batches, only if the list is complete; empty means "cannot decide", never "none". */
    public Optional<List<ProducedBatch>> completeBatches() {
        return batchesTruncated ? Optional.empty() : Optional.of(batches);
    }

    /** The first sequence number the request's batch for {@code partition} carried, if it is known. */
    public Optional<Integer> baseSequenceOf(PartitionReference partition) {
        return batches.stream()
                .filter(batch -> batch.partition().equals(partition))
                .map(ProducedBatch::baseSequence)
                .findFirst();
    }

    /** One record batch of a Produce: where it was addressed and the sequence it started at. */
    public record ProducedBatch(PartitionReference partition, int baseSequence) {
        public ProducedBatch {
            Objects.requireNonNull(partition, "partition");
        }
    }
}
