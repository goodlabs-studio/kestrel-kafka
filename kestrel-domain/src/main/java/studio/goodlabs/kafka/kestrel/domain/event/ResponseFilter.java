package studio.goodlabs.kafka.kestrel.domain.event;

import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import java.util.Objects;
import java.util.Optional;

/**
 * Which written responses a query is about, by the errors they reported (ADR-0006). The answer is
 * three-valued ({@link Decision}): a response with no reported errors, or whose entity list was cut
 * before the entity asked about, is {@code NOT_REPORTED}, never a mismatch.
 */
public record ResponseFilter(Optional<KafkaErrorCode> topLevel, Optional<PartitionError> partitionError) {

    /** A partition and the code a response is expected to have reported for it. */
    public record PartitionError(PartitionReference partition, KafkaErrorCode error) {
        public PartitionError {
            Objects.requireNonNull(partition, "partition");
            Objects.requireNonNull(error, "error");
        }
    }

    public ResponseFilter {
        Objects.requireNonNull(topLevel, "topLevel");
        Objects.requireNonNull(partitionError, "partitionError");
    }

    public static ResponseFilter any() {
        return new ResponseFilter(Optional.empty(), Optional.empty());
    }

    public ResponseFilter topLevel(KafkaErrorCode code) {
        return new ResponseFilter(Optional.of(code), partitionError);
    }

    public ResponseFilter partitionError(PartitionReference partition, KafkaErrorCode code) {
        return new ResponseFilter(topLevel, Optional.of(new PartitionError(partition, code)));
    }

    /** Whether {@code response} is one this filter selects. */
    public Decision evaluate(ScenarioEvent.ResponseWritten response) {
        Decision result = Decision.MATCHES;
        if (topLevel.isPresent()) {
            result = result.and(response.errors()
                    .flatMap(ResponseErrors::topLevel)
                    .map(code -> Decision.of(code.equals(topLevel.get())))
                    .orElse(Decision.NOT_REPORTED));
        }
        if (partitionError.isPresent()) {
            PartitionError wanted = partitionError.get();
            result = result.and(response.errors()
                    .map(errors -> errors.errorFor(wanted.partition())
                            .map(code -> Decision.of(code.equals(wanted.error())))
                            .orElse(errors.entitiesTruncated() ? Decision.NOT_REPORTED : Decision.DOES_NOT_MATCH))
                    .orElse(Decision.NOT_REPORTED));
        }
        return result;
    }
}
