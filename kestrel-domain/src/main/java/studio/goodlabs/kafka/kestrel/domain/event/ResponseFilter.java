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

    /** A partition, optionally under a group, and the code a response is expected to have reported for it. */
    public record PartitionError(PartitionReference partition, KafkaErrorCode error, Optional<String> group) {
        public PartitionError {
            Objects.requireNonNull(partition, "partition");
            Objects.requireNonNull(error, "error");
            Objects.requireNonNull(group, "group");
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
        return new ResponseFilter(topLevel, Optional.of(new PartitionError(partition, code, Optional.empty())));
    }

    /** As {@link #partitionError}, for a partition reported under {@code group} (OffsetFetch from version 8). */
    public ResponseFilter partitionErrorUnderGroup(String group, PartitionReference partition, KafkaErrorCode code) {
        return new ResponseFilter(topLevel, Optional.of(new PartitionError(partition, code, Optional.of(group))));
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
                    .map(errors -> {
                        Optional<KafkaErrorCode> reported = wanted.group().isPresent()
                                ? errors.errorFor(wanted.group().get(), wanted.partition())
                                : errors.errorFor(wanted.partition());
                        if (reported.isPresent()) {
                            return Decision.of(reported.get().equals(wanted.error()));
                        }
                        // Reported under a group, and the filter did not say which: cannot decide.
                        boolean ambiguous = wanted.group().isEmpty() && errors.reportsUnderAGroup(wanted.partition());
                        return errors.entitiesTruncated() || ambiguous ? Decision.NOT_REPORTED : Decision.DOES_NOT_MATCH;
                    })
                    .orElse(Decision.NOT_REPORTED));
        }
        return result;
    }
}
