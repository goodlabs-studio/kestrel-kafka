package studio.goodlabs.kafka.kestrel.domain.fault;

import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import java.util.Objects;
import java.util.Optional;

/** Selects which request a rule applies to: an API, optionally narrowed to a topic and partition, and which occurrence of it. */
public record RequestSelector(
        KafkaApiKey api, Optional<String> topic, Optional<Integer> partition, Occurrence occurrence) {

    public RequestSelector {
        Objects.requireNonNull(api, "api");
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(partition, "partition");
        Objects.requireNonNull(occurrence, "occurrence");
        if (partition.isPresent() && topic.isEmpty()) {
            throw new IllegalArgumentException("a partition can only be selected together with a topic");
        }
        if (partition.isPresent() && partition.get() < 0) {
            throw new IllegalArgumentException("partition must be non-negative: " + partition.get());
        }
    }

    public static RequestSelector of(KafkaApiKey api, String topic, int partition, Occurrence occurrence) {
        return new RequestSelector(api, Optional.of(topic), Optional.of(partition), occurrence);
    }
}
