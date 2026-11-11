package studio.goodlabs.kafka.kestrel.domain.cluster;

import java.util.Objects;

public record TopicSpec(String name, int partitions) {

    public TopicSpec {
        Objects.requireNonNull(name, "name");
        if (name.isBlank()) {
            throw new IllegalArgumentException("topic name must not be blank");
        }
        if (partitions < 1) {
            throw new IllegalArgumentException("a topic needs at least one partition: " + partitions);
        }
    }
}
