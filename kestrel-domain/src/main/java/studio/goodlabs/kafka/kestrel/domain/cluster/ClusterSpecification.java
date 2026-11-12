package studio.goodlabs.kafka.kestrel.domain.cluster;

import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import java.util.List;
import java.util.Objects;

/** What a scenario needs from a cluster: broker count, topics, and the Kafka it intends to run against. */
public record ClusterSpecification(int brokers, List<TopicSpec> topics, KafkaTarget target) {

    public ClusterSpecification {
        if (brokers < 1) {
            throw new IllegalArgumentException("a cluster needs at least one broker: " + brokers);
        }
        Objects.requireNonNull(target, "target");
        topics = List.copyOf(topics);
    }
}
