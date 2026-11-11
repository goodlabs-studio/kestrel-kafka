package studio.goodlabs.kafka.kestrel.domain.cluster;

import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaVersion;
import java.util.List;
import java.util.Objects;

/** What a scenario needs from a cluster. Deliberately limited to broker count, topics, and protocol version. */
public record ClusterSpecification(int brokers, List<TopicSpec> topics, KafkaVersion protocolVersion) {

    public ClusterSpecification {
        if (brokers < 1) {
            throw new IllegalArgumentException("a cluster needs at least one broker: " + brokers);
        }
        Objects.requireNonNull(protocolVersion, "protocolVersion");
        topics = List.copyOf(topics);
    }
}
