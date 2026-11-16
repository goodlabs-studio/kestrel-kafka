package studio.goodlabs.kafka.kestrel.domain.cluster;

import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import java.util.List;
import java.util.Objects;

/**
 * What a scenario needs from a cluster: broker count, topics, the Kafka it intends to run against and
 * where the brokers listen.
 */
public record ClusterSpecification(int brokers, List<TopicSpec> topics, KafkaTarget target, BrokerEndpoints endpoints) {

    public ClusterSpecification {
        if (brokers < 1) {
            throw new IllegalArgumentException("a cluster needs at least one broker: " + brokers);
        }
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(endpoints, "endpoints");
        topics = List.copyOf(topics);
        endpoints.basePort().ifPresent(port -> {
            if (port + brokers - 1 > 65535) {
                throw new IllegalArgumentException("ports " + port + ".." + (port + brokers - 1) + " are out of range");
            }
        });
    }

    /** A cluster on loopback, on ports the backend picks. */
    public ClusterSpecification(int brokers, List<TopicSpec> topics, KafkaTarget target) {
        this(brokers, topics, target, BrokerEndpoints.LOOPBACK);
    }

    public ClusterSpecification withBrokers(int brokers) {
        return new ClusterSpecification(brokers, topics, target, endpoints);
    }

    public ClusterSpecification withEndpoints(BrokerEndpoints endpoints) {
        return new ClusterSpecification(brokers, topics, target, endpoints);
    }
}
