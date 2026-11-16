package studio.goodlabs.kafka.kestrel.domain.cluster;

import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import java.util.List;
import java.util.Objects;

/**
 * What a scenario needs from a cluster: broker count, topics, the Kafka it intends to run against and
 * where the brokers listen
 * and whether a request for an unknown topic creates it.
 */
public record ClusterSpecification(
        int brokers, List<TopicSpec> topics, KafkaTarget target, BrokerEndpoints endpoints, TopicAutoCreation autoCreation) {

    public ClusterSpecification {
        if (brokers < 1) {
            throw new IllegalArgumentException("a cluster needs at least one broker: " + brokers);
        }
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(endpoints, "endpoints");
        Objects.requireNonNull(autoCreation, "autoCreation");
        topics = List.copyOf(topics);
        endpoints.basePort().ifPresent(port -> {
            if (port + brokers - 1 > 65535) {
                throw new IllegalArgumentException("ports " + port + ".." + (port + brokers - 1) + " are out of range");
            }
        });
    }

    /** A cluster whose topics are created only by being asked for. */
    public ClusterSpecification(int brokers, List<TopicSpec> topics, KafkaTarget target, BrokerEndpoints endpoints) {
        this(brokers, topics, target, endpoints, TopicAutoCreation.DISABLED);
    }

    /** A cluster on loopback, on ports the backend picks. */
    public ClusterSpecification(int brokers, List<TopicSpec> topics, KafkaTarget target) {
        this(brokers, topics, target, BrokerEndpoints.LOOPBACK);
    }

    public ClusterSpecification withBrokers(int brokers) {
        return new ClusterSpecification(brokers, topics, target, endpoints, autoCreation);
    }

    public ClusterSpecification withEndpoints(BrokerEndpoints endpoints) {
        return new ClusterSpecification(brokers, topics, target, endpoints, autoCreation);
    }

    public ClusterSpecification withTopics(List<TopicSpec> topics) {
        return new ClusterSpecification(brokers, topics, target, endpoints, autoCreation);
    }

    public ClusterSpecification withAutoCreation(TopicAutoCreation autoCreation) {
        return new ClusterSpecification(brokers, topics, target, endpoints, autoCreation);
    }
}
