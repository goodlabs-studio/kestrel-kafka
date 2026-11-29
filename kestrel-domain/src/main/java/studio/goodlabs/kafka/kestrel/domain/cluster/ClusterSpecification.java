// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.cluster;

import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * What a scenario needs from a cluster: broker count, topics, the Kafka it intends to run against and
 * where the brokers listen
 * and whether a request for an unknown topic creates it.
 */
public record ClusterSpecification(
        int brokers, List<TopicSpec> topics, KafkaTarget target, BrokerEndpoints endpoints, TopicAutoCreation autoCreation, ClusterSecurity security) {

    public ClusterSpecification {
        if (brokers < 1) {
            throw new IllegalArgumentException("a cluster needs at least one broker: " + brokers);
        }
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(endpoints, "endpoints");
        Objects.requireNonNull(autoCreation, "autoCreation");
        Objects.requireNonNull(security, "security");
        topics = List.copyOf(topics);
        endpoints.basePort().ifPresent(port -> {
            if (port + brokers - 1 > 65535) {
                throw new IllegalArgumentException("ports " + port + ".." + (port + brokers - 1) + " are out of range");
            }
        });
    }

    /** A cluster with no protection on its data plane. */
    public ClusterSpecification(
            int brokers, List<TopicSpec> topics, KafkaTarget target, BrokerEndpoints endpoints, TopicAutoCreation autoCreation) {
        this(brokers, topics, target, endpoints, autoCreation, ClusterSecurity.NONE);
    }

    public ClusterSpecification withSecurity(ClusterSecurity security) {
        return new ClusterSpecification(brokers, topics, target, endpoints, autoCreation, security);
    }

    /** A cluster whose topics are created only by being asked for. */
    public ClusterSpecification(int brokers, List<TopicSpec> topics, KafkaTarget target, BrokerEndpoints endpoints) {
        this(brokers, topics, target, endpoints, TopicAutoCreation.DISABLED, ClusterSecurity.NONE);
    }

    /** A cluster on loopback, on ports the backend picks. */
    public ClusterSpecification(int brokers, List<TopicSpec> topics, KafkaTarget target) {
        this(brokers, topics, target, BrokerEndpoints.LOOPBACK);
    }

    public ClusterSpecification withBrokers(int brokers) {
        return new ClusterSpecification(brokers, topics, target, endpoints, autoCreation, security);
    }

    public ClusterSpecification withEndpoints(BrokerEndpoints endpoints) {
        return new ClusterSpecification(brokers, topics, target, endpoints, autoCreation, security);
    }

    public ClusterSpecification withTopics(List<TopicSpec> topics) {
        return new ClusterSpecification(brokers, topics, target, endpoints, autoCreation, security);
    }

    public ClusterSpecification withAutoCreation(TopicAutoCreation autoCreation) {
        return new ClusterSpecification(brokers, topics, target, endpoints, autoCreation, security);
    }

    /**
     * What the specification itself asks of a backend, whoever opens the cluster: a scenario or a
     * caller that wants the cluster directly. A cluster off default loopback endpoints needs a
     * backend that can honour them, topic configurations need to be applied, and auto-creation
     * needs the backend to create topics on request.
     */
    public Set<CapabilityRequirement> derivedRequirements() {
        Set<CapabilityRequirement> derived = new LinkedHashSet<>();
        if (!endpoints.isDefault()) {
            derived.add(new CapabilityRequirement(CoreCapabilities.CLUSTER_ENDPOINTS));
        }
        if (topics.stream().anyMatch(topic -> !topic.configs().isEmpty())) {
            derived.add(new CapabilityRequirement(CoreCapabilities.TOPIC_CONFIG));
        }
        if (topics.stream().anyMatch(topic -> topic.configs().containsKey("max.message.bytes"))) {
            derived.add(new CapabilityRequirement(CoreCapabilities.TOPIC_MAX_MESSAGE_BYTES));
        }
        if (security.tls().isPresent()) {
            derived.add(new CapabilityRequirement(CoreCapabilities.CLUSTER_TLS));
        }
        security.sasl().ifPresent(sasl -> {
            sasl.mechanisms().forEach(m -> derived.add(new CapabilityRequirement(m.capability())));
            if (sasl.authorisation()) {
                derived.add(new CapabilityRequirement(CoreCapabilities.CLUSTER_AUTHORISATION));
            }
        });
        if (autoCreation.enabled()) {
            derived.add(new CapabilityRequirement(CoreCapabilities.TOPIC_AUTO_CREATE));
        }
        return Set.copyOf(derived);
    }
}
