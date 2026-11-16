package studio.goodlabs.kafka.kestrel.domain.cluster;

import java.util.Objects;
import java.util.OptionalInt;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;

/**
 * A change to logical cluster state. Mutations are modelled once, here. A request-matching
 * rule can trigger one through {@code RuleAction.ApplyMutation}, so what changes is kept
 * separate from what causes the change.
 */
public sealed interface ClusterMutation {

    /** A stable kebab-case name for this kind of mutation, such as {@code move-leader}. */
    String kind();

    /**
     * What a backend must provide to apply this mutation: the general mutation capability
     * and the one for this specific kind.
     */
    default Set<CapabilityId> requiredCapabilities() {
        return Set.of(CoreCapabilities.CLUSTER_MUTATION, new CapabilityId("cluster.mutation." + kind()));
    }

    /** Creates a topic while the cluster runs. One that already exists is an error, never a no-op. */
    record CreateTopic(TopicSpec topic) implements ClusterMutation {
        public CreateTopic {
            Objects.requireNonNull(topic, "topic");
        }

        @Override
        public String kind() {
            return "create-topic";
        }

        @Override
        public Set<CapabilityId> requiredCapabilities() {
            Set<CapabilityId> required = new java.util.LinkedHashSet<>(ClusterMutation.super.requiredCapabilities());
            if (!topic.configs().isEmpty()) {
                required.add(CoreCapabilities.TOPIC_CONFIG);
            }
            return Set.copyOf(required);
        }
    }

    /** Deletes a topic and its data. A topic that does not exist is an error, never a no-op. */
    record DeleteTopic(String topic) implements ClusterMutation {
        public DeleteTopic {
            Objects.requireNonNull(topic, "topic");
            if (topic.isBlank()) {
                throw new IllegalArgumentException("topic name must not be blank");
            }
        }

        @Override
        public String kind() {
            return "delete-topic";
        }
    }

    /** Grows a topic to {@code partitions} partitions; Kafka cannot shrink one. */
    record ExpandPartitions(String topic, int partitions) implements ClusterMutation {
        public ExpandPartitions {
            Objects.requireNonNull(topic, "topic");
            if (topic.isBlank()) {
                throw new IllegalArgumentException("topic name must not be blank");
            }
            if (partitions < 2) {
                throw new IllegalArgumentException("a topic is expanded to at least two partitions: " + partitions);
            }
        }

        @Override
        public String kind() {
            return "expand-partitions";
        }
    }

    /**
     * Adds a broker while the cluster runs. Without an id the backend picks the next one; with one, an id
     * that is already in the cluster is an error. The partition leaders of the cluster are not promised to
     * stay where they were.
     */
    record AddBroker(OptionalInt brokerId) implements ClusterMutation {
        public AddBroker {
            Objects.requireNonNull(brokerId, "brokerId");
            if (brokerId.isPresent() && brokerId.getAsInt() < 0) {
                throw new IllegalArgumentException("broker id must be non-negative: " + brokerId.getAsInt());
            }
        }

        public static AddBroker next() {
            return new AddBroker(OptionalInt.empty());
        }

        public static AddBroker withId(int id) {
            return new AddBroker(OptionalInt.of(id));
        }

        @Override
        public String kind() {
            return "add-broker";
        }
    }

    /**
     * Removes a broker for good: it leaves the cluster, its connections end, and a client sees it gone. An
     * unknown broker, the last one, and a broker the backend cannot remove without leaving the cluster
     * without a controller are errors, never no-ops.
     */
    record RemoveBroker(BrokerId brokerId) implements ClusterMutation {
        public RemoveBroker {
            Objects.requireNonNull(brokerId, "brokerId");
        }

        @Override
        public String kind() {
            return "remove-broker";
        }
    }

    record MoveLeader(TopicPartition partition, BrokerId newLeader) implements ClusterMutation {
        public MoveLeader {
            Objects.requireNonNull(partition, "partition");
            Objects.requireNonNull(newLeader, "newLeader");
        }

        @Override
        public String kind() {
            return "move-leader";
        }
    }
}
