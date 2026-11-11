package studio.goodlabs.kafka.kestrel.domain.cluster;

import java.util.Objects;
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
