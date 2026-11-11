package studio.goodlabs.kafka.kestrel.domain.cluster;

import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import java.util.Objects;

/**
 * A change to logical cluster state. Mutations are modelled once, here. A request-matching
 * rule can trigger one through {@code RuleAction.ApplyMutation}, so what changes is kept
 * separate from what causes the change.
 */
public sealed interface ClusterMutation {

    record MoveLeader(TopicPartition partition, BrokerId newLeader) implements ClusterMutation {
        public MoveLeader {
            Objects.requireNonNull(partition, "partition");
            Objects.requireNonNull(newLeader, "newLeader");
        }
    }
}
