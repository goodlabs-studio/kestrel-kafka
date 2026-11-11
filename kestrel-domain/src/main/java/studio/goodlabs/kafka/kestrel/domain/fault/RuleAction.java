package studio.goodlabs.kafka.kestrel.domain.fault;

import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import java.util.Objects;

/** What a matched rule does. Add variants when a scenario needs them. */
public sealed interface RuleAction {

    /** Respond with a Kafka error code. */
    record ReturnError(KafkaErrorCode error) implements RuleAction {
        public ReturnError {
            Objects.requireNonNull(error, "error");
        }
    }

    /** Close the connection the request arrived on. */
    record DisconnectConnection() implements RuleAction {}

    /** Apply a cluster mutation. */
    record ApplyMutation(ClusterMutation mutation) implements RuleAction {
        public ApplyMutation {
            Objects.requireNonNull(mutation, "mutation");
        }
    }
}
