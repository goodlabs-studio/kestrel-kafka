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

    /**
     * Do nothing but be counted. The rule still matches (ADR-0005) and the backend still records
     * {@code RuleMatched}; no fault is applied, so there is no {@code FaultApplied}. This is the
     * backend-side trigger behind {@code WaitFor}: its {@code RuleMatched} event is the barrier,
     * so the engine never counts occurrences itself.
     */
    record Observe() implements RuleAction {}

    /** Apply a cluster mutation. */
    record ApplyMutation(ClusterMutation mutation) implements RuleAction {
        public ApplyMutation {
            Objects.requireNonNull(mutation, "mutation");
        }
    }
}
