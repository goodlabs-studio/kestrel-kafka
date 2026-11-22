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
     * Close the connection the request arrived on abruptly, with a TCP reset (RST) instead of an orderly close (FIN),
     * so the peer sees "connection reset" and not a clean end of stream (ADR-0015 section 11, D2-03). Same phases
     * as {@link DisconnectConnection}; at {@code AFTER_APPLY_BEFORE_RESPONSE} the request is applied and its
     * acknowledgment is lost. Capability {@code fault.<phase>.reset.<api>}. A backend that cannot reset a
     * connection refuses the rule; it never substitutes an orderly close.
     */
    record ResetConnection() implements RuleAction {}

    /**
     * Do nothing but be counted. The rule still matches (ADR-0005) and the backend still records
     * {@code RuleMatched}; no fault is applied, so there is no {@code FaultApplied}. This is the
     * backend-side trigger behind {@code WaitFor}: its {@code RuleMatched} event is the barrier,
     * so the engine never counts occurrences itself.
     */
    record Observe() implements RuleAction {}

    /**
     * Delay the <em>processing</em> of the matched request until it is released on signal ({@code FaultHandle.release}),
     * or discard it, without it ever being processed, when the SUT's data-plane connection is definitively lost or the
     * session closes (ADR-0015 section 3a). Valid only at {@code BEFORE_APPLY}: nothing has changed broker state. A
     * hold resolves exactly once; releasing it is not the same as the request having taken effect. Capability
     * {@code fault.before-apply.hold.<api>.signal}.
     */
    record HoldRequest() implements RuleAction {}

    /**
     * Let the matched request be processed and retain its genuine response until it is released on signal, or drop it
     * when the connection is lost or the session closes; the effect of the request is never undone (ADR-0015
     * sections 3 and 7). Valid only at {@code BEFORE_SEND}. A withheld response blocks later responses on the same
     * connection, as on a real broker; a scenario that needs a request to overtake it uses another connection.
     * Capability {@code fault.before-send.withhold.<api>.signal}.
     */
    record WithholdResponse() implements RuleAction {}

    /** Apply a cluster mutation. */
    record ApplyMutation(ClusterMutation mutation) implements RuleAction {
        public ApplyMutation {
            Objects.requireNonNull(mutation, "mutation");
        }
    }
}
