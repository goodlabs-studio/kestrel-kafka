package studio.goodlabs.kafka.kestrel.domain.fault;

import java.util.Objects;
import java.util.Optional;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;

/**
 * A fault that acts on a <em>connection</em>, not on a request (ADR-0015, amendment of D2-01): it has no API key, no
 * phase and no {@code RuleMatched} or {@code FaultApplied}, because nothing has been read when it acts. It is armed
 * through {@code FaultInjectionPort.armConnection} and removed with {@code disarm}; its rule id shares the namespace
 * of request rules.
 *
 * <p>The selector counts connections the backend accepted after the arming, never requests, so ADR-0005's occurrence
 * semantics are untouched. The capabilities it needs are derived like a request rule's: {@link #required()}.
 */
public record ConnectionRule(RuleId id, ConnectionSelector selector, ConnectionAction action) {

    public ConnectionRule {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(selector, "selector");
        Objects.requireNonNull(action, "action");
    }

    /** Which connections a rule acts on: the next {@code count} accepted after the arming, optionally of one broker. */
    public record ConnectionSelector(Optional<BrokerId> broker, int count) {
        public static final int MAX_COUNT = 1000;

        public ConnectionSelector {
            Objects.requireNonNull(broker, "broker");
            if (count < 1 || count > MAX_COUNT) {
                throw new IllegalArgumentException("a connection rule acts on 1 to " + MAX_COUNT + " connections: " + count);
            }
        }

        /** The next {@code count} connections accepted by any broker. */
        public static ConnectionSelector next(int count) {
            return new ConnectionSelector(Optional.empty(), count);
        }

        /** The next {@code count} connections accepted by one broker. Needs {@code fault.connection.match.broker}. */
        public static ConnectionSelector nextOn(BrokerId broker, int count) {
            return new ConnectionSelector(Optional.of(broker), count);
        }
    }

    /** What a connection rule does. Closed: a new action ships with its capability and its contract. */
    public sealed interface ConnectionAction {

        /**
         * Accept the connection at the TCP level and close it with a reset before any byte is read and before the
         * backend's request loop sees it: the client's connect succeeds and its first read or write fails with a
         * connection reset. It is a close at accept, not an {@code ECONNREFUSED}. Capability
         * {@code fault.connection.refuse}; recorded as {@code ConnectionClosed(REFUSED)}.
         */
        record Refuse() implements ConnectionAction {}
    }

    /** The capabilities the rule needs: arming, its action and its predicates. Never fewer. */
    public java.util.Set<studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId> required() {
        java.util.Set<studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId> required = new java.util.LinkedHashSet<>();
        required.add(studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities.FAULT_ARMING);
        if (action instanceof ConnectionAction.Refuse) {
            required.add(new studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId("fault.connection.refuse"));
        } else {
            throw new IllegalStateException("no capability mapping for connection action " + action.getClass().getName());
        }
        if (selector.broker().isPresent()) {
            required.add(new studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId("fault.connection.match.broker"));
        }
        return java.util.Set.copyOf(required);
    }
}
