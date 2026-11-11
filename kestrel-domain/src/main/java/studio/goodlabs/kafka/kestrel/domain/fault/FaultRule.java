package studio.goodlabs.kafka.kestrel.domain.fault;

import java.util.Objects;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;

/**
 * A complete, self-describing fault rule. The backend receives the whole rule before any
 * matching request arrives and executes it locally, so no engine round trip sits in the
 * request path.
 *
 * <p><b>Atomicity:</b> {@code action} executes atomically at {@code phase}, within the one
 * request that matched {@code selector}. Behavior spanning several phases or requests (for
 * example "return an error, then move the leader") is expressed as separate rules, or by a
 * composite action defined later with its own explicit atomicity scope. Composites are not
 * assumed atomic.
 */
public record FaultRule(RuleId id, RequestSelector selector, RequestPhase phase, RuleAction action) {

    public FaultRule {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(selector, "selector");
        Objects.requireNonNull(phase, "phase");
        Objects.requireNonNull(action, "action");
    }

    /** The capabilities a backend must provide to honor this rule; see {@link FaultCapabilities}. */
    public Set<CapabilityId> requiredCapabilities() {
        return FaultCapabilities.required(this);
    }
}
