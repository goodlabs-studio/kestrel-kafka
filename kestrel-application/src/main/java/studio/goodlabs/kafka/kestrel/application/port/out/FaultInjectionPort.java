package studio.goodlabs.kafka.kestrel.application.port.out;

import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;

/**
 * Installs fault rules in the backend. Capability: {@code CoreCapabilities.FAULT_ARMING}.
 *
 * <p>Rules run inside the backend, at the {@code RequestPhase} they name. The engine installs
 * them before traffic starts and is never in the request path.
 */
public interface FaultInjectionPort {

    /**
     * Installs {@code rule}. Returns only after the backend has acknowledged that the rule is
     * active, so a request that arrives after this returns is guaranteed to be considered
     * against it.
     *
     * <p>Arming and observation are independent. The install is always acknowledged. When
     * replayable observation is supported and negotiated, the backend records {@code RuleArmed}
     * <em>before</em> this returns and the result carries that event's sequence as
     * {@link ArmedRule#replayCursor()}; otherwise there is no cursor.
     *
     * @throws BackendError.CapabilityMissing if the session does not support fault arming, or
     *     cannot honor this rule's phase or action
     */
    ArmedRule arm(FaultRule rule);

    /** Removes a rule. Requests already matched by it are unaffected. */
    void disarm(RuleId id);
}
