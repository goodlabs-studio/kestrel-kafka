package studio.goodlabs.kafka.kestrel.application.port.in;

/**
 * What a {@link FaultHandle} has evidence for. Each state is read from the observed events, never
 * inferred: {@code APPLIED} needs a {@code FaultApplied} of the rule, {@code MATCHED} a
 * {@code RuleMatched}. Without observation only {@code ARMED} and {@code DISARMED} are known.
 *
 * <p>There is deliberately no "effective" or "restored" state yet: whether the effect reached the
 * client is what the traffic and the recovery assertions decide, not the backend's own claim.
 */
public enum FaultState {
    /** Acknowledged by the backend; no match observed. */
    ARMED,
    /** The rule's trigger fired at least once; its action, if any, has not been seen to execute. */
    MATCHED,
    /** The rule's action was recorded as executed at least once. */
    APPLIED,
    /** The backend was asked to remove the rule and did. */
    DISARMED
}
