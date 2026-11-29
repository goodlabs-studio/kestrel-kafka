// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.in;

/**
 * What a {@link FaultHandle} has evidence for. Each state is read from the observed events, never
 * inferred: {@code APPLIED} needs a {@code FaultApplied} of the rule, {@code MATCHED} a
 * {@code RuleMatched}. Without observation only {@code ARMED} and {@code DISARMED} are known.
 *
 * <p><b>Provisional before 1.0.</b> These states name what one handle has seen, not which evidence source
 * backs them (a delivered event, a completed trace, the backend's own claim); the API design wants a
 * status that says so. Do not build on the exact set of states.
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
    /**
     * The backend was asked to remove the rule and did. The handle no longer listens, so requests the rule
     * matched earlier can still be applied without this state changing.
     */
    DISARMED
}
