// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.out;

import java.util.List;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.event.HoldOutcome;
import studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule;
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
     * @throws BackendError.AlreadyExists if a rule with this id is armed; nothing changes, and the first
     *     rule stays armed
     * @throws BackendError.InvalidArgument if the rule cannot be armed as it is (for example an id the backend
     *     cannot use); nothing changes
     * @throws BackendError.Unresolved if the call may have reached the backend and it cannot be said whether the
     *     rule was installed; the caller disarms by id (a {@code NotFound} answer is the proof of absence)
     */
    ArmedRule arm(FaultRule rule);

    /**
     * Removes a rule. Requests already matched by it are unaffected.
     *
     * @throws BackendError.NotFound if no rule with this id is armed (never armed, or already disarmed). It is
     *     never a silent success: a caller whose goal is absence treats it as reached, and a caller that
     *     thought the rule was armed has found out it was not
     * @throws BackendError.Unresolved if the call may have reached the backend and it cannot be said whether the
     *     rule was removed
     */
    void disarm(RuleId id);

    /**
     * Installs a connection rule (ADR-0015 amendment, D2-01): a fault that acts on the next accepted connections, not
     * on a request. Same acknowledgement and observation semantics as {@link #arm}: it returns after the rule is
     * active, and when replayable observation is negotiated the backend records {@code RuleArmed} first and the
     * result carries its sequence. It is removed with {@link #disarm}, and it shares the rule-id namespace of request
     * rules. Capabilities: {@link ConnectionRule#required()}.
     *
     * <p>The default refuses: a port for a capability the session does not advertise throws, it never no-ops.
     *
     * @throws BackendError.CapabilityMissing if the session cannot honor this rule (naming the ids it lacks)
     * @throws BackendError.AlreadyExists if a rule with this id is armed
     */
    default ArmedRule armConnection(ConnectionRule rule) {
        throw new BackendError.CapabilityMissing(rule.required(), "this session offers no connection rules");
    }

    /**
     * Releases what the hold rule {@code id} holds now (a request held before apply, or a response withheld) and
     * returns the <em>established outcome of every hold the rule has made</em>, in the order they began (ADR-0015
     * section 3a). It is a mutating call and it is repeatable: a hold that was already released, or discarded by a
     * lost connection or a closed session, reports what happened to it and is not touched again, so a release after a
     * discard returns the discard and processes nothing. {@code RELEASED} is not the same as the request having taken
     * effect. Capabilities: {@code fault.before-apply.hold.<api>.signal} or
     * {@code fault.before-send.withhold.<api>.signal}, whichever armed the rule.
     *
     * <p>The default refuses: a port for a capability the session does not advertise throws, it never no-ops.
     *
     * @throws BackendError.CapabilityMissing if the session offers no holds
     * @throws BackendError.NotFound if no such rule exists or the rule holds nothing yet (wait for its
     *     {@code FaultApplied}, or for the hold, before releasing); never a hang
     * @throws BackendError.Unresolved if the call may have reached the backend and it cannot be said whether the
     *     hold was released; the caller reconciles by the trace (a {@code RequestHoldResolved} or
     *     {@code ResponseReleased})
     */
    default List<HoldOutcome> release(RuleId id) {
        throw new BackendError.CapabilityMissing(
                Set.of(), "this session offers no holds, so rule " + id + " holds nothing that could be released");
    }
}
