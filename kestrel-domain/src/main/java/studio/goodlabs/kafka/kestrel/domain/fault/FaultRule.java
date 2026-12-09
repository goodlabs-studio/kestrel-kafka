// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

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
 *
 * <p><b>Validity.</b> Combinations that no backend could honour faithfully are refused at construction with
 * {@link IllegalArgumentException} rather than accepted and ignored: a request is held only before apply; a response is
 * patched or withheld only before send; a rule that also acts on a pending request may only observe it or return an error
 * for it before apply.
 *
 * <p><b>Support and refusal.</b> {@link #requiredCapabilities()} is derived from the rule, not declared. A backend that does
 * not advertise every id refuses the rule; it never arms it narrowed, weakened or ignored, so a rule that could not act
 * is never mistaken for one that did. A backend applies one acting rule per request: a scenario in which another acting
 * rule executed on the request a rule matched is {@code Invalid}, and one whose rule never matched is also {@code Invalid},
 * never a pass.
 */
public record FaultRule(RuleId id, RequestSelector selector, RequestPhase phase, RuleAction action) {

    public FaultRule {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(selector, "selector");
        Objects.requireNonNull(phase, "phase");
        Objects.requireNonNull(action, "action");
        if (selector.includePending()
                && !(action instanceof RuleAction.Observe)
                && !(action instanceof RuleAction.ReturnError && phase == RequestPhase.BEFORE_APPLY)) {
            // What is proven for a request that was already being handled is its answer replaced by an error before it is applied, or its
            // observation: any other action on it is not offered (ADR-0015 amendment, "a request pending when a rule is armed").
            throw new IllegalArgumentException("a rule that also acts on a pending request returns an error before it is applied or observes it, not "
                    + action.getClass().getSimpleName() + " at " + phase);
        }
        if (action instanceof RuleAction.HoldRequest && phase != RequestPhase.BEFORE_APPLY) {
            // The guarantee of the hold is that the request has had no effect: only before apply (ADR-0015 section 3a).
            throw new IllegalArgumentException("a request is held before it is applied, not at " + phase);
        }
        if (action instanceof RuleAction.PatchResponse && phase != RequestPhase.BEFORE_SEND) {
            // A response exists, with content that can be changed, only before send (ADR-0015 section 2).
            throw new IllegalArgumentException("a response is patched before it is sent, not at " + phase);
        }
        if (action instanceof RuleAction.WithholdResponse && phase != RequestPhase.BEFORE_SEND) {
            // A response exists, with content that can be retained, only before send (ADR-0015 section 2).
            throw new IllegalArgumentException("a response is withheld before it is sent, not at " + phase);
        }
    }

    /** The capabilities a backend must provide to honor this rule; see {@link FaultCapabilities}. */
    public Set<CapabilityId> requiredCapabilities() {
        return FaultCapabilities.required(this);
    }
}
