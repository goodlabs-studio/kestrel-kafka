// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api.authoring;

import java.util.List;
import java.util.Objects;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;

/**
 * Factories of {@link FaultRule}: each names the phase of the failure in its own name, so a rule never conflates a request that
 * failed before it was applied with one whose acknowledgment was lost after it was (#445.2). There is no default phase and no factory
 * that takes one: the phase is a statement about the experiment, and it is part of what each method is called.
 *
 * <p>Every factory returns the existing {@link FaultRule}; nothing here is a new kind of rule, and the rule's validity checks and the
 * capabilities it needs are the rule's own. Combine with {@link Selectors}:
 *
 * <pre>{@code
 * FaultRule lost = Faults.loseResponseAfterApply(new RuleId("lost-ack"), Selectors.produce("orders", 0).nth(1).build());
 * }</pre>
 */
public final class Faults {

    private Faults() {}

    /**
     * The request is applied and its acknowledgment is lost: the connection is closed after the request took effect and before the
     * response is written ({@code AFTER_APPLY_BEFORE_RESPONSE}, a disconnect).
     */
    public static FaultRule loseResponseAfterApply(RuleId id, RequestSelector selector) {
        return new FaultRule(id, selector, RequestPhase.AFTER_APPLY_BEFORE_RESPONSE, new RuleAction.DisconnectConnection());
    }

    /** The request is answered with {@code code} and has no effect: the error is returned before the request is applied ({@code BEFORE_APPLY}). */
    public static FaultRule failBeforeApply(RuleId id, RequestSelector selector, KafkaErrorCode code) {
        Objects.requireNonNull(code, "code");
        return new FaultRule(id, selector, RequestPhase.BEFORE_APPLY, new RuleAction.ReturnError(code));
    }

    /**
     * The request is applied and the genuine response is retained and not written until it is released ({@code BEFORE_SEND}, a withheld
     * response): its effect is on the cluster, the client has no answer. Released with a hold handle, or discarded by the loss of the
     * connection or the session.
     */
    public static FaultRule withholdResponse(RuleId id, RequestSelector selector) {
        return new FaultRule(id, selector, RequestPhase.BEFORE_SEND, new RuleAction.WithholdResponse());
    }

    /**
     * The request is held and not processed until it is released ({@code BEFORE_APPLY}, a held request): it has had no effect while it is
     * held. Released with a hold handle, or discarded by the loss of the connection or the session.
     */
    public static FaultRule holdRequest(RuleId id, RequestSelector selector) {
        return new FaultRule(id, selector, RequestPhase.BEFORE_APPLY, new RuleAction.HoldRequest());
    }

    /**
     * The genuine response is changed by the patch before it is sent ({@code BEFORE_SEND}): the request was handled natively and only
     * what the response reports differs.
     */
    public static FaultRule patchResponse(RuleId id, RequestSelector selector, ResponsePatch patch) {
        Objects.requireNonNull(patch, "patch");
        return new FaultRule(id, selector, RequestPhase.BEFORE_SEND, new RuleAction.PatchResponse(List.of(patch)));
    }
}
