// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.List;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Action;

/**
 * What the performer of an operation is told to do: the action with every embedded expectation removed (consolidation design 8.6,
 * constraint C3). A consumer's implementation receives the inputs of an operation (the topic, the records, the isolation to
 * read at) and returns what it actually observed; it is never told what the engine expects to observe, so it cannot make the
 * expectation true by reporting it. The engine keeps the original action and judges the actual receipt against it.
 *
 * <p>The projection is defined for the kinds below only (S13 adds the exact Metadata request, whose answer is reported as a receipt that the engine judges
 * against the expectation it kept, and the seeded record, which has none). An action of any other kind embeds an expectation this projection does not
 * yet separate (the exact-wire exchanges and the polls of the operation algebra, slice S21), so a consumer-supplied binding cannot
 * be handed it and its plan is refused {@code Unsupported} at preflight; it is never handed an action with its expectation intact.
 * When S21 has removed every embedded expectation the projection is the identity and this class is deleted.
 */
public final class ActionInputs {
    private ActionInputs() {}

    /** Whether a consumer-supplied binding can be handed this action as inputs only. A checkpoint is the engine's, never handed over. */
    public static boolean projectable(Action action) {
        return action instanceof ActorWorkload.Open || action instanceof ActorWorkload.Close || action instanceof ActorWorkload.Metadata
                || action instanceof ActorWorkload.Produce || action instanceof ActorWorkload.QueueProduce
                || action instanceof ActorWorkload.AwaitAcks || action instanceof ActorWorkload.NoAcks
                || action instanceof ActorWorkload.Readback || action instanceof ActorWorkload.SeedRecord || action instanceof ActorWorkload.WireMetadata
                || action instanceof ActorWorkload.BeginTransaction || action instanceof ActorWorkload.EndTransaction || action instanceof ActorWorkload.AbandonTransaction
                // The exact-wire requests hold no expectation of their response (#525, S21): the request is the input, and the response is reported. A Fetch v13 and v16
                // answer in their own receipts, which are admitted with the whole completion, so they are not handed to a binding.
                || action instanceof ActorWorkload.WireConnect || action instanceof ActorWorkload.WireProduce || action instanceof ActorWorkload.WireListOffset
                || action instanceof ActorWorkload.PartitionedOffsetCommit || action instanceof ActorWorkload.PartitionedOffsetFetch
                || action instanceof ActorWorkload.LookupCoordinator || action instanceof ActorWorkload.InitAtCoordinator || action instanceof ActorWorkload.BindGroupCoordinator || action instanceof ActorWorkload.BatchOffsetFetch
                || action instanceof ActorWorkload.GroupExchange || action instanceof ActorWorkload.TransactionExchange || action instanceof ActorWorkload.EstablishRouting
                || action instanceof ActorWorkload.WirePartitionRead && !TopicIdFetchAdmission.typed(action);
    }

    /**
     * The inputs of {@code action}: the same action with its expectation cleared. A readback keeps its isolation and loses the expected
     * records, so the performer reads what the log holds and reports it.
     *
     * @throws IllegalArgumentException for an action that is not {@link #projectable}
     */
    public static Action of(Action action) {
        if (!projectable(action)) throw new IllegalArgumentException(action.getClass().getSimpleName() + " has no inputs-only form");
        if (action instanceof ActorWorkload.Readback readback) return new ActorWorkload.Readback(readback.isolation(), List.of());
        // The exact Metadata request keeps what it asks (topic, version, deadline, auto-creation, retry) and loses what it expects of the answer.
        if (action instanceof ActorWorkload.WireMetadata m)
            return new ActorWorkload.WireMetadata(m.actor(), m.topic(), m.version(), 0, List.of(), List.of(), m.timeoutMillis(), m.allowAutoCreation(), m.retryFreshTransport());
        return action;
    }
}
