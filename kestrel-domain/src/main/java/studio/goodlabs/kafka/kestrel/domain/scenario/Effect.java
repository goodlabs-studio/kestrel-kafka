// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

/**
 * What an action or a step does to durable Kafka state (operation and evidence algebra 3.7, #525 S6).
 *
 * <p>It is a necessary filter for an additive insertion and never sufficient: {@link #NONE} and {@link #READ_ONLY} say the action does not
 * change the log, offsets, membership or topology; they do not say the experiment is unchanged by the action's presence (a read can
 * consume a one-shot fault, change request counts, advance client state, sit inside a recovery window or add a connection to
 * attribute). Neutrality is stated by a {@link Footprint} covered by an {@link InsertionSlot}. Anything unclassified is {@link #OTHER}.
 */
public enum Effect {
    NONE, READ_ONLY, WRITES_LOG, TRANSACTION, MEMBERSHIP_OR_OFFSETS, ADMIN, CONNECTION, OTHER;

    /** True for the only two effects that may even be considered for an additive insertion. */
    public boolean mayBeInserted() { return this == NONE || this == READ_ONLY; }

    /** The effect of a composite whose parts have the two given effects: any non-insertable one wins, then the read. */
    public Effect and(Effect other) {
        if (!mayBeInserted()) return this;
        if (!other.mayBeInserted()) return other;
        return this == READ_ONLY || other == READ_ONLY ? READ_ONLY : NONE;
    }
}
