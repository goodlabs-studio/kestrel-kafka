// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.state;

import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;

/**
 * What a state witness promises about its position relative to the observation trace (ADR-0006 section 4,
 * ADR-0012). A small, named, closed set, ordered from the weakest to the strongest. A consumer states the
 * minimum it needs; a backend that cannot substantiate it refuses (it never returns a weaker witness), and
 * the guarantee it did give is stated on every witness, so it can be checked afterwards.
 *
 * <p>A frontier is the sequence number {@code N}, in the backend's own sequence space, that a witness
 * relates to. A witness with no frontier offers {@link #UNORDERED}, whatever else is claimed.
 */
public enum ConsistencyGuarantee {

    /** The state is read at some unstated time during the run: no ordering against any event is promised. */
    UNORDERED("unordered"),

    /**
     * The state reflects every event the backend had recorded up to and including the frontier, and may
     * also reflect the effect of later ones. Enough for "this had already happened by then" claims; never
     * for "this had not happened".
     */
    AT_LEAST_FRONTIER("at-least-frontier"),

    /** The state is exactly the state after the event at the frontier: no later effect is reflected. */
    ATOMIC_AT_FRONTIER("atomic-at-frontier");

    private final String id;

    ConsistencyGuarantee(String id) {
        this.id = id;
    }

    /** The stable name used in capability ids and on the wire. */
    public String id() {
        return id;
    }

    /** Whether a witness giving this guarantee meets a consumer that required {@code required}. */
    public boolean satisfies(ConsistencyGuarantee required) {
        return ordinal() >= required.ordinal();
    }

    /**
     * The capability a backend advertises when it can give this guarantee, or {@code null} for
     * {@link #UNORDERED}, which promises nothing and so needs none.
     */
    public CapabilityId capability() {
        return this == UNORDERED ? null : new CapabilityId("state.guarantee." + id);
    }

    /** Whether a frontier must accompany a witness that gives this guarantee. */
    public boolean needsFrontier() {
        return this != UNORDERED;
    }
}
