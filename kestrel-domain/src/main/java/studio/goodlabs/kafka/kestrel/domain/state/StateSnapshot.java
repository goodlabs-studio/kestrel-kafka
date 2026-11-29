// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.state;

import java.util.Objects;
import java.util.OptionalLong;

/**
 * One state witness: what was asked, the backend's answer, and where the answer stands against the trace
 * (ADR-0006 section 3, ADR-0012). It is a record of its own and never an observation event: it has no
 * sequence and no cause, and it is placed against events by its frontier alone.
 *
 * <p>{@code frontier} is supplied by the backend and may be absent, which means <em>not stated</em>: a
 * witness without a frontier gives {@link ConsistencyGuarantee#UNORDERED}, and the constructor refuses a
 * snapshot that claims more. {@code provenance} names the backend and the mechanism that read the state
 * (for a simulator, its own internal state, which is a simulator-truth witness and not what a real
 * broker's administrative API would necessarily answer, ADR-0006).
 */
public record StateSnapshot(
        StateQuery query, StateAnswer answer, OptionalLong frontier, ConsistencyGuarantee guarantee, String provenance) {

    public StateSnapshot {
        Objects.requireNonNull(query, "query");
        Objects.requireNonNull(answer, "answer");
        Objects.requireNonNull(frontier, "frontier");
        Objects.requireNonNull(guarantee, "guarantee");
        Objects.requireNonNull(provenance, "provenance");
        if (provenance.isBlank()) {
            throw new IllegalArgumentException("a witness states its provenance");
        }
        if (frontier.isPresent() && frontier.getAsLong() < 0) {
            throw new IllegalArgumentException("a frontier is a sequence number: " + frontier.getAsLong());
        }
        if (guarantee.needsFrontier() && frontier.isEmpty()) {
            throw new IllegalArgumentException(
                    "a witness without a frontier offers no ordering guarantee, but it claims " + guarantee);
        }
        if (answer instanceof StateAnswer.Present present && !present.value().answers(query)) {
            throw new IllegalArgumentException(
                    "a " + present.value().getClass().getSimpleName() + " does not answer a " + query.kind() + " query");
        }
    }

    /** A present answer with no frontier and no ordering. */
    public static StateSnapshot unordered(StateQuery query, StateValue value, String provenance) {
        return new StateSnapshot(
                query, new StateAnswer.Present(value), OptionalLong.empty(), ConsistencyGuarantee.UNORDERED, provenance);
    }

    /** Whether the backend answered with the state. */
    public boolean present() {
        return answer instanceof StateAnswer.Present;
    }
}
