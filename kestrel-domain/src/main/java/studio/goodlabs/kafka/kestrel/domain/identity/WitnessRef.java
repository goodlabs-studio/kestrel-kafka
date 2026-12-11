// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.identity;

import java.util.Objects;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;

/**
 * A reference to a witness together with the kind of query that produced it. An oracle that reads a log takes a
 * {@code WitnessRef<StateQuery.LogRead>}, so naming a partition-offsets witness there does not compile; a definition built from the wire
 * is refused by the same rule (an assertion's witness requirement states its kind and the validator compares it with the step's query).
 * The wire form is the name.
 */
public record WitnessRef<Q extends StateQuery>(String name, Class<Q> kind) {
    public WitnessRef {
        Objects.requireNonNull(name, "witness");
        Objects.requireNonNull(kind, "kind");
        if (name.isBlank()) throw new IllegalArgumentException("a witness needs a name");
    }

    public static <Q extends StateQuery> WitnessRef<Q> of(String name, Class<Q> kind) { return new WitnessRef<>(name, kind); }

    /** A witness of a log read. */
    public static WitnessRef<StateQuery.LogRead> log(String name) { return new WitnessRef<>(name, StateQuery.LogRead.class); }

    @Override public String toString() { return name; }
}
