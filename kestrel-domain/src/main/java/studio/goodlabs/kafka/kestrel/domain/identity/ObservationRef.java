// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.identity;

import java.util.Objects;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;

/** A reference to a prepared request observation (the rule id {@code PrepareObservation} names and {@code AwaitObservation} waits for). Never a fault rule, witness or action. */
public record ObservationRef(RuleId rule) {
    public ObservationRef { Objects.requireNonNull(rule, "observation"); }

    public static ObservationRef of(String name) { return new ObservationRef(new RuleId(name)); }

    @Override public String toString() { return rule.value(); }
}
