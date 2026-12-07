// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.List;
import java.util.Objects;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;

/** Structural requirements of a validated definition, independent of target and binding.
 * The union is informational; only the selected variant's requirements are demanded at execution. */
public record ScenarioRequirements(Set<CapabilityRequirement> union, List<Variant> variants) {
    public ScenarioRequirements {
        union = Set.copyOf(union);
        variants = List.copyOf(variants);
    }

    /** Per-variant requirements including the shared requirements, in declaration order. */
    public record Variant(String name, Set<CapabilityRequirement> requirements) {
        public Variant {
            Objects.requireNonNull(name, "name");
            requirements = Set.copyOf(requirements);
        }
    }
}
