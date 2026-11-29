// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.capability;

import java.util.Objects;

/** A capability a scenario needs. Without it the scenario is unsupported, never passed. */
public record CapabilityRequirement(CapabilityId id) {

    public CapabilityRequirement {
        Objects.requireNonNull(id, "id");
    }

    public static CapabilityRequirement of(String id) {
        return new CapabilityRequirement(new CapabilityId(id));
    }
}
