// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.capability;

import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.Set;

/** The set of capabilities a backend, or one of its sessions, declares. */
public record BackendCapabilities(Set<CapabilityId> supported) {

    public BackendCapabilities {
        supported = Set.copyOf(supported);
    }

    public static BackendCapabilities none() {
        return new BackendCapabilities(Set.of());
    }

    public static BackendCapabilities of(CapabilityId... ids) {
        return new BackendCapabilities(new LinkedHashSet<>(Arrays.asList(ids)));
    }

    public boolean supports(CapabilityId id) {
        return supported.contains(id);
    }

    /** The required capabilities this set does not provide. Empty means every requirement is met. */
    public Set<CapabilityId> missing(Set<CapabilityRequirement> required) {
        Set<CapabilityId> missing = new LinkedHashSet<>();
        for (CapabilityRequirement requirement : required) {
            if (!supported.contains(requirement.id())) {
                missing.add(requirement.id());
            }
        }
        return Set.copyOf(missing);
    }

    public boolean isSubsetOf(BackendCapabilities other) {
        return other.supported.containsAll(supported);
    }
}
