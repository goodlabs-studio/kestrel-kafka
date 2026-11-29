// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.outcome;

import studio.goodlabs.kafka.kestrel.domain.compatibility.RequirementVerdict;
import java.util.List;
import java.util.Objects;

/** The variant that ran and the compatibility reasoning behind choosing it: why, and on which evidence. */
public record VariantSelection(String variant, List<RequirementVerdict> evidence) {

    public VariantSelection {
        Objects.requireNonNull(variant, "variant");
        evidence = List.copyOf(evidence);
    }
}
