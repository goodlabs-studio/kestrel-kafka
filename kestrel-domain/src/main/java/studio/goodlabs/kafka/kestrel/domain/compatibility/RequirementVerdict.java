// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.compatibility;

import java.util.Objects;

/** One requirement, its verdict, and why: the evidence a report shows for a compatibility decision. */
public record RequirementVerdict(CompatibilityRequirement requirement, Verdict verdict, String reason) {

    public RequirementVerdict {
        Objects.requireNonNull(requirement, "requirement");
        Objects.requireNonNull(verdict, "verdict");
        Objects.requireNonNull(reason, "reason");
    }

    @Override
    public String toString() {
        return requirement + ": " + verdict + " (" + reason + ")";
    }
}
