// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.out;

import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import java.util.Objects;
import java.util.Set;

/** The answer to "could this backend run this scenario's cluster and requirements?", given before anything is provisioned. */
public sealed interface PreflightResult {

    record Supported() implements PreflightResult {}

    record Unsupported(Set<CapabilityId> missing, String reason) implements PreflightResult {
        public Unsupported {
            missing = Set.copyOf(missing);
            Objects.requireNonNull(reason, "reason");
        }
    }
}
