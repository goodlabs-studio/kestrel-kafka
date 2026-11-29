// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.out;

import studio.goodlabs.kafka.kestrel.domain.compatibility.ClusterCompatibility;
import java.util.Objects;

/**
 * A backend's answer to "can you present this Kafka target?" (ADR-0007, stage 2). It is asked
 * before anything is provisioned and without capability requirements: which capabilities are
 * needed depends on the variant chosen, and the variant depends on this answer.
 */
public sealed interface CompatibilityResolution {

    /**
     * The backend will present this compatibility profile on each broker. It is a promise:
     * after the session starts, the session's effective profile is checked against it, and a
     * deviation is an infrastructure error.
     */
    record Presents(ClusterCompatibility promised) implements CompatibilityResolution {
        public Presents {
            Objects.requireNonNull(promised, "promised");
        }
    }

    /** The backend cannot present the target, or does not report compatibility at all. */
    record Unsupported(String reason) implements CompatibilityResolution {
        public Unsupported {
            Objects.requireNonNull(reason, "reason");
        }
    }
}
