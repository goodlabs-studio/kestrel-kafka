// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.in;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.compatibility.RequirementVerdict;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;

/**
 * How an attempt to open a cluster ended (ADR-0014). The kinds are the ones a scenario can end in
 * before it runs, and none of them is a pass, a failure or a skip: the caller decides what
 * {@code Unsupported} or {@code Inapplicable} means for its own test. An unsupported platform or
 * a handshake mismatch is an {@link InfrastructureError}, never {@link Unsupported}.
 */
public sealed interface ClusterOpening {

    /** The cluster is open and the caller owns the handle. */
    record Opened(ClusterHandle handle) implements ClusterOpening {
        public Opened {
            Objects.requireNonNull(handle, "handle");
        }
    }

    /** The backend cannot provide what was required, found before provisioning or right after start. */
    record Unsupported(Set<CapabilityId> missing, UnsupportedStage stage, String detail) implements ClusterOpening {
        public Unsupported {
            missing = Set.copyOf(missing);
            Objects.requireNonNull(stage, "stage");
            Objects.requireNonNull(detail, "detail");
        }
    }

    /** The Kafka target cannot meet the requirements, so the cluster was never asked for. */
    record Inapplicable(String detail, List<RequirementVerdict> evidence) implements ClusterOpening {
        public Inapplicable {
            Objects.requireNonNull(detail, "detail");
            evidence = List.copyOf(evidence);
        }
    }

    record Cancelled(String detail) implements ClusterOpening {
        public Cancelled {
            Objects.requireNonNull(detail, "detail");
        }
    }

    /** Something other than what was asked for went wrong: the backend, the launcher, the transport. */
    record InfrastructureError(String detail) implements ClusterOpening {
        public InfrastructureError {
            Objects.requireNonNull(detail, "detail");
        }
    }

    /** The handle, when the cluster opened. */
    default Optional<ClusterHandle> opened() {
        return this instanceof Opened opened ? Optional.of(opened.handle()) : Optional.empty();
    }
}
