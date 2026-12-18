// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.out;

import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import java.util.Optional;
import java.util.Set;

/**
 * A handle on one kind of simulator or cluster provider. Holds no per-test state: each test
 * gets its own {@link ClusterSession} from {@link #start}, and sessions are independent.
 */
public interface ClusterBackend {

    /** What this backend can ever do, regardless of configuration. */
    BackendCapabilities capabilities();

    /**
     * The version of the backend implementation that actually serves this backend (the simulator the sidecar reports, or the
     * broker release a real cluster is started with), for a run's provenance. It is never invented and never blank: a backend that
     * does not know its version answers {@link Optional#empty()}, which is the explicit statement that it is unknown. Every backend
     * states it; there is no default, so none can leave it unconsidered.
     *
     * <p>It may have to reach the backend to know (a sidecar is started and negotiated with), as {@link #capabilities()} may, and
     * it provisions no cluster. A backend that cannot tell because it cannot be reached answers {@link Optional#empty()} rather
     * than failing: the failure belongs to the run that needs the backend.
     */
    Optional<String> implementationVersion();

    /**
     * Whether this backend can run {@code spec} with the {@code required} capabilities.
     * Capabilities may depend on configuration, such as the protocol version, so this is more
     * precise than {@link #capabilities()}. It must not provision anything, and a
     * {@link PreflightResult.Supported} answer must be consistent with {@link #capabilities()}.
     */
    PreflightResult preflight(ClusterSpecification spec, Set<CapabilityRequirement> required);

    /**
     * Whether this backend can present the Kafka target of {@code spec}, and with what profile
     * (ADR-0007). It is asked before {@link #preflight}, provisions nothing, and receives no
     * capability requirements. A {@link CompatibilityResolution.Presents} answer is a promise
     * that the started session's effective profile will match; breaking it is an infrastructure
     * error, never a skippable {@code Unsupported}.
     *
     * <p>The default answers {@link CompatibilityResolution.Unsupported}: a backend that does not
     * report what Kafka it presents cannot run a scenario that has compatibility requirements,
     * and is never assumed to satisfy them.
     *
     * @param brokerRequirements the broker-side requirements, so the backend can supply evidence for
     *     the facts the registry could not settle
     */
    default CompatibilityResolution resolveCompatibility(
            ClusterSpecification spec, Set<CompatibilityRequirement> brokerRequirements) {
        return new CompatibilityResolution.Unsupported(
                "this backend does not report which Kafka compatibility it presents");
    }

    /**
     * Provisions an isolated cluster for one test. The caller owns the session and must
     * close it.
     *
     * @throws BackendError if the cluster cannot be started
     */
    ClusterSession start(ClusterSpecification spec);
}
