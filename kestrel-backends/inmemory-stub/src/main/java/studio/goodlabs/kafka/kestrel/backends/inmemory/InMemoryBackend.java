// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.inmemory;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A test double for exercising Java orchestration. It has no brokers and processes no Kafka
 * requests. It implements session lifecycle and capability reporting and advertises no
 * capabilities, so it only ever satisfies the mandatory core contract.
 *
 * <p>It is <em>not</em> evidence that the architecture can host a second simulator. That
 * needs a backend that actually processes requests.
 */
public final class InMemoryBackend implements ClusterBackend {
        /** A stub that implements nothing: it has no implementation version, which is stated, not left out. */
        @Override public java.util.Optional<String> implementationVersion() { return java.util.Optional.empty(); }


    private final AtomicLong sessionCounter = new AtomicLong();

    @Override
    public BackendCapabilities capabilities() {
        return BackendCapabilities.none();
    }

    @Override
    public PreflightResult preflight(ClusterSpecification spec, Set<CapabilityRequirement> required) {
        Set<CapabilityId> missing = capabilities().missing(required);
        if (missing.isEmpty()) {
            return new PreflightResult.Supported();
        }
        return new PreflightResult.Unsupported(missing, "inmemory-stub does not provide " + missing);
    }

    @Override
    public ClusterSession start(ClusterSpecification spec) {
        return new InMemorySession("inmemory-" + sessionCounter.incrementAndGet(), capabilities());
    }
}
