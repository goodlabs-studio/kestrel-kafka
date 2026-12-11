// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.bootstrap;

import java.util.Set;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityResolution;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement;

/**
 * A backend whose sessions belong to the registry that created it: every one it starts is owned,
 * and none starts once the registry is closed. Everything else is the backend's own answer.
 */
final class OwnedBackend implements ClusterBackend {

    private final BackendRegistry registry;
    private final ClusterBackend backend;

    OwnedBackend(BackendRegistry registry, ClusterBackend backend) {
        this.registry = registry;
        this.backend = backend;
    }

    @Override
    public BackendCapabilities capabilities() {
        return backend.capabilities();
    }

    @Override
    public java.util.Optional<String> implementationVersion() {
        return backend.implementationVersion();
    }

    @Override
    public CompatibilityResolution resolveCompatibility(
            ClusterSpecification spec, Set<CompatibilityRequirement> brokerRequirements) {
        return backend.resolveCompatibility(spec, brokerRequirements);
    }

    @Override
    public PreflightResult preflight(ClusterSpecification spec, Set<CapabilityRequirement> required) {
        return backend.preflight(spec, required);
    }

    @Override
    public ClusterSession start(ClusterSpecification spec) {
        registry.beginStart();
        ClusterSession started;
        try {
            started = backend.start(spec);
        } catch (RuntimeException | Error e) {
            registry.abortStart();
            throw e;
        }
        return registry.admit(new OwnedSession(registry, started));
    }
}
