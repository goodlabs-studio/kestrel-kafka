// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.inmemory;

import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterMutationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterObservationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.FaultInjectionPort;
import studio.goodlabs.kafka.kestrel.application.port.out.StateInspectionPort;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSessionId;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import java.util.List;
import java.util.Set;

/** A session with an address and an identity and nothing behind it. Every optional port rejects its operations. */
final class InMemorySession implements ClusterSession {

    private final ClusterSessionId id;
    private final BackendCapabilities capabilities;

    InMemorySession(String id, BackendCapabilities capabilities) {
        this.id = new ClusterSessionId(id);
        this.capabilities = capabilities;
    }

    @Override
    public ClusterSessionId id() {
        return id;
    }

    @Override
    public BootstrapEndpoints bootstrapEndpoints() {
        // Not a real listener: nothing accepts connections here.
        return new BootstrapEndpoints(List.of(id.value() + ":9092"));
    }

    @Override
    public BackendCapabilities runtimeCapabilities() {
        return capabilities;
    }

    @Override
    public FaultInjectionPort faults() {
        return new FaultInjectionPort() {
            @Override
            public ArmedRule arm(FaultRule rule) {
                throw missing(CoreCapabilities.FAULT_ARMING);
            }

            @Override
            public void disarm(RuleId ruleId) {
                throw missing(CoreCapabilities.FAULT_ARMING);
            }
        };
    }

    @Override
    public ClusterMutationPort mutations() {
        return mutation -> {
            throw missing(CoreCapabilities.CLUSTER_MUTATION);
        };
    }

    @Override
    public ClusterObservationPort observations() {
        return position -> {
            throw missing(CoreCapabilities.OBSERVATION);
        };
    }

    @Override
    public StateInspectionPort state() {
        return query -> {
            throw missing(CoreCapabilities.STATE_INSPECTION);
        };
    }

    @Override
    public void close() {
        // Nothing is provisioned, so there is nothing to release. Trivially idempotent.
    }

    private static BackendError.CapabilityMissing missing(CapabilityId capability) {
        return new BackendError.CapabilityMissing(
                Set.of(capability), "inmemory-stub does not support " + capability);
    }
}
