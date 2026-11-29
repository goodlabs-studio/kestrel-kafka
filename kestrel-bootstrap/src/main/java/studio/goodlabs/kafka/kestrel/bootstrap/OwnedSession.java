// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.bootstrap;

import java.util.Optional;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterMutationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterObservationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.FaultInjectionPort;
import studio.goodlabs.kafka.kestrel.application.port.out.StateInspectionPort;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSessionId;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClusterCompatibility;

/**
 * A session its registry owns. Either its user or the registry's shutdown may close it, whichever
 * comes first; after that its ports throw {@link BackendError.Closed} instead of reaching a cluster
 * that is gone. A close that fails leaves it open and owned, so it can be tried again.
 */
final class OwnedSession implements ClusterSession {

    private final BackendRegistry registry;
    private final ClusterSession session;
    private volatile boolean closed;

    OwnedSession(BackendRegistry registry, ClusterSession session) {
        this.registry = registry;
        this.session = session;
    }

    private ClusterSession open() {
        if (closed) {
            throw new BackendError.Closed("the cluster " + session.id() + " is closed");
        }
        return session;
    }

    @Override
    public ClusterSessionId id() {
        return session.id();
    }

    @Override
    public BootstrapEndpoints bootstrapEndpoints() {
        return session.bootstrapEndpoints();
    }

    @Override
    public java.util.Optional<BootstrapEndpoints> witnessEndpoints() {
        return session.witnessEndpoints();
    }

    @Override
    public BackendCapabilities runtimeCapabilities() {
        return session.runtimeCapabilities();
    }

    @Override
    public Optional<ClusterCompatibility> effectiveCompatibility() {
        return session.effectiveCompatibility();
    }

    @Override
    public FaultInjectionPort faults() {
        return open().faults();
    }

    @Override
    public ClusterMutationPort mutations() {
        return open().mutations();
    }

    @Override
    public ClusterObservationPort observations() {
        return open().observations();
    }

    @Override
    public StateInspectionPort state() {
        return open().state();
    }

    /** Serialised per session, so the user and the shutdown cannot release it at the same time. */
    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        session.close();
        closed = true;
        registry.release(this);
    }
}
