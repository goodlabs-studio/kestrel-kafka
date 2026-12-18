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
 * that is gone. A close that fails leaves it open and owned, so release can be tried again.
 */
final class OwnedSession implements ClusterSession {

    private final BackendRegistry registry;
    private final ClusterSession session;
    private volatile boolean closing;
    private boolean released;

    OwnedSession(BackendRegistry registry, ClusterSession session) {
        this.registry = registry;
        this.session = session;
    }

    private ClusterSession open() {
        if (closing) {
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
    public java.util.Optional<BootstrapEndpoints> controllerEndpoints() {
        return session.controllerEndpoints();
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
        open();
        return new FaultInjectionPort() {
            @Override public studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule arm(studio.goodlabs.kafka.kestrel.domain.fault.FaultRule rule) {
                return open().faults().arm(rule);
            }
            @Override public studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule armConnection(studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule rule) {
                return open().faults().armConnection(rule);
            }
            @Override public void disarm(studio.goodlabs.kafka.kestrel.domain.fault.RuleId id) { open().faults().disarm(id); }
            @Override public java.util.List<studio.goodlabs.kafka.kestrel.domain.event.HoldOutcome> release(studio.goodlabs.kafka.kestrel.domain.fault.RuleId id) {
                return open().faults().release(id);
            }
        };
    }

    @Override
    public ClusterMutationPort mutations() {
        open();
        return new ClusterMutationPort() {
            @Override public void execute(studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation mutation) { open().mutations().execute(mutation); }
            @Override public studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutationResult executeWithResult(
                    studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation mutation) {
                return open().mutations().executeWithResult(mutation);
            }
        };
    }

    @Override
    public ClusterObservationPort observations() {
        open();
        return position -> {
            var publisher = open().observations().events(position);
            return subscriber -> { open(); publisher.subscribe(subscriber); };
        };
    }

    @Override
    public StateInspectionPort state() {
        open();
        return request -> open().state().snapshot(request);
    }

    /** Serialised per session, so the user and the shutdown cannot release it at the same time. */
    @Override
    public synchronized void close() {
        if (released) return;
        closing = true;
        try {
            session.close();
        } catch (RuntimeException | Error failure) {
            closing = false; // ADR-0014: a failed release may be retried
            throw failure;
        }
        released = true;
        registry.release(this);
    }
}
