// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.out;

import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSessionId;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClusterCompatibility;
import java.util.Optional;

/**
 * One isolated cluster, owned by one test. Every operation on the cluster goes through the
 * session's ports, so concurrent tests cannot reach each other's cluster, rules or events.
 * That isolation is a requirement on every backend.
 *
 * <p>The ports are always present. A port whose capability this session does not advertise
 * rejects its operations with {@link BackendError.CapabilityMissing}; it never ignores them.
 */
public interface ClusterSession extends AutoCloseable {

    ClusterSessionId id();

    /** Where the system under test connects, over the ordinary Kafka protocol. */
    BootstrapEndpoints bootstrapEndpoints();

    /**
     * Where an <em>independent witness</em> reads the cluster: a bootstrap address on a listener that is never subject to the session's
     * faults, never counted by its rules and never recorded in its events, so what a witness reads of Kafka's own state cannot be
     * shaped by the mechanism that induced a fault. Empty means the session has no such listener (kfake has one listener, and it is
     * the system under test's): never an address that is also in {@link #bootstrapEndpoints()}, and never a guess.
     */
    default Optional<BootstrapEndpoints> witnessEndpoints() {
        return Optional.empty();
    }

    /**
     * Where an exchange that addresses the cluster's controller directly connects (#525, S21; {@code CoreCapabilities.CONTROLLER_ENDPOINT}): an address reachable without passing
     * through the target the system under test uses, and which serves the controller's requests. Empty means the session presents none, and a backend that presents none must not
     * advertise the capability; never a guess. It may be an address that is also in {@link #bootstrapEndpoints()} when nothing sits between the two (the session then says so by
     * advertising the capability), unlike {@link #witnessEndpoints()}, which is never one.
     */
    default Optional<BootstrapEndpoints> controllerEndpoints() {
        return Optional.empty();
    }

    /** What this session actually supports. Always a subset of its backend's {@code capabilities()}. */
    BackendCapabilities runtimeCapabilities();

    /**
     * The Kafka compatibility this session actually presents, per broker (ADR-0007): the
     * <em>effective</em> profile, to be compared with what the backend promised. Empty means the
     * session does not report one; for a backend that made a promise that is a broken promise.
     */
    default Optional<ClusterCompatibility> effectiveCompatibility() {
        return Optional.empty();
    }

    FaultInjectionPort faults();

    ClusterMutationPort mutations();

    ClusterObservationPort observations();

    StateInspectionPort state();

    /** Releases the cluster. Idempotent: closing a closed session does nothing. */
    @Override
    void close();
}
