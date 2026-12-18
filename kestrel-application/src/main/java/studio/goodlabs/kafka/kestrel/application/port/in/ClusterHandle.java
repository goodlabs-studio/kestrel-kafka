// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.in;

import studio.goodlabs.kafka.kestrel.application.port.Spi;
import java.util.Optional;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterMutationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterObservationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.StateInspectionPort;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSessionId;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClusterCompatibility;

/**
 * An open cluster that its caller drives (ADR-0014): the caller runs its own system under test
 * against {@link #bootstrapEndpoints()}, changes the cluster, injects faults and reads what was
 * observed. It adds no semantics to the backend's session: an operation the session does not
 * support throws {@code BackendError.CapabilityMissing}, never does nothing.
 *
 * <p>The handle runs no steps, evaluates no assertions and classifies no outcome; the caller's
 * test decides what passed. It does not wait for or complete a trace unless the caller invokes
 * {@link #events()} ({@code await}) or {@link #finish()}, which compose existing contracts
 * (ADR-0014 amendment P5). What {@link #observations()} gives is a live prefix, so "never happened"
 * cannot be concluded from an open handle. A caller that wants a negative assertion uses
 * {@link #finish()}, or must subscribe early, keep what it receives, drain after {@link #close()}
 * and check that the stream completed, as {@code ObservedTrace} requires.
 *
 * <p>{@link #close()} only releases the cluster. It is idempotent and valid in any state, and the
 * session id is never reused. After it, the accessors of the ports throw
 * {@code BackendError.Closed}; the values that were fixed when the cluster opened stay readable.
 */
public interface ClusterHandle extends AutoCloseable {

    ClusterSessionId id();

    /** What the session advertises, as it is: never rewritten for a network the specification did not configure. */
    BootstrapEndpoints bootstrapEndpoints();

    /**
     * Where an independent witness reads the cluster (see {@code ClusterSession#witnessEndpoints()}): empty when the session has no
     * listener that is never subject to its faults. Fixed when the cluster opened, so it stays readable after {@link #close()}.
     */
    default Optional<BootstrapEndpoints> witnessEndpoints() {
        return Optional.empty();
    }

    /**
     * Where an exchange that addresses the controller directly connects (see {@code ClusterSession#controllerEndpoints()}): empty when the session presents none. Fixed when the
     * cluster opened, so it stays readable after {@link #close()}.
     */
    default Optional<BootstrapEndpoints> controllerEndpoints() {
        return Optional.empty();
    }

    /** What this session supports. */
    BackendCapabilities capabilities();

    /** The Kafka compatibility the session presents, per broker; empty when nothing was negotiated. */
    Optional<ClusterCompatibility> compatibility();

    /**
     * The tracked fault lifecycle, the ordinary way to arm a fault (#68, ADR-0014, ADR-0015): typed handles with hit counts and
     * bounded waits for request rules, connection-rule handles, hold handles, and a ledger whose {@code disarmAll(scope)} leaves
     * nothing armed through it. The same lifecycle for the life of the handle; {@link #close()} still releases the cluster, and
     * with it every rule, and never releases held traffic silently.
     *
     * <p>Mandatory: a handle has a lifecycle or it is not offered. A backend without fault arming is refused when the cluster is
     * opened ({@code ClusterOpening.Unsupported}), so this is never callable and failing. The raw, untracked port is
     * {@link #spi()}.
     *
     * @throws studio.goodlabs.kafka.kestrel.application.port.out.BackendError.Closed after {@link #close()}
     */
    FaultLifecycle faults();

    ClusterMutationPort mutations();

    /**
     * The escape hatch for a backend author or a test of one: the raw session ports, explicit and outside the tracked lifecycle. A
     * rule armed through {@link ClusterSpi#rawFaults()} is not tracked: {@link #faults()}'s ledger, {@code armed()} and
     * {@code disarmAll()} do not know it, and the caller disarms it.
     */
    @Spi
    ClusterSpi spi();

    ClusterObservationPort observations();

    /**
     * Reads state witnesses (#62, ADR-0006 section 7): the session's {@link StateInspectionPort} as it is, a composition
     * that adds no semantics (ADR-0014). A witness is a record of its own and never an observation event; a kind or a
     * guarantee the session does not advertise is refused with {@code BackendError.CapabilityMissing}, never answered
     * with a weaker or empty witness. After {@link #close()} this throws {@code BackendError.Closed}. A read is not a
     * mutation: it takes no part in the unresolved-mutation guard.
     *
     * <p>A default that throws, so a handle implemented outside this library keeps compiling and never pretends to
     * read state it cannot.
     *
     * @throws studio.goodlabs.kafka.kestrel.application.port.out.BackendError.CapabilityMissing if this handle
     *     offers none
     */
    default StateInspectionPort state() {
        throw new studio.goodlabs.kafka.kestrel.application.port.out.BackendError.CapabilityMissing(
                java.util.Set.of(studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities.STATE_INSPECTION),
                "this cluster handle offers no state inspection");
    }

    /**
     * The canonical await by position (ADR-0014 amendment P1): a subscription, a filter and a bound, composed
     * from {@link #observations()}. A default that throws, so a handle implemented outside this library keeps
     * compiling and never pretends to wait.
     *
     * @throws studio.goodlabs.kafka.kestrel.application.port.out.BackendError.CapabilityMissing if this handle
     *     offers none
     */
    default ClusterEvents events() {
        throw new studio.goodlabs.kafka.kestrel.application.port.out.BackendError.CapabilityMissing(
                java.util.Set.of(studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities.OBSERVATION),
                "this cluster handle offers no await");
    }

    /**
     * The trace finisher (ADR-0014 amendment P2): opens a recording subscription from sequence 1, <em>then</em>
     * releases the cluster, then waits for the subscription to complete. One-shot: a second call returns the
     * recorded result and does not close again. It returns evidence ({@link FinishedTrace}); it runs no steps,
     * evaluates no assertion and classifies no outcome. A close that fails throws, as {@link #close()} does, and
     * leaves the handle open.
     *
     * @throws studio.goodlabs.kafka.kestrel.application.port.out.BackendError.CapabilityMissing if this handle
     *     offers none
     */
    default FinishedTrace finish() {
        throw new studio.goodlabs.kafka.kestrel.application.port.out.BackendError.CapabilityMissing(
                java.util.Set.of(studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities.OBSERVATION),
                "this cluster handle offers no trace finisher");
    }

    /**
     * Releases the cluster. Idempotent once it has succeeded. A close that fails (a timeout, a lost
     * connection) throws and leaves the handle open, because the backend may still hold the
     * session: the caller can call it again.
     */
    @Override
    void close();
}
