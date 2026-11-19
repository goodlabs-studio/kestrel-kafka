package studio.goodlabs.kafka.kestrel.application.port.in;

import java.util.Optional;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterMutationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterObservationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.FaultInjectionPort;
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
 * test decides what passed. It does not complete a trace either: what {@link #observations()}
 * gives is a live prefix, so "never happened" cannot be concluded from an open handle. A caller
 * that wants a negative assertion must subscribe early, keep what it receives, drain after
 * {@link #close()} and check that the stream completed, as {@code ObservedTrace} requires.
 *
 * <p>{@link #close()} only releases the cluster. It is idempotent and valid in any state, and the
 * session id is never reused. After it, the accessors of the ports throw
 * {@code BackendError.Closed}; the values that were fixed when the cluster opened stay readable.
 */
public interface ClusterHandle extends AutoCloseable {

    ClusterSessionId id();

    /** What the session advertises, as it is: never rewritten for a network the specification did not configure. */
    BootstrapEndpoints bootstrapEndpoints();

    /** What this session supports. */
    BackendCapabilities capabilities();

    /** The Kafka compatibility the session presents, per broker; empty when nothing was negotiated. */
    Optional<ClusterCompatibility> compatibility();

    /**
     * The raw fault port. Rules armed through it are not tracked: {@link #faultLifecycle()}'s ledger,
     * {@code armed()} and {@code disarmAll()} know only what was armed through the lifecycle, so arm through
     * {@link #faultLifecycle()} when a rule must be reported and removed, and disarm raw rules yourself.
     */
    FaultInjectionPort faults();

    ClusterMutationPort mutations();

    /**
     * Arms faults through typed handles with hit counts, bounded waits and a disarm-all that leaves nothing armed through the lifecycle
     * (#68). The same lifecycle for the life of the handle; {@link #close()} still releases the cluster, and
     * with it every rule.
     *
     * <p>A default that throws, so a handle implemented outside this library keeps compiling and never
     * pretends to have a lifecycle it does not have.
     *
     * @throws studio.goodlabs.kafka.kestrel.application.port.out.BackendError.CapabilityMissing if this handle
     *     offers none
     */
    default FaultLifecycle faultLifecycle() {
        throw new studio.goodlabs.kafka.kestrel.application.port.out.BackendError.CapabilityMissing(
                java.util.Set.of(studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities.FAULT_ARMING),
                "this cluster handle offers no fault lifecycle");
    }

    ClusterObservationPort observations();

    /**
     * Releases the cluster. Idempotent once it has succeeded. A close that fails (a timeout, a lost
     * connection) throws and leaves the handle open, because the backend may still hold the
     * session: the caller can call it again.
     */
    @Override
    void close();
}
