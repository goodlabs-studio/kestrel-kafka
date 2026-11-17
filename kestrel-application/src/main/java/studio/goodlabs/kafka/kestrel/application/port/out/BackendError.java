package studio.goodlabs.kafka.kestrel.application.port.out;

import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import java.util.Set;

/**
 * The failures a backend may report, translated by the adapter from whatever its native
 * errors are. Each kind maps to a different {@code ScenarioOutcome}, so adapters must not
 * collapse them:
 *
 * <ul>
 *   <li>{@link CapabilityMissing}: the operation needs a capability this backend or session lacks.
 *   <li>{@link Timeout}: the backend did not answer in time. This is an infrastructure problem,
 *       not a scenario deadline.
 *   <li>{@link Cancelled}: the caller cancelled the operation.
 *   <li>{@link TransportFailure}: the backend could not be reached or broke the protocol.
 *   <li>{@link ObservationLost}: an observation subscription needed an event the backend no
 *       longer retains. It fails that subscription only, and an active scenario ends as an
 *       infrastructure error; it is never silent and never {@code Unsupported}.
 * </ul>
 */
public abstract sealed class BackendError extends RuntimeException
        permits BackendError.CapabilityMissing,
                BackendError.Timeout,
                BackendError.Cancelled,
                BackendError.TransportFailure,
                BackendError.ObservationLost,
                BackendError.Closed {

    private static final long serialVersionUID = 1L;

    private BackendError(String message, Throwable cause) {
        super(message, cause);
    }

    public static final class CapabilityMissing extends BackendError {
        private static final long serialVersionUID = 1L;

        private final transient Set<CapabilityId> missing;

        public CapabilityMissing(Set<CapabilityId> missing, String message) {
            super(message, null);
            this.missing = Set.copyOf(missing);
        }

        public Set<CapabilityId> missing() {
            return missing;
        }
    }

    public static final class Timeout extends BackendError {
        private static final long serialVersionUID = 1L;

        public Timeout(String message) {
            super(message, null);
        }
    }

    public static final class Cancelled extends BackendError {
        private static final long serialVersionUID = 1L;

        public Cancelled(String message) {
            super(message, null);
        }
    }

    public static final class TransportFailure extends BackendError {
        private static final long serialVersionUID = 1L;

        public TransportFailure(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /**
     * A subscription needed the event at {@code requested}, but the oldest event the backend
     * still retains is {@code oldestRetained}.
     */
    public static final class ObservationLost extends BackendError {
        private static final long serialVersionUID = 1L;

        private final long requested;
        private final long oldestRetained;

        public ObservationLost(long requested, long oldestRetained) {
            super("observation lost: needed sequence " + requested + " but the oldest retained is "
                    + oldestRetained, null);
            this.requested = requested;
            this.oldestRetained = oldestRetained;
        }

        public long requested() {
            return requested;
        }

        public long oldestRetained() {
            return oldestRetained;
        }
    }

    /** The session or the owner it belongs to is closed, so the operation cannot be done. */
    public static final class Closed extends BackendError {
        private static final long serialVersionUID = 1L;

        public Closed(String message) {
            super(message, null);
        }
    }
}
