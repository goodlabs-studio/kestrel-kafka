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
 * </ul>
 */
public abstract sealed class BackendError extends RuntimeException
        permits BackendError.CapabilityMissing,
                BackendError.Timeout,
                BackendError.Cancelled,
                BackendError.TransportFailure {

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
}
