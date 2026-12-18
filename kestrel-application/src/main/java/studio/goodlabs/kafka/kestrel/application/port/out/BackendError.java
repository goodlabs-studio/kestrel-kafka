// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.out;

import studio.goodlabs.kafka.kestrel.application.port.Consumer;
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
 *   <li>{@link Closed}: the session or its owner is closed.
 *   <li>{@link NotFound}, {@link AlreadyExists}, {@link InvalidArgument} and {@link ResourceExhausted}:
 *       the backend refused the call, before any change, for a reason the caller can act on (#160).
 *       None of them is a {@link TransportFailure}, and none ends a scenario as {@code Invalid}: a
 *       backend cannot always tell that the scenario is wrong, so an admitted run that meets one is an
 *       infrastructure error that names the kind.
 *   <li>{@link Unresolved}: a <em>mutating</em> call was sent and the effect is unknown. It is thrown
 *       only by a mutating call whose request may have left the caller, never by a read, and it is
 *       never a pass and never a failure of the scenario: the caller reconciles by evidence (the
 *       trace), and does not assume the effect did not happen.
 *   <li>{@link Unrecognised}: the backend sent an error kind this side does not know (a newer
 *       backend). A failure of unknown cause, never a pass.
 * </ul>
 *
 * <p>The set is sealed and kinds are added pre-1.0 (ADR-0004: kinds are never collapsed). A consumer
 * that dispatches on it keeps a fail-closed {@code else}; the taxonomy table is in
 * {@code docs/design/java-remote-mapping.md}, and {@link #kind()} is the stable name of each row.
 */
@Consumer
public abstract sealed class BackendError extends RuntimeException
        permits BackendError.CapabilityMissing,
                BackendError.Timeout,
                BackendError.Cancelled,
                BackendError.TransportFailure,
                BackendError.ObservationLost,
                BackendError.Closed,
                BackendError.NotFound,
                BackendError.AlreadyExists,
                BackendError.InvalidArgument,
                BackendError.ResourceExhausted,
                BackendError.Unresolved,
                BackendError.Unrecognised {

    private static final long serialVersionUID = 1L;

    private BackendError(String message, Throwable cause) {
        super(message, cause);
    }

    /**
     * The stable kebab-case name of this kind (the taxonomy of {@code docs/design/java-remote-mapping.md}).
     * Every kind has one and no two share it, so a mapping can be checked against the permitted subclasses.
     */
    public abstract String kind();

    public static final class CapabilityMissing extends BackendError {
        private static final long serialVersionUID = 1L;

        private final transient Set<CapabilityId> missing;

        @Override
        public String kind() {
            return "capability-missing";
        }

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

        @Override
        public String kind() {
            return "timeout";
        }

        public Timeout(String message) {
            super(message, null);
        }
    }

    public static final class Cancelled extends BackendError {
        private static final long serialVersionUID = 1L;

        @Override
        public String kind() {
            return "cancelled";
        }

        public Cancelled(String message) {
            super(message, null);
        }
    }

    public static final class TransportFailure extends BackendError {
        private static final long serialVersionUID = 1L;

        @Override
        public String kind() {
            return "transport-failure";
        }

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

        @Override
        public String kind() {
            return "observation-lost";
        }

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

        @Override
        public String kind() {
            return "closed";
        }

        public Closed(String message) {
            super(message, null);
        }
    }

    /**
     * What the call names does not exist (a session, a rule, a topic, a broker, a partition). Refused before
     * any change.
     */
    public static final class NotFound extends BackendError {
        private static final long serialVersionUID = 1L;

        public NotFound(String message) {
            super(message, null);
        }

        @Override
        public String kind() {
            return "not-found";
        }
    }

    /** What the call would create exists already (a rule id that is armed, a topic, a broker id). Refused before any change. */
    public static final class AlreadyExists extends BackendError {
        private static final long serialVersionUID = 1L;

        public AlreadyExists(String message) {
            super(message, null);
        }

        @Override
        public String kind() {
            return "already-exists";
        }
    }

    /**
     * An argument is not valid, alone or for the cluster as it is (a rule that cannot be armed, an id that does
     * not fit, the last broker). Refused before any change. When it ends an admitted scenario it is an
     * infrastructure error, not {@code Invalid}: the backend cannot always tell that the scenario is wrong.
     */
    public static final class InvalidArgument extends BackendError {
        private static final long serialVersionUID = 1L;

        public InvalidArgument(String message) {
            super(message, null);
        }

        @Override
        public String kind() {
            return "invalid-argument";
        }
    }

    /** A bound of the backend is reached (for example it remembers too many closed sessions). Refused before any change. */
    public static final class ResourceExhausted extends BackendError {
        private static final long serialVersionUID = 1L;

        public ResourceExhausted(String message) {
            super(message, null);
        }

        @Override
        public String kind() {
            return "resource-exhausted";
        }
    }

    /**
     * A mutating call was sent and the backend, or the connection, could not say whether it took effect.
     * It is thrown <em>only</em> by a mutating call (arming or disarming a rule, executing a mutation) whose
     * request may have left the caller; a failure known to be before sending stays {@link TransportFailure}
     * or {@link Timeout}, and a read never throws it. An error kind this side cannot read, on a mutating
     * call, is unresolved too: the effect of an unknown failure is unknown.
     *
     * <p>Java mutations carry no idempotency key and nothing deduplicates them, so a retry is not safe. The
     * caller reconciles by evidence, the trace ({@code RuleArmed}, {@code FaultApplied}), and the cluster
     * handle refuses a conflicting mutation on the same boundary until the session ends.
     */
    public static final class Unresolved extends BackendError {
        private static final long serialVersionUID = 1L;

        /** Why the effect is unknown. */
        public enum Cause {
            /** The call did not complete in time. */
            TIMEOUT,
            /** The connection broke, or the answer could not be read, after the request may have been sent. */
            TRANSPORT,
            /** The backend itself reported a failure that says nothing about the effect, or that it does not know. */
            BACKEND_REPORTED,
            /** The backend sent an error kind this side does not know. */
            UNRECOGNISED_ERROR_KIND
        }

        private final String operation;
        private final Cause unresolvedCause;

        public Unresolved(String operation, Cause cause, String detail, Throwable underlying) {
            super(operation + " has an unknown effect (" + cause + "): " + detail, underlying);
            this.operation = operation;
            this.unresolvedCause = cause;
        }

        /** What was being done, such as {@code arming rule r} or {@code executing mutation create-topic}. */
        public String operation() {
            return operation;
        }

        public Cause unresolvedCause() {
            return unresolvedCause;
        }

        @Override
        public String kind() {
            return "unresolved";
        }
    }

    /**
     * The backend sent an error kind this side does not know, such as one added by a newer backend within
     * version 1 of the control protocol. It is a failure of unknown cause: never a pass, never read as
     * {@code INTERNAL}. On a mutating call the effect is unknown, and the call is {@link Unresolved} instead.
     */
    public static final class Unrecognised extends BackendError {
        private static final long serialVersionUID = 1L;

        private final int wireKind;

        public Unrecognised(int wireKind, String detail) {
            super("unrecognised error kind " + wireKind + " from the backend: " + detail, null);
            this.wireKind = wireKind;
        }

        /** The number the kind arrived with. */
        public int wireKind() {
            return wireKind;
        }

        @Override
        public String kind() {
            return "unrecognised";
        }
    }
}
