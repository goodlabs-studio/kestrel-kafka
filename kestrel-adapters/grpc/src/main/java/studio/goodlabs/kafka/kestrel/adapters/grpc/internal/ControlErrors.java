// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.grpc.internal;

import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.ProtoUtils;
import studio.goodlabs.kafka.kestrel.adapters.grpc.wire.ControlProto;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;

/**
 * Failures on the wire (ADR-0010). A failed call is a gRPC status plus a typed
 * {@code ControlError} in the trailing metadata. The status alone is too coarse: the core maps each
 * {@link BackendError} kind to a different outcome and must not collapse them, so the kind travels
 * explicitly, and a status without it is read conservatively from the status code.
 */
public final class ControlErrors {

    /**
     * The wire name of the trailing-metadata key carrying the typed error. It is part of the
     * protocol (ADR-0010), spelled out here rather than derived: {@code ProtoUtils.keyForProto}
     * would name it after the message ({@code kestrel.control.v1.ControlError-bin}), and a backend
     * in another language must be able to implement the documented name.
     */
    public static final String ERROR_KEY_NAME = "kestrel-error-bin";

    /** The trailing-metadata key carrying the typed error. */
    public static final Metadata.Key<ControlProto.ControlError> ERROR_KEY = Metadata.Key.of(
            ERROR_KEY_NAME, ProtoUtils.metadataMarshaller(ControlProto.ControlError.getDefaultInstance()));

    private ControlErrors() {}

    /**
     * The status a backend sends for {@code error}: used by a Java host of the protocol. Every kind is mapped
     * explicitly. A kind added to {@link BackendError} and not mapped here is not sent as a bare
     * {@code INTERNAL}: it is sent marked as unmapped with its class name, so it is visible, and a reflection
     * test over {@code BackendError}'s permitted subclasses fails the build before it can ship.
     */
    public static StatusRuntimeException toStatus(BackendError error) {
        ControlProto.ControlError.Builder detail = ControlProto.ControlError.newBuilder().setMessage(String.valueOf(error.getMessage()));
        Status status;
        if (error instanceof BackendError.CapabilityMissing missing) {
            detail.setKind(ControlProto.ControlError.Kind.KIND_CAPABILITY_MISSING)
                    .addAllMissingCapabilityIds(WireMapper.capabilityIds(missing.missing()));
            status = Status.FAILED_PRECONDITION;
        } else if (error instanceof BackendError.Timeout) {
            detail.setKind(ControlProto.ControlError.Kind.KIND_TIMEOUT);
            status = Status.DEADLINE_EXCEEDED;
        } else if (error instanceof BackendError.Cancelled) {
            detail.setKind(ControlProto.ControlError.Kind.KIND_CANCELLED);
            status = Status.CANCELLED;
        } else if (error instanceof BackendError.ObservationLost lost) {
            detail.setKind(ControlProto.ControlError.Kind.KIND_OBSERVATION_LOST)
                    .setRequestedSequence(lost.requested())
                    .setOldestRetainedSequence(lost.oldestRetained());
            status = Status.OUT_OF_RANGE;
        } else if (error instanceof BackendError.Closed) {
            detail.setKind(ControlProto.ControlError.Kind.KIND_CLOSED);
            status = Status.ABORTED;
        } else if (error instanceof BackendError.NotFound) {
            detail.setKind(ControlProto.ControlError.Kind.KIND_NOT_FOUND);
            status = Status.NOT_FOUND;
        } else if (error instanceof BackendError.AlreadyExists) {
            detail.setKind(ControlProto.ControlError.Kind.KIND_ALREADY_EXISTS);
            status = Status.ALREADY_EXISTS;
        } else if (error instanceof BackendError.InvalidArgument) {
            detail.setKind(ControlProto.ControlError.Kind.KIND_INVALID_ARGUMENT);
            status = Status.INVALID_ARGUMENT;
        } else if (error instanceof BackendError.ResourceExhausted) {
            detail.setKind(ControlProto.ControlError.Kind.KIND_RESOURCE_EXHAUSTED);
            status = Status.RESOURCE_EXHAUSTED;
        } else if (error instanceof BackendError.Unresolved) {
            detail.setKind(ControlProto.ControlError.Kind.KIND_UNRESOLVED);
            status = Status.UNKNOWN;
        } else if (error instanceof BackendError.TransportFailure) {
            detail.setKind(ControlProto.ControlError.Kind.KIND_INTERNAL);
            status = Status.INTERNAL;
        } else if (error instanceof BackendError.Unrecognised unrecognised) {
            // A kind this side does not know cannot be forwarded as one: say so, instead of sending a plain internal error.
            detail.setKind(ControlProto.ControlError.Kind.KIND_INTERNAL)
                    .setMessage("unrecognised error kind " + unrecognised.wireKind() + " cannot be forwarded: " + error.getMessage());
            status = Status.INTERNAL;
        } else {
            detail.setKind(ControlProto.ControlError.Kind.KIND_INTERNAL)
                    .setMessage("unmapped BackendError kind " + error.getClass().getName() + ": " + error.getMessage());
            status = Status.INTERNAL;
        }
        Metadata trailers = new Metadata();
        trailers.put(ERROR_KEY, detail.build());
        return status.withDescription(detail.getMessage()).asRuntimeException(trailers);
    }

    /**
     * What the core sees for a failed <em>read</em> (a call with no effect): the typed error if the backend sent
     * one, else the status code. An error kind this side does not know is {@link BackendError.Unrecognised},
     * never {@code INTERNAL} and never a success.
     */
    public static BackendError toBackendError(Throwable failure, String operation) {
        return convert(failure, operation, false);
    }

    /**
     * What the core sees for a failed <em>mutating</em> call (arming or disarming a rule, executing a
     * mutation), whose request may have reached the backend: a refusal the backend made on purpose
     * ({@code NotFound}, {@code AlreadyExists}, {@code InvalidArgument}, {@code ResourceExhausted},
     * {@code CapabilityMissing}, {@code Closed}) keeps its kind, because nothing changed; a failure that does
     * not say whether the call took effect (a timeout, a broken connection, a malformed answer, an internal
     * failure of the backend, an error kind this side does not know) is {@link BackendError.Unresolved}. A
     * backend that does not speak the protocol at all ({@code UNIMPLEMENTED}) applied nothing and stays a
     * transport failure.
     */
    public static BackendError toMutationError(Throwable failure, String operation) {
        return convert(failure, operation, true);
    }

    private static BackendError convert(Throwable failure, String operation, boolean mutating) {
        if (failure instanceof BackendError backendError) {
            return backendError;
        }
        Status status = Status.fromThrowable(failure);
        ControlProto.ControlError detail;
        try {
            Metadata trailers = Status.trailersFromThrowable(failure);
            detail = trailers == null ? null : trailers.get(ERROR_KEY);
            if (detail != null) {
                return typed(detail, operation, failure, mutating);
            }
        } catch (RuntimeException e) {
            // A failure whose detail cannot be read is still a failure, and never an exception of
            // some other kind: every caller, unary or streaming, gets a typed error.
            String what = operation + " failed (" + status.getCode() + ") and its error detail was malformed: " + e;
            return mutating
                    ? new BackendError.Unresolved(operation, BackendError.Unresolved.Cause.TRANSPORT, what, failure)
                    : new BackendError.TransportFailure(what, failure);
        }
        return fromStatus(status, operation, failure, mutating);
    }

    private static BackendError typed(ControlProto.ControlError detail, String operation, Throwable failure, boolean mutating) {
        switch (detail.getKind()) {
            case KIND_CAPABILITY_MISSING:
                return new BackendError.CapabilityMissing(
                        WireMapper.capabilities(detail.getMissingCapabilityIdsList()), detail.getMessage());
            case KIND_TIMEOUT:
                return mutating
                        ? new BackendError.Unresolved(
                                operation, BackendError.Unresolved.Cause.TIMEOUT, detail.getMessage(), failure)
                        : new BackendError.Timeout(detail.getMessage());
            case KIND_CANCELLED:
                // Definite even for a mutation: the sidecar reports it only from the context of the call, which a
                // mutating handler uses to open its session, before any session method that applies a change
                // (those take no context). A cancellation that never came from the backend is the untyped case.
                return new BackendError.Cancelled(detail.getMessage());
            case KIND_OBSERVATION_LOST:
                return new BackendError.ObservationLost(
                        detail.getRequestedSequence(), detail.getOldestRetainedSequence());
            case KIND_CLOSED:
                return new BackendError.Closed(detail.getMessage());
            case KIND_NOT_FOUND:
                return new BackendError.NotFound(detail.getMessage());
            case KIND_ALREADY_EXISTS:
                return new BackendError.AlreadyExists(detail.getMessage());
            case KIND_INVALID_ARGUMENT:
                return new BackendError.InvalidArgument(detail.getMessage());
            case KIND_RESOURCE_EXHAUSTED:
                return new BackendError.ResourceExhausted(detail.getMessage());
            case KIND_UNRESOLVED:
                return mutating
                        ? new BackendError.Unresolved(
                                operation, BackendError.Unresolved.Cause.BACKEND_REPORTED, detail.getMessage(), failure)
                        : new BackendError.TransportFailure(operation + " is not a mutation, so the backend cannot have "
                                + "left its effect unresolved: control protocol violation: " + detail.getMessage(), failure);
            case KIND_INTERNAL:
                return mutating
                        ? new BackendError.Unresolved(
                                operation, BackendError.Unresolved.Cause.BACKEND_REPORTED, detail.getMessage(), failure)
                        : new BackendError.TransportFailure(operation + " failed in the backend: " + detail.getMessage(), failure);
            default:
                // KIND_UNSPECIFIED, and any number this side does not know (UNRECOGNIZED): a newer backend, or a
                // protocol violation. Never INTERNAL, never a success; on a mutation the effect is unknown.
                return mutating
                        ? new BackendError.Unresolved(operation, BackendError.Unresolved.Cause.UNRECOGNISED_ERROR_KIND,
                                "error kind " + detail.getKindValue() + ": " + detail.getMessage(), failure)
                        : new BackendError.Unrecognised(detail.getKindValue(), detail.getMessage());
        }
    }

    private static BackendError fromStatus(Status status, String operation, Throwable failure, boolean mutating) {
        switch (status.getCode()) {
            case DEADLINE_EXCEEDED:
                return mutating
                        ? new BackendError.Unresolved(operation, BackendError.Unresolved.Cause.TIMEOUT,
                                operation + " did not complete in time", failure)
                        : new BackendError.Timeout(operation + " did not complete in time");
            case CANCELLED:
                // Untyped, it is a cancellation of a read only if this thread was asked to stop. Otherwise the
                // backend or the connection went away, and that is an infrastructure failure. A mutation that
                // was cancelled this way may already have been sent and applied (an interrupt or a client
                // cancel does not unsend it), so it is never a definite cancellation: its effect is unknown.
                if (!mutating && Thread.currentThread().isInterrupted()) {
                    return new BackendError.Cancelled(operation + " was cancelled");
                }
                return infrastructure(operation, operation + " was cancelled by the connection or the backend", failure, mutating);
            case UNIMPLEMENTED:
                // Nothing was applied: the backend does not speak this protocol.
                return new BackendError.TransportFailure(
                        operation + " is not implemented by the backend, which does not speak this control protocol", failure);
            case NOT_FOUND:
                return new BackendError.NotFound(operation + " failed: " + status.getCode() + describe(status));
            case ALREADY_EXISTS:
                return new BackendError.AlreadyExists(operation + " failed: " + status.getCode() + describe(status));
            case INVALID_ARGUMENT:
                return new BackendError.InvalidArgument(operation + " failed: " + status.getCode() + describe(status));
            case RESOURCE_EXHAUSTED:
                return new BackendError.ResourceExhausted(operation + " failed: " + status.getCode() + describe(status));
            default:
                return infrastructure(operation, operation + " failed: " + status.getCode() + describe(status), failure, mutating);
        }
    }

    /** A failure of the connection or the backend: a transport failure, and unresolved when the call may have had an effect. */
    private static BackendError infrastructure(String operation, String what, Throwable failure, boolean mutating) {
        return mutating
                ? new BackendError.Unresolved(operation, BackendError.Unresolved.Cause.TRANSPORT, what, failure)
                : new BackendError.TransportFailure(what, failure);
    }

    private static String describe(Status status) {
        return status.getDescription() == null ? "" : " (" + status.getDescription() + ")";
    }
}
