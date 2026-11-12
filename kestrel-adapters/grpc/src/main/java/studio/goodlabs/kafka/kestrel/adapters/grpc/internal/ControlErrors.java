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

    /** The status a backend sends for {@code error}: used by a Java host of the protocol. */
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
        } else {
            detail.setKind(ControlProto.ControlError.Kind.KIND_INTERNAL);
            status = Status.INTERNAL;
        }
        Metadata trailers = new Metadata();
        trailers.put(ERROR_KEY, detail.build());
        return status.withDescription(error.getMessage()).asRuntimeException(trailers);
    }

    /** What the core sees for a failed call: the typed error if the backend sent one, else the status code. */
    public static BackendError toBackendError(Throwable failure, String operation) {
        if (failure instanceof BackendError backendError) {
            return backendError;
        }
        Status status = Status.fromThrowable(failure);
        ControlProto.ControlError detail;
        try {
            Metadata trailers = Status.trailersFromThrowable(failure);
            detail = trailers == null ? null : trailers.get(ERROR_KEY);
            if (detail != null) {
                return typed(detail, operation, failure);
            }
        } catch (RuntimeException e) {
            // A failure whose detail cannot be read is still a failure, and never an exception of
            // some other kind: every caller, unary or streaming, gets a typed error.
            return new BackendError.TransportFailure(
                    operation + " failed (" + status.getCode() + ") and its error detail was malformed: " + e, failure);
        }
        return fromStatus(status, operation, failure);
    }

    private static BackendError typed(ControlProto.ControlError detail, String operation, Throwable failure) {
        switch (detail.getKind()) {
            case KIND_CAPABILITY_MISSING:
                return new BackendError.CapabilityMissing(
                        WireMapper.capabilities(detail.getMissingCapabilityIdsList()), detail.getMessage());
            case KIND_TIMEOUT:
                return new BackendError.Timeout(detail.getMessage());
            case KIND_CANCELLED:
                return new BackendError.Cancelled(detail.getMessage());
            case KIND_OBSERVATION_LOST:
                return new BackendError.ObservationLost(
                        detail.getRequestedSequence(), detail.getOldestRetainedSequence());
            default:
                return new BackendError.TransportFailure(operation + " failed in the backend: " + detail.getMessage(), failure);
        }
    }

    private static BackendError fromStatus(Status status, String operation, Throwable failure) {
        switch (status.getCode()) {
            case DEADLINE_EXCEEDED:
                return new BackendError.Timeout(operation + " did not complete in time");
            case CANCELLED:
                // Untyped, it is a cancellation only if this thread was asked to stop. Otherwise the
                // backend or the connection went away, and that is an infrastructure failure.
                if (Thread.currentThread().isInterrupted()) {
                    return new BackendError.Cancelled(operation + " was cancelled");
                }
                return new BackendError.TransportFailure(
                        operation + " was cancelled by the connection or the backend", failure);
            case UNIMPLEMENTED:
                return new BackendError.TransportFailure(
                        operation + " is not implemented by the backend, which does not speak this control protocol", failure);
            default:
                return new BackendError.TransportFailure(
                        operation + " failed: " + status.getCode() + describe(status), failure);
        }
    }

    private static String describe(Status status) {
        return status.getDescription() == null ? "" : " (" + status.getDescription() + ")";
    }
}
