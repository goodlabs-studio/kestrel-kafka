// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import java.util.Collection;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The failure kinds of the remote API (docs/design/java-remote-mapping.md, section 2.1), and how a call refused before
 * any change reaches the client: a gRPC status carrying a typed {@code ErrorDetail} in the standard status details.
 *
 * <p>Every {@link BackendError} kind is mapped explicitly (a test enumerates the permitted subclasses and fails the build
 * on one that is not); a kind this class does not know is reported as {@code INFRASTRUCTURE} and says so, never as a
 * deliberate error and never as a success.
 */
public final class RemoteErrors {

    private RemoteErrors() {}

    /** A call refused before any change. */
    public static StatusRuntimeException refusal(RemoteProto.ErrorKind kind, String hint) {
        return refusal(RemoteProto.ErrorDetail.newBuilder().setKind(kind).setHint(hint).build());
    }

    public static StatusRuntimeException refusal(RemoteProto.ErrorDetail detail) {
        com.google.rpc.Status status = com.google.rpc.Status.newBuilder()
                .setCode(code(detail.getKind()).value())
                .setMessage(detail.getHint())
                .addDetails(Any.pack(detail))
                .build();
        return StatusProto.toStatusRuntimeException(status);
    }

    public static StatusRuntimeException unsupportedFeatures(Collection<String> missing) {
        return refusal(RemoteProto.ErrorDetail.newBuilder()
                .setKind(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED)
                .setHint("the host does not implement the required feature(s): " + String.join(", ", missing)
                        + "; nothing was changed")
                .addAllMissingCapabilityIds(missing)
                .build());
    }

    /** The host may support these extensions; the caller did not declare that its request requires them. */
    public static StatusRuntimeException undeclaredScenarioFeatures(Collection<String> missing) {
        return refusal(RemoteProto.ErrorDetail.newBuilder()
                .setKind(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED)
                .setHint("the scenario requires undeclared feature(s): " + String.join(", ", missing)
                        + "; nothing was changed")
                .addAllMissingCapabilityIds(missing).build());
    }

    private static io.grpc.Status.Code code(RemoteProto.ErrorKind kind) {
        switch (kind) {
            case ERROR_KIND_UNSUPPORTED:
            case ERROR_KIND_SESSION_ENDED:
            case ERROR_KIND_HOST_RESTARTED:
                return io.grpc.Status.Code.FAILED_PRECONDITION;
            case ERROR_KIND_INVALID_ARGUMENT:
                return io.grpc.Status.Code.INVALID_ARGUMENT;
            case ERROR_KIND_NOT_FOUND:
                return io.grpc.Status.Code.NOT_FOUND;
            case ERROR_KIND_ALREADY_EXISTS:
            case ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST:
                return io.grpc.Status.Code.ALREADY_EXISTS;
            case ERROR_KIND_BUSY:
            case ERROR_KIND_UNRESOLVED_CONFLICT:
                return io.grpc.Status.Code.ABORTED;
            case ERROR_KIND_RESOURCE_EXHAUSTED:
                return io.grpc.Status.Code.RESOURCE_EXHAUSTED;
            case ERROR_KIND_FORBIDDEN:
                return io.grpc.Status.Code.PERMISSION_DENIED;
            case ERROR_KIND_UNAUTHENTICATED:
                return io.grpc.Status.Code.UNAUTHENTICATED;
            case ERROR_KIND_TIMEOUT:
                return io.grpc.Status.Code.DEADLINE_EXCEEDED;
            case ERROR_KIND_CANCELLED:
                return io.grpc.Status.Code.CANCELLED;
            case ERROR_KIND_OBSERVATION_LOST:
                return io.grpc.Status.Code.DATA_LOSS;
            default:
                return io.grpc.Status.Code.INTERNAL;
        }
    }

    /**
     * The remote kind of a backend failure. {@code Unresolved} is an {@code INFRASTRUCTURE} detail with its cause: on a
     * mutation it makes the operation {@code UNRESOLVED}, which the caller decides, not this method.
     */
    public static RemoteProto.ErrorDetail detail(BackendError error) {
        RemoteProto.ErrorDetail.Builder detail = RemoteProto.ErrorDetail.newBuilder().setHint(String.valueOf(error.getMessage()));
        switch (error.kind()) {
            case "capability-missing":
                detail.setKind(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
                ((BackendError.CapabilityMissing) error).missing().forEach(id -> detail.addMissingCapabilityIds(id.value()));
                break;
            case "timeout":
                detail.setKind(RemoteProto.ErrorKind.ERROR_KIND_TIMEOUT);
                break;
            case "cancelled":
                detail.setKind(RemoteProto.ErrorKind.ERROR_KIND_CANCELLED);
                break;
            case "closed":
                detail.setKind(RemoteProto.ErrorKind.ERROR_KIND_SESSION_ENDED);
                break;
            case "observation-lost":
                BackendError.ObservationLost lost = (BackendError.ObservationLost) error;
                detail.setKind(RemoteProto.ErrorKind.ERROR_KIND_OBSERVATION_LOST)
                        .setRequestedCursor(Cursors.of(lost.requested()))
                        .setOldestRetainedCursor(Cursors.of(lost.oldestRetained()));
                break;
            case "not-found":
                detail.setKind(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
                break;
            case "already-exists":
                detail.setKind(RemoteProto.ErrorKind.ERROR_KIND_ALREADY_EXISTS);
                break;
            case "invalid-argument":
                detail.setKind(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
                break;
            case "resource-exhausted":
                detail.setKind(RemoteProto.ErrorKind.ERROR_KIND_RESOURCE_EXHAUSTED);
                break;
            case "transport-failure":
                detail.setKind(RemoteProto.ErrorKind.ERROR_KIND_INFRASTRUCTURE);
                break;
            case "effect-unknown":
            case "unresolved":
                detail.setKind(RemoteProto.ErrorKind.ERROR_KIND_INFRASTRUCTURE)
                        .setUnresolvedCause(unresolvedCause(((BackendError.Unresolved) error).unresolvedCause()));
                break;
            case "unrecognised":
                detail.setKind(RemoteProto.ErrorKind.ERROR_KIND_INFRASTRUCTURE)
                        .setHint("the backend sent an error kind this host does not know: " + error.getMessage());
                break;
            default:
                detail.setKind(RemoteProto.ErrorKind.ERROR_KIND_INFRASTRUCTURE)
                        .setHint("unmapped backend error kind '" + error.kind() + "' (" + error.getClass().getName()
                                + "): " + error.getMessage());
                break;
        }
        return detail.build();
    }

    public static RemoteProto.UnresolvedCause unresolvedCause(BackendError.Unresolved.Cause cause) {
        switch (cause) {
            case TIMEOUT:
                return RemoteProto.UnresolvedCause.UNRESOLVED_CAUSE_TIMEOUT;
            case TRANSPORT:
                return RemoteProto.UnresolvedCause.UNRESOLVED_CAUSE_TRANSPORT;
            case BACKEND_REPORTED:
                return RemoteProto.UnresolvedCause.UNRESOLVED_CAUSE_BACKEND_REPORTED;
            case UNRECOGNISED_ERROR_KIND:
                return RemoteProto.UnresolvedCause.UNRESOLVED_CAUSE_UNRECOGNISED_ERROR_KIND;
            default:
                return RemoteProto.UnresolvedCause.UNRESOLVED_CAUSE_UNSPECIFIED;
        }
    }

    /** A cursor as bytes, for callers outside this package that only need to name one. */
    public static ByteString cursor(long nextSequence) {
        return Cursors.of(nextSequence);
    }
}
