// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.grpc.internal;

import static org.assertj.core.api.Assertions.assertThat;

import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.wire.ControlProto;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;

/**
 * The failures on the wire (ADR-0010) and the rule that no kind is lost on the way: every
 * {@link BackendError} kind a host can send is mapped explicitly, none of them to INTERNAL by default,
 * and an error kind this side does not know is a typed failure, never INTERNAL and never a success.
 */
class ControlErrorsTest {

    /** One sample of every kind; a kind without a sample fails {@link #everyPermittedKindHasASampleHere}. */
    private static Map<Class<? extends BackendError>, BackendError> samples() {
        Map<Class<? extends BackendError>, BackendError> samples = new LinkedHashMap<>();
        for (BackendError e : new BackendError[] {
            new BackendError.CapabilityMissing(Set.of(new CapabilityId("a.b")), "needs a.b"),
            new BackendError.Timeout("slow"),
            new BackendError.Cancelled("stopped"),
            new BackendError.TransportFailure("down", null),
            new BackendError.ObservationLost(5, 40),
            new BackendError.Closed("session ended"),
            new BackendError.NotFound("no rule r"),
            new BackendError.AlreadyExists("rule r is armed"),
            new BackendError.InvalidArgument("bad id"),
            new BackendError.ResourceExhausted("too many sessions"),
            new BackendError.Unresolved("arming rule r", BackendError.Unresolved.Cause.TIMEOUT, "lost track", null),
            new BackendError.Unrecognised(99, "newer"),
        }) {
            samples.put(e.getClass(), e);
        }
        return samples;
    }

    private static ControlProto.ControlError detailOf(StatusRuntimeException sent) {
        return Status.trailersFromThrowable(sent).get(ControlErrors.ERROR_KEY);
    }

    @Test
    void everyPermittedKindHasASampleHere() {
        Set<Class<?>> sampled = new java.util.HashSet<>(samples().keySet());
        assertThat(sampled)
                .as("a new BackendError kind needs a wire mapping in ControlErrors.toStatus and .typed, and a sample here")
                .containsExactlyInAnyOrderElementsOf(Arrays.asList(BackendError.class.getPermittedSubclasses()));
    }

    @Test
    void everyKindIsMappedExplicitlyNoneFallsThroughToInternal() {
        // A transport failure is what the sender reports for its own internal failure, and an unrecognised
        // kind cannot be forwarded as a kind this side does not know; both are INTERNAL on purpose.
        Set<Class<?>> internalOnPurpose = Set.of(BackendError.TransportFailure.class, BackendError.Unrecognised.class);

        samples().forEach((type, error) -> {
            ControlProto.ControlError.Kind kind = detailOf(ControlErrors.toStatus(error)).getKind();
            if (internalOnPurpose.contains(type)) {
                assertThat(kind).as(type.getSimpleName()).isEqualTo(ControlProto.ControlError.Kind.KIND_INTERNAL);
            } else {
                assertThat(kind).as(type.getSimpleName() + " has its own wire kind")
                        .isNotIn(ControlProto.ControlError.Kind.KIND_INTERNAL, ControlProto.ControlError.Kind.KIND_UNSPECIFIED);
            }
        });
    }

    @Test
    void everyWireKindALocalKindMapsToIsDistinct() {
        Map<ControlProto.ControlError.Kind, Class<?>> seen = new LinkedHashMap<>();
        samples().forEach((type, error) -> {
            if (type == BackendError.TransportFailure.class || type == BackendError.Unrecognised.class) {
                return;
            }
            ControlProto.ControlError.Kind kind = detailOf(ControlErrors.toStatus(error)).getKind();
            assertThat(seen.put(kind, type)).as("%s and another kind share %s", type.getSimpleName(), kind).isNull();
        });
    }

    @Test
    void anErrorTheSenderMarkedWithAKindComesBackAsThatKindWithItsDetails() {
        samples().forEach((type, error) -> {
            if (type == BackendError.TransportFailure.class
                    || type == BackendError.Unrecognised.class
                    || type == BackendError.Unresolved.class) {
                return; // an unresolved effect is a property of a mutating call: see below
            }
            BackendError received = ControlErrors.toBackendError(ControlErrors.toStatus(error), "an operation");

            assertThat(received).as(type.getSimpleName()).isInstanceOf(type);
            assertThat(received.getMessage()).as(type.getSimpleName()).contains(error.getMessage());
        });
        BackendError lost = ControlErrors.toBackendError(
                ControlErrors.toStatus(new BackendError.ObservationLost(5, 40)), "observing");
        assertThat(lost).isInstanceOfSatisfying(BackendError.ObservationLost.class, e -> {
            assertThat(e.requested()).isEqualTo(5);
            assertThat(e.oldestRetained()).isEqualTo(40);
        });
    }

    @Test
    void anUnresolvedEffectIsAPropertyOfAMutatingCallAndAReadNeverIsUnresolved() {
        StatusRuntimeException sent = ControlErrors.toStatus(samples().get(BackendError.Unresolved.class));

        BackendError mutation = ControlErrors.toMutationError(sent, "arming rule r");
        assertThat(mutation).isInstanceOfSatisfying(BackendError.Unresolved.class, e -> {
            assertThat(e.unresolvedCause()).isEqualTo(BackendError.Unresolved.Cause.BACKEND_REPORTED);
            assertThat(e.operation()).isEqualTo("arming rule r");
            assertThat(e.getMessage()).contains("lost track");
        });
        assertThat(ControlErrors.toBackendError(sent, "preflight"))
                .as("a read has no effect to be unsure about, so a backend that says so broke the protocol")
                .isInstanceOf(BackendError.TransportFailure.class);
    }

    @Test
    void anUnforwardableKindIsSentAsInternalAndNamesItsOwnKindSoItIsNotReadAsADeliberateInternalFailure() {
        StatusRuntimeException sent = ControlErrors.toStatus(new BackendError.Unrecognised(99, "newer"));

        assertThat(detailOf(sent).getKind()).isEqualTo(ControlProto.ControlError.Kind.KIND_INTERNAL);
        assertThat(detailOf(sent).getMessage()).contains("unrecognised", "99");
    }

    private static StatusRuntimeException statusWithKind(int kind, Status status) {
        Metadata trailers = new Metadata();
        trailers.put(
                ControlErrors.ERROR_KEY,
                ControlProto.ControlError.newBuilder().setKindValue(kind).setMessage("from elsewhere").build());
        return status.asRuntimeException(trailers);
    }

    @Test
    void aKindThisSideDoesNotKnowIsUnrecognisedNeverInternalNeverASuccess() {
        BackendError received = ControlErrors.toBackendError(statusWithKind(99, Status.ABORTED), "doing something");

        assertThat(received).isInstanceOfSatisfying(BackendError.Unrecognised.class, e -> {
            assertThat(e.wireKind()).isEqualTo(99);
            assertThat(e.getMessage()).contains("from elsewhere");
        });
    }

    @Test
    void anUnspecifiedKindIsAProtocolViolationReadAsUnrecognisedNotAsInternal() {
        BackendError received = ControlErrors.toBackendError(
                statusWithKind(ControlProto.ControlError.Kind.KIND_UNSPECIFIED_VALUE, Status.INTERNAL), "doing something");

        assertThat(received).isInstanceOfSatisfying(BackendError.Unrecognised.class, e -> assertThat(e.wireKind()).isZero());
    }

    @Test
    void anExplicitInternalKindIsStillATransportFailure() {
        BackendError received = ControlErrors.toBackendError(
                statusWithKind(ControlProto.ControlError.Kind.KIND_INTERNAL_VALUE, Status.INTERNAL), "doing something");

        assertThat(received).isInstanceOf(BackendError.TransportFailure.class);
    }

    @Test
    void aBareStatusOfARefusalCodeIsItsKind() {
        assertThat(ControlErrors.toBackendError(Status.NOT_FOUND.asRuntimeException(), "op")).isInstanceOf(BackendError.NotFound.class);
        assertThat(ControlErrors.toBackendError(Status.ALREADY_EXISTS.asRuntimeException(), "op"))
                .isInstanceOf(BackendError.AlreadyExists.class);
        assertThat(ControlErrors.toBackendError(Status.INVALID_ARGUMENT.asRuntimeException(), "op"))
                .isInstanceOf(BackendError.InvalidArgument.class);
        assertThat(ControlErrors.toBackendError(Status.RESOURCE_EXHAUSTED.asRuntimeException(), "op"))
                .isInstanceOf(BackendError.ResourceExhausted.class);
    }

    // --- a mutating call whose request may have been sent ---

    private static BackendError.Unresolved.Cause causeOfMutation(StatusRuntimeException failure) {
        BackendError error = ControlErrors.toMutationError(failure, "executing mutation create-topic");
        assertThat(error).isInstanceOf(BackendError.Unresolved.class);
        return ((BackendError.Unresolved) error).unresolvedCause();
    }

    @Test
    void aMutationThatMayHaveBeenSentAndCannotBeAnsweredIsUnresolvedWithItsCause() {
        assertThat(causeOfMutation(Status.DEADLINE_EXCEEDED.asRuntimeException())).isEqualTo(BackendError.Unresolved.Cause.TIMEOUT);
        assertThat(causeOfMutation(ControlErrors.toStatus(new BackendError.Timeout("slow"))))
                .isEqualTo(BackendError.Unresolved.Cause.TIMEOUT);
        assertThat(causeOfMutation(Status.UNAVAILABLE.asRuntimeException())).isEqualTo(BackendError.Unresolved.Cause.TRANSPORT);
        assertThat(causeOfMutation(ControlErrors.toStatus(new BackendError.TransportFailure("it broke", null))))
                .isEqualTo(BackendError.Unresolved.Cause.BACKEND_REPORTED);
        assertThat(causeOfMutation(statusWithKind(99, Status.ABORTED)))
                .isEqualTo(BackendError.Unresolved.Cause.UNRECOGNISED_ERROR_KIND);
    }

    @Test
    void anUntypedCancellationOfAMutationIsUnresolvedEvenWhenTheThreadWasInterruptedBecauseTheRequestMayHaveBeenSent() {
        Thread.currentThread().interrupt();
        try {
            BackendError error = ControlErrors.toMutationError(
                    Status.CANCELLED.asRuntimeException(), "executing mutation create-topic");

            assertThat(error).isInstanceOfSatisfying(BackendError.Unresolved.class,
                    e -> assertThat(e.unresolvedCause()).isEqualTo(BackendError.Unresolved.Cause.TRANSPORT));
        } finally {
            Thread.interrupted(); // leave no flag behind
        }
    }

    @Test
    void aCancellationTheBackendReportedKeepsItsKindOnAMutationBecauseTheSidecarOnlyReportsItBeforeApplying() {
        // adapter/control/server.go: KIND_CANCELLED comes from classify(context.Canceled). A mutating handler
        // takes the context only to open its session, then calls session methods that take none (Arm, Disarm,
        // CreateTopic, MoveLeader, AddBroker, ...), so a cancellation it reports happened before anything applied.
        BackendError error = ControlErrors.toMutationError(
                ControlErrors.toStatus(new BackendError.Cancelled("stopped before apply")), "executing mutation create-topic");

        assertThat(error).isInstanceOf(BackendError.Cancelled.class);
    }

    @Test
    void anUntypedCancellationOfAReadIsStillACancellationWhenInterrupted() {
        Thread.currentThread().interrupt();
        try {
            assertThat(ControlErrors.toBackendError(Status.CANCELLED.asRuntimeException(), "observing"))
                    .isInstanceOf(BackendError.Cancelled.class);
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void aDefiniteRefusalOfAMutationKeepsItsKindAndIsNotUnresolved() {
        for (BackendError refusal : new BackendError[] {
            new BackendError.NotFound("x"),
            new BackendError.AlreadyExists("x"),
            new BackendError.InvalidArgument("x"),
            new BackendError.ResourceExhausted("x"),
            new BackendError.CapabilityMissing(Set.of(new CapabilityId("a.b")), "x"),
            new BackendError.Closed("x"),
        }) {
            assertThat(ControlErrors.toMutationError(ControlErrors.toStatus(refusal), "op"))
                    .as(refusal.kind())
                    .isInstanceOf(refusal.getClass());
        }
    }

    @Test
    void aBackendThatDoesNotSpeakTheProtocolIsNotUnresolvedBecauseNothingWasApplied() {
        assertThat(ControlErrors.toMutationError(Status.UNIMPLEMENTED.asRuntimeException(), "op"))
                .isInstanceOf(BackendError.TransportFailure.class);
    }
}
