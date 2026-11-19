package studio.goodlabs.kafka.kestrel.adapters.grpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.internal.ControlErrors;
import studio.goodlabs.kafka.kestrel.adapters.grpc.internal.WireMapper;
import studio.goodlabs.kafka.kestrel.adapters.grpc.wire.ControlProto;
import studio.goodlabs.kafka.kestrel.adapters.grpc.wire.KestrelControlGrpc;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.backends.inmemory.InMemoryBackend;
import studio.goodlabs.kafka.kestrel.contract.ObservationProbe;
import studio.goodlabs.kafka.kestrel.contract.ObservingBackend;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;

/**
 * What the adapter does with the control protocol itself: version negotiation before anything else,
 * typed failures, a stream that breaks its promises, a connection that is lost, and ports that are
 * not available. The server is sometimes deliberately wrong, since that is what the adapter guards against.
 */
class ProtocolBehaviourTest {

    private static final Duration WAIT = Duration.ofSeconds(10);

    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7));

    private static FaultRule rule(String id) {
        return new FaultRule(
                new RuleId(id),
                RequestSelector.of(KnownKafkaIds.PRODUCE, "t", 0, new Occurrence(1, OccurrenceScope.CLUSTER)),
                RequestPhase.BEFORE_APPLY,
                new RuleAction.Observe());
    }

    // --- version negotiation ---

    /** Records the name of each RPC the server receives, in order. */
    private static final class CallLog implements ServerInterceptor {
        final List<String> calls = new CopyOnWriteArrayList<>();

        @Override
        public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
            calls.add(call.getMethodDescriptor().getBareMethodName());
            return next.startCall(call, headers);
        }
    }

    @Test
    void theVersionIsNegotiatedBeforeAnythingElseHappens() {
        CallLog log = new CallLog();
        HostedBackend host = new HostedBackend(new InMemoryBackend());
        try (HostedFixture fixture = new HostedFixture(host, ServerInterceptors.intercept(host, log))) {
            GrpcClusterBackend backend = fixture.connect();
            backend.start(SPEC).close();

            assertThat(log.calls).startsWith("Negotiate", "GetCapabilities").contains("StartSession", "CloseSession");
            assertThat(backend.protocolVersion()).isEqualTo(1);
            assertThat(backend.backendName()).isEqualTo("hosted-test-backend");
        }
    }

    @Test
    void aBackendWithNoCommonVersionIsRejectedBeforeAScenarioRunsAndNothingElseIsCalled() {
        CallLog log = new CallLog();
        HostedBackend host = new HostedBackend(new InMemoryBackend(), "future-backend", "9.1", 5, 6);
        try (HostedFixture fixture = new HostedFixture(host, ServerInterceptors.intercept(host, log))) {
            assertThatThrownBy(fixture::connect)
                    .isInstanceOf(BackendError.TransportFailure.class)
                    .hasMessageContaining("incompatible control protocol")
                    .hasMessageContaining("1..1")
                    .hasMessageContaining("5..6")
                    .hasMessageContaining("future-backend")
                    .hasMessageContaining("9.1");
            assertThat(log.calls).containsExactly("Negotiate");
        }
    }

    @Test
    void aBackendThatDoesNotKnowNegotiationIsRejectedWithAMeaningfulError() {
        // The default implementation of every method is UNIMPLEMENTED, as an older or foreign server would answer.
        KestrelControlGrpc.KestrelControlImplBase foreign = new KestrelControlGrpc.KestrelControlImplBase() {};
        try (HostedFixture fixture = new HostedFixture(new HostedBackend(new InMemoryBackend()), foreign)) {
            assertThatThrownBy(fixture::connect)
                    .isInstanceOf(BackendError.TransportFailure.class)
                    .hasMessageContaining("does not speak this control protocol");
        }
    }

    @Test
    void aBackendThatChoosesAVersionTheAdapterDoesNotSpeakIsAProtocolViolation() {
        HostedBackend host = new HostedBackend(new InMemoryBackend()) {
            @Override
            public void negotiate(ControlProto.NegotiateRequest request, StreamObserver<ControlProto.NegotiateResponse> out) {
                out.onNext(ControlProto.NegotiateResponse.newBuilder()
                        .setCompatible(true)
                        .setProtocolVersion(7)
                        .setMinSupportedVersion(1)
                        .setMaxSupportedVersion(7)
                        .build());
                out.onCompleted();
            }
        };
        try (HostedFixture fixture = new HostedFixture(host)) {
            assertThatThrownBy(fixture::connect)
                    .isInstanceOf(BackendError.TransportFailure.class)
                    .hasMessageContaining("chose version 7");
        }
    }

    @Test
    void capabilitiesAndCompatibilityStayIndependentOfTheProtocolVersion() {
        try (HostedFixture fixture = new HostedFixture(new ObservingBackend(ObservingBackend.ALL_OBSERVATION, 8, ObservingBackend.Flaw.NONE))) {
            GrpcClusterBackend backend = fixture.connect();

            assertThat(backend.capabilities().supported()).containsExactlyInAnyOrderElementsOf(ObservingBackend.ALL_OBSERVATION);
            // The in-process hosted double reports no Kafka compatibility: the default answer, carried faithfully.
            assertThat(backend.resolveCompatibility(SPEC, Set.of()))
                    .isInstanceOf(studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityResolution.Unsupported.class);
        }
    }

    // --- what the wire cannot carry is never advertised ---

    @Test
    void stateInspectionIsNeverAdvertisedBecauseVersionOneCarriesNoStateQueries() {
        Set<CapabilityId> withState = new java.util.HashSet<>(ObservingBackend.ALL_OBSERVATION);
        withState.add(CoreCapabilities.STATE_INSPECTION);
        try (HostedFixture fixture = new HostedFixture(new ObservingBackend(withState, 8, ObservingBackend.Flaw.NONE))) {
            GrpcClusterBackend backend = fixture.connect();

            assertThat(backend.capabilities().supports(CoreCapabilities.STATE_INSPECTION)).isFalse();
            assertThat(backend.preflight(SPEC, Set.of(new CapabilityRequirement(CoreCapabilities.STATE_INSPECTION))))
                    .isInstanceOfSatisfying(PreflightResult.Unsupported.class, unsupported -> {
                        assertThat(unsupported.missing()).containsExactly(CoreCapabilities.STATE_INSPECTION);
                        assertThat(unsupported.reason()).contains("cannot carry");
                    });
            try (ClusterSession session = backend.start(SPEC)) {
                assertThat(session.runtimeCapabilities().supports(CoreCapabilities.STATE_INSPECTION)).isFalse();
                assertThatThrownBy(() -> session.state().snapshot(studio.goodlabs.kafka.kestrel.domain.state.StateRequest.unordered(
                        new StateQuery.PartitionOffsets(Set.of(new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition("t", 0))))))
                        .isInstanceOfSatisfying(BackendError.CapabilityMissing.class, e ->
                                assertThat(e.missing()).containsExactly(CoreCapabilities.STATE_INSPECTION));
            }
        }
    }

    @Test
    void aMissingObservationCapabilityIsRejectedWhenSubscribingNotLaterOnTheStream() {
        try (HostedFixture fixture = new HostedFixture(new InMemoryBackend());
                ClusterSession session = fixture.connect().start(SPEC)) {
            assertThatThrownBy(() -> session.observations().events(ReplayPosition.live()))
                    .isInstanceOfSatisfying(BackendError.CapabilityMissing.class, e ->
                            assertThat(e.missing()).containsExactly(CoreCapabilities.OBSERVATION));
        }
    }

    // --- typed failures ---

    /** A backend whose session fails every call with the given error. */
    private static ClusterBackend failingWith(java.util.function.Supplier<RuntimeException> failure) {
        return new ClusterBackend() {
            @Override
            public studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities capabilities() {
                return studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities.of(
                        CoreCapabilities.FAULT_ARMING, CoreCapabilities.CLUSTER_MUTATION);
            }

            @Override
            public PreflightResult preflight(ClusterSpecification spec, Set<CapabilityRequirement> required) {
                throw failure.get();
            }

            @Override
            public ClusterSession start(ClusterSpecification spec) {
                ClusterSession healthy = new InMemoryBackend().start(spec);
                return new ClusterSession() {
                    @Override
                    public studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSessionId id() {
                        return healthy.id();
                    }

                    @Override
                    public studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints bootstrapEndpoints() {
                        return healthy.bootstrapEndpoints();
                    }

                    @Override
                    public studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities runtimeCapabilities() {
                        return capabilities();
                    }

                    @Override
                    public studio.goodlabs.kafka.kestrel.application.port.out.FaultInjectionPort faults() {
                        return new studio.goodlabs.kafka.kestrel.application.port.out.FaultInjectionPort() {
                            @Override
                            public studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule arm(FaultRule rule) {
                                throw failure.get();
                            }

                            @Override
                            public void disarm(RuleId id) {
                                throw failure.get();
                            }
                        };
                    }

                    @Override
                    public studio.goodlabs.kafka.kestrel.application.port.out.ClusterMutationPort mutations() {
                        return mutation -> {
                            throw failure.get();
                        };
                    }

                    @Override
                    public studio.goodlabs.kafka.kestrel.application.port.out.ClusterObservationPort observations() {
                        return healthy.observations();
                    }

                    @Override
                    public studio.goodlabs.kafka.kestrel.application.port.out.StateInspectionPort state() {
                        return healthy.state();
                    }

                    @Override
                    public void close() {
                        healthy.close();
                    }
                };
            }
        };
    }

    private static void assertEveryOperationFailsAs(RuntimeException failure, Consumer<Throwable> check) {
        assertOperationsFailAs(failure, check, check);
    }

    /**
     * A read (preflight) and a mutating call (arm, disarm, execute) can fail differently: a mutating call
     * whose effect is not known is {@code Unresolved} (#160), a read has no effect to be unsure about.
     */
    private static void assertOperationsFailAs(
            RuntimeException failure, Consumer<Throwable> readCheck, Consumer<Throwable> mutationCheck) {
        try (HostedFixture fixture = new HostedFixture(failingWith(() -> failure))) {
            GrpcClusterBackend backend = fixture.connect();
            ClusterSession session = backend.start(SPEC);
            try {
                assertThatThrownBy(() -> backend.preflight(SPEC, Set.of())).satisfies(readCheck);
                assertThatThrownBy(() -> session.faults().arm(rule("r"))).satisfies(mutationCheck);
                assertThatThrownBy(() -> session.faults().disarm(new RuleId("r"))).satisfies(mutationCheck);
                assertThatThrownBy(() -> session.mutations()
                                .execute(new ClusterMutation.MoveLeader(new TopicPartition("t", 0), new BrokerId(0))))
                        .satisfies(mutationCheck);
            } finally {
                session.close();
            }
        }
    }

    @Test
    void aMissingCapabilityKeepsItsKindItsIdsAndItsMessage() {
        Set<CapabilityId> missing = Set.of(new CapabilityId("a.b"), new CapabilityId("c.d"));
        assertEveryOperationFailsAs(new BackendError.CapabilityMissing(missing, "needs a.b and c.d"), thrown ->
                assertThat(thrown).isInstanceOfSatisfying(BackendError.CapabilityMissing.class, e -> {
                    assertThat(e.missing()).isEqualTo(missing);
                    assertThat(e.getMessage()).isEqualTo("needs a.b and c.d");
                }));
    }

    @Test
    void aTimeoutStaysATimeoutOnAReadAndIsUnresolvedOnAMutationAndACancellationStaysACancellation() {
        assertOperationsFailAs(
                new BackendError.Timeout("slow"),
                thrown -> assertThat(thrown).isInstanceOf(BackendError.Timeout.class).hasMessage("slow"),
                thrown -> assertThat(thrown).isInstanceOfSatisfying(BackendError.Unresolved.class, e -> {
                    assertThat(e.unresolvedCause()).isEqualTo(BackendError.Unresolved.Cause.TIMEOUT);
                    assertThat(e.getMessage()).contains("slow");
                }));
        assertEveryOperationFailsAs(new BackendError.Cancelled("stopped"), thrown ->
                assertThat(thrown).isInstanceOf(BackendError.Cancelled.class).hasMessage("stopped"));
    }

    @Test
    void aLostObservationKeepsItsSequences() {
        assertEveryOperationFailsAs(new BackendError.ObservationLost(5, 40), thrown ->
                assertThat(thrown).isInstanceOfSatisfying(BackendError.ObservationLost.class, e -> {
                    assertThat(e.requested()).isEqualTo(5);
                    assertThat(e.oldestRetained()).isEqualTo(40);
                }));
    }

    @Test
    void anyOtherBackendFailureIsATransportFailureOnAReadAndUnresolvedOnAMutationNeverUnsupportedOrAPass() {
        assertOperationsFailAs(
                new IllegalStateException("boom"),
                thrown -> assertThat(thrown).isInstanceOf(BackendError.TransportFailure.class).hasMessageContaining("boom"),
                thrown -> assertThat(thrown).isInstanceOfSatisfying(BackendError.Unresolved.class, e -> {
                    assertThat(e.unresolvedCause()).isEqualTo(BackendError.Unresolved.Cause.BACKEND_REPORTED);
                    assertThat(e.getMessage()).contains("boom");
                }));
    }

    // --- the typed kinds (#160): a backend's refusal keeps its kind across the wire and is never a TransportFailure ---

    @Test
    void aRefusalKeepsItsKindOnEveryOperationAndIsNeverATransportFailure() {
        assertEveryOperationFailsAs(new BackendError.NotFound("no rule r"), thrown ->
                assertThat(thrown).isInstanceOf(BackendError.NotFound.class).hasMessage("no rule r"));
        assertEveryOperationFailsAs(new BackendError.AlreadyExists("rule r is armed"), thrown ->
                assertThat(thrown).isInstanceOf(BackendError.AlreadyExists.class).hasMessage("rule r is armed"));
        assertEveryOperationFailsAs(new BackendError.InvalidArgument("bad id"), thrown ->
                assertThat(thrown).isInstanceOf(BackendError.InvalidArgument.class).hasMessage("bad id"));
        assertEveryOperationFailsAs(new BackendError.ResourceExhausted("too many"), thrown ->
                assertThat(thrown).isInstanceOf(BackendError.ResourceExhausted.class).hasMessage("too many"));
        assertEveryOperationFailsAs(new BackendError.Closed("session ended"), thrown ->
                assertThat(thrown).isInstanceOf(BackendError.Closed.class).hasMessage("session ended"));
    }

    @Test
    void aBackendThatSaysItDoesNotKnowTheEffectIsUnresolvedOnAMutation() {
        assertOperationsFailAs(
                new BackendError.Unresolved("arming", BackendError.Unresolved.Cause.TIMEOUT, "lost track", null),
                thrown -> assertThat(thrown).isInstanceOf(BackendError.TransportFailure.class),
                thrown -> assertThat(thrown).isInstanceOfSatisfying(BackendError.Unresolved.class, e -> {
                    assertThat(e.unresolvedCause()).isEqualTo(BackendError.Unresolved.Cause.BACKEND_REPORTED);
                    assertThat(e.getMessage()).contains("lost track");
                }));
    }

    @Test
    void aBareStatusOfARefusalCodeIsReadAsItsKindNotAsATransportFailure() {
        HostedBackend host = new HostedBackend(new InMemoryBackend()) {
            @Override
            public void armRule(ControlProto.ArmRuleRequest request, StreamObserver<ControlProto.ArmRuleResponse> out) {
                out.onError(Status.ALREADY_EXISTS.withDescription("bare").asRuntimeException());
            }

            @Override
            public void disarmRule(ControlProto.DisarmRuleRequest request, StreamObserver<ControlProto.DisarmRuleResponse> out) {
                out.onError(Status.NOT_FOUND.withDescription("bare").asRuntimeException());
            }
        };
        try (HostedFixture fixture = new HostedFixture(host); ClusterSession session = fixture.connect().start(SPEC)) {
            assertThatThrownBy(() -> session.faults().arm(rule("r"))).isInstanceOf(BackendError.AlreadyExists.class);
            assertThatThrownBy(() -> session.faults().disarm(new RuleId("r"))).isInstanceOf(BackendError.NotFound.class);
        }
    }

    @Test
    void anErrorKindANewerBackendSendsIsAnUnrecognisedFailureNeverInternalNorAPass() {
        HostedBackend host = new HostedBackend(new InMemoryBackend()) {
            private io.grpc.StatusRuntimeException newer() {
                ControlProto.ControlError detail = ControlProto.ControlError.newBuilder()
                        .setKindValue(99).setMessage("a kind from the future").build();
                io.grpc.Metadata trailers = new io.grpc.Metadata();
                trailers.put(ControlErrors.ERROR_KEY, detail);
                return Status.ABORTED.withDescription("future").asRuntimeException(trailers);
            }

            @Override
            public void armRule(ControlProto.ArmRuleRequest request, StreamObserver<ControlProto.ArmRuleResponse> out) {
                out.onError(newer());
            }

            @Override
            public void executeMutation(
                    ControlProto.ExecuteMutationRequest request, StreamObserver<ControlProto.ExecuteMutationResponse> out) {
                out.onError(newer());
            }

            @Override
            public void preflight(ControlProto.PreflightRequest request, StreamObserver<ControlProto.PreflightResponse> out) {
                out.onError(newer());
            }
        };
        try (HostedFixture fixture = new HostedFixture(host); ClusterSession session = fixture.connect().start(SPEC)) {
            assertThatThrownBy(() -> fixture.connect().preflight(SPEC, Set.of())).isInstanceOfSatisfying(
                    BackendError.Unrecognised.class, e -> assertThat(e.wireKind()).isEqualTo(99));
            // The effect of a mutation that failed in a way this side cannot read is unknown, never "did not happen".
            assertThatThrownBy(() -> session.faults().arm(rule("r"))).isInstanceOfSatisfying(
                    BackendError.Unresolved.class, e ->
                            assertThat(e.unresolvedCause()).isEqualTo(BackendError.Unresolved.Cause.UNRECOGNISED_ERROR_KIND));
            assertThatThrownBy(() -> session.mutations().execute(ClusterMutation.AddBroker.next())).isInstanceOfSatisfying(
                    BackendError.Unresolved.class, e ->
                            assertThat(e.unresolvedCause()).isEqualTo(BackendError.Unresolved.Cause.UNRECOGNISED_ERROR_KIND));
        }
    }

    @Test
    void aStatusWithNoTypedDetailIsReadFromItsCodeAndNeverBecomesUnsupported() {
        HostedBackend host = new HostedBackend(new InMemoryBackend()) {
            @Override
            public void armRule(ControlProto.ArmRuleRequest request, StreamObserver<ControlProto.ArmRuleResponse> out) {
                out.onError(Status.DEADLINE_EXCEEDED.withDescription("server side").asRuntimeException());
            }

            @Override
            public void disarmRule(ControlProto.DisarmRuleRequest request, StreamObserver<ControlProto.DisarmRuleResponse> out) {
                out.onError(Status.FAILED_PRECONDITION.withDescription("looks like a capability, but is untyped").asRuntimeException());
            }
        };
        try (HostedFixture fixture = new HostedFixture(host); ClusterSession session = fixture.connect().start(SPEC)) {
            assertThatThrownBy(() -> session.faults().arm(rule("r"))).isInstanceOfSatisfying(
                    BackendError.Unresolved.class,
                    e -> assertThat(e.unresolvedCause()).isEqualTo(BackendError.Unresolved.Cause.TIMEOUT));
            assertThatThrownBy(() -> session.faults().disarm(new RuleId("r"))).isInstanceOfSatisfying(
                    BackendError.Unresolved.class,
                    e -> assertThat(e.unresolvedCause()).isEqualTo(BackendError.Unresolved.Cause.TRANSPORT));
        }
    }

    @Test
    void aBackendThatDoesNotAnswerInTimeIsUnresolvedForAMutationNotAHang() throws InterruptedException {
        CountDownLatch release = new CountDownLatch(1);
        HostedBackend host = new HostedBackend(new InMemoryBackend()) {
            @Override
            public void armRule(ControlProto.ArmRuleRequest request, StreamObserver<ControlProto.ArmRuleResponse> out) {
                try {
                    release.await(WAIT.toMillis(), TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                super.armRule(request, out);
            }
        };
        try (HostedFixture fixture = new HostedFixture(host)) {
            GrpcClusterBackend backend = GrpcClusterBackend.connect(
                    fixture.channel, GrpcBackendOptions.defaults().withCallTimeout(Duration.ofMillis(200)));
            try (ClusterSession session = backend.start(SPEC)) {
                assertThatThrownBy(() -> session.faults().arm(rule("r"))).isInstanceOfSatisfying(
                        BackendError.Unresolved.class,
                        e -> assertThat(e.unresolvedCause()).isEqualTo(BackendError.Unresolved.Cause.TIMEOUT));
            } finally {
                release.countDown();
            }
        }
    }

    // --- connection loss and close ---

    @Test
    void aLostConnectionLeavesAMutationUnresolvedAndClosingAfterwardsIsStillIdempotent() {
        HostedFixture fixture = new HostedFixture(new InMemoryBackend());
        GrpcClusterBackend backend = fixture.connect();
        ClusterSession session = backend.start(SPEC);

        fixture.server.shutdownNow();

        assertThatThrownBy(() -> session.faults().arm(rule("r"))).isInstanceOfSatisfying(
                BackendError.Unresolved.class,
                e -> assertThat(e.unresolvedCause()).isEqualTo(BackendError.Unresolved.Cause.TRANSPORT));
        assertThatThrownBy(session::close).isInstanceOf(BackendError.TransportFailure.class);
        assertThatThrownBy(session::close)
                .as("a close the backend never confirmed is retried and reported again, not forgotten")
                .isInstanceOf(BackendError.TransportFailure.class);
        fixture.close();
    }

    @Test
    void aCloseThatFailedCanBeRetriedAndOnceConfirmedLaterClosesDoNothing() {
        AtomicInteger closes = new AtomicInteger();
        HostedBackend host = new HostedBackend(new InMemoryBackend()) {
            @Override
            public void closeSession(
                    ControlProto.CloseSessionRequest request, StreamObserver<ControlProto.CloseSessionResponse> out) {
                if (closes.incrementAndGet() == 1) {
                    out.onError(Status.UNAVAILABLE.withDescription("first attempt lost").asRuntimeException());
                    return;
                }
                super.closeSession(request, out);
            }
        };
        try (HostedFixture fixture = new HostedFixture(host)) {
            ClusterSession session = fixture.connect().start(SPEC);

            assertThatThrownBy(session::close).isInstanceOf(BackendError.TransportFailure.class);
            assertThat(host.openSessions()).as("nothing was released yet").isEqualTo(1);

            session.close();
            assertThat(host.openSessions()).isZero();

            session.close();
            assertThat(closes).as("once confirmed, closing again does not reach the backend").hasValue(2);
        }
    }

    @Test
    void aSessionThatFailedToReleaseIsKeptByTheServerSoACloseRetryReallyReleasesIt() {
        AtomicInteger attempts = new AtomicInteger();
        AtomicInteger released = new AtomicInteger();
        ClusterBackend flaky = new ClusterBackend() {
            private final ClusterBackend inner = new InMemoryBackend();

            @Override
            public studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities capabilities() {
                return inner.capabilities();
            }

            @Override
            public PreflightResult preflight(ClusterSpecification spec, Set<CapabilityRequirement> required) {
                return inner.preflight(spec, required);
            }

            @Override
            public ClusterSession start(ClusterSpecification spec) {
                ClusterSession healthy = inner.start(spec);
                return (ClusterSession) java.lang.reflect.Proxy.newProxyInstance(
                        ClusterSession.class.getClassLoader(), new Class<?>[] {ClusterSession.class}, (proxy, method, args) -> {
                            if (method.getName().equals("close")) {
                                if (attempts.incrementAndGet() == 1) {
                                    throw new BackendError.TransportFailure("release failed", null);
                                }
                                released.incrementAndGet();
                            }
                            try {
                                return method.invoke(healthy, args);
                            } catch (java.lang.reflect.InvocationTargetException e) {
                                throw e.getCause();
                            }
                        });
            }
        };
        HostedBackend host = new HostedBackend(flaky);
        try (HostedFixture fixture = new HostedFixture(host)) {
            KestrelControlGrpc.KestrelControlBlockingStub stub = KestrelControlGrpc.newBlockingStub(fixture.channel);
            ControlProto.StartSessionRequest start = ControlProto.StartSessionRequest.newBuilder()
                    .setSessionId("s")
                    .setSpec(WireMapper.toWire(SPEC))
                    .build();
            ControlProto.CloseSessionRequest close =
                    ControlProto.CloseSessionRequest.newBuilder().setSessionId("s").build();
            stub.startSession(start);

            assertThatThrownBy(() -> stub.closeSession(close)).isInstanceOf(io.grpc.StatusRuntimeException.class);
            assertThat(host.openSessions()).as("a session that was not released is still held").isEqualTo(1);
            assertThatThrownBy(() -> stub.startSession(start))
                    .as("and its id stays abandoned")
                    .isInstanceOfSatisfying(io.grpc.StatusRuntimeException.class,
                            e -> assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.ABORTED));

            stub.closeSession(close);

            assertThat(attempts).as("the retry reached the cleanup").hasValue(2);
            assertThat(released).hasValue(1);
            assertThat(host.openSessions()).isZero();
        }
    }

    // --- who owns a session while its start is uncertain ---

    private static final StreamObserver<ControlProto.StartSessionResponse> DISCARD = new StreamObserver<>() {
        @Override
        public void onNext(ControlProto.StartSessionResponse value) {}

        @Override
        public void onError(Throwable t) {}

        @Override
        public void onCompleted() {}
    };

    private static GrpcClusterBackend connectWithShortStart(HostedFixture fixture) {
        return GrpcClusterBackend.connect(
                fixture.channel, GrpcBackendOptions.defaults().withStartTimeout(Duration.ofMillis(300)));
    }

    @Test
    void aClusterWhoseStartResponseNeverArrivedIsStillReleased() {
        HostedBackend host = new HostedBackend(new InMemoryBackend()) {
            @Override
            public void startSession(
                    ControlProto.StartSessionRequest request, StreamObserver<ControlProto.StartSessionResponse> out) {
                super.startSession(request, DISCARD); // provisioned, and nobody is ever told
            }
        };
        try (HostedFixture fixture = new HostedFixture(host)) {
            assertThatThrownBy(() -> connectWithShortStart(fixture).start(SPEC)).isInstanceOf(BackendError.Timeout.class);

            assertThat(host.sessionsEverProvisioned()).as("the backend did provision it").isEqualTo(1);
            assertThat(host.openSessions()).as("and the client released it by the id it chose").isZero();
        }
    }

    @Test
    void aClusterWhoseStartResponseWasLostOnTheWireIsStillReleased() {
        HostedBackend host = new HostedBackend(new InMemoryBackend()) {
            @Override
            public void startSession(
                    ControlProto.StartSessionRequest request, StreamObserver<ControlProto.StartSessionResponse> out) {
                super.startSession(request, DISCARD);
                out.onError(Status.UNAVAILABLE.withDescription("connection dropped").asRuntimeException());
            }
        };
        try (HostedFixture fixture = new HostedFixture(host)) {
            assertThatThrownBy(() -> fixture.connect().start(SPEC)).isInstanceOf(BackendError.TransportFailure.class);

            assertThat(host.sessionsEverProvisioned()).isEqualTo(1);
            assertThat(host.openSessions()).isZero();
        }
    }

    @Test
    void aStartResponseNamingAnotherSessionIsAViolationAndTheClusterIsStillReleased() {
        HostedBackend host = new HostedBackend(new InMemoryBackend()) {
            @Override
            public void startSession(
                    ControlProto.StartSessionRequest request, StreamObserver<ControlProto.StartSessionResponse> out) {
                super.startSession(request, new StreamObserver<>() {
                    @Override
                    public void onNext(ControlProto.StartSessionResponse value) {
                        out.onNext(value.toBuilder().setSessionId("someone-else").build());
                    }

                    @Override
                    public void onError(Throwable t) {
                        out.onError(t);
                    }

                    @Override
                    public void onCompleted() {
                        out.onCompleted();
                    }
                });
            }
        };
        try (HostedFixture fixture = new HostedFixture(host)) {
            assertThatThrownBy(() -> fixture.connect().start(SPEC))
                    .isInstanceOf(BackendError.TransportFailure.class)
                    .hasMessageContaining("someone-else");

            assertThat(host.openSessions()).isZero();
        }
    }

    @Test
    void aStartThatArrivesAfterItsSessionWasClosedProvisionsNothing() {
        HostedBackend host = new HostedBackend(new InMemoryBackend());
        try (HostedFixture fixture = new HostedFixture(host)) {
            KestrelControlGrpc.KestrelControlBlockingStub stub = KestrelControlGrpc.newBlockingStub(fixture.channel);
            stub.closeSession(ControlProto.CloseSessionRequest.newBuilder().setSessionId("abandoned").build());

            assertThatThrownBy(() -> stub.startSession(ControlProto.StartSessionRequest.newBuilder()
                            .setSessionId("abandoned")
                            .setSpec(WireMapper.toWire(SPEC))
                            .build()))
                    .isInstanceOfSatisfying(io.grpc.StatusRuntimeException.class,
                            e -> assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.ABORTED));

            assertThat(host.sessionsEverProvisioned()).isZero();
            assertThat(host.openSessions()).isZero();
        }
    }

    @Test
    void startingTheSameSessionAgainReturnsItAndProvisionsNothingMore() {
        HostedBackend host = new HostedBackend(new InMemoryBackend());
        try (HostedFixture fixture = new HostedFixture(host)) {
            KestrelControlGrpc.KestrelControlBlockingStub stub = KestrelControlGrpc.newBlockingStub(fixture.channel);
            ControlProto.StartSessionRequest request = ControlProto.StartSessionRequest.newBuilder()
                    .setSessionId("mine")
                    .setSpec(WireMapper.toWire(SPEC))
                    .build();

            ControlProto.StartSessionResponse first = stub.startSession(request);
            ControlProto.StartSessionResponse again = stub.startSession(request);

            assertThat(again).isEqualTo(first);
            assertThat(first.getSessionId()).isEqualTo("mine");
            assertThat(host.sessionsEverProvisioned()).isEqualTo(1);
            assertThatThrownBy(() -> stub.startSession(request.toBuilder()
                            .setSpec(WireMapper.toWire(new ClusterSpecification(
                                    2, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7))))
                            .build()))
                    .isInstanceOfSatisfying(io.grpc.StatusRuntimeException.class,
                            e -> assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.ALREADY_EXISTS));

            stub.closeSession(ControlProto.CloseSessionRequest.newBuilder().setSessionId("mine").build());
            assertThat(host.openSessions()).isZero();
        }
    }

    // --- the typed error travels under the documented key ---

    @Test
    void theTypedErrorIsSentUnderTheDocumentedKeyAndNoOther() {
        io.grpc.Metadata trailers =
                Status.trailersFromThrowable(ControlErrors.toStatus(new BackendError.Timeout("too slow")));

        assertThat(trailers.keys()).containsExactly("kestrel-error-bin");
    }

    @Test
    void aBackendThatSendsTheDocumentedKeyIsUnderstood() {
        // The key is spelled out here, not taken from the adapter: this is what another
        // implementation of the protocol (the Go backend) sends.
        io.grpc.Metadata.Key<byte[]> documented =
                io.grpc.Metadata.Key.of("kestrel-error-bin", io.grpc.Metadata.BINARY_BYTE_MARSHALLER);
        HostedBackend host = new HostedBackend(new InMemoryBackend()) {
            @Override
            public void armRule(ControlProto.ArmRuleRequest request, StreamObserver<ControlProto.ArmRuleResponse> out) {
                io.grpc.Metadata trailers = new io.grpc.Metadata();
                trailers.put(documented, ControlProto.ControlError.newBuilder()
                        .setKind(ControlProto.ControlError.Kind.KIND_CAPABILITY_MISSING)
                        .addMissingCapabilityIds("fault.arming")
                        .setMessage("not armed")
                        .build()
                        .toByteArray());
                out.onError(Status.FAILED_PRECONDITION.asRuntimeException(trailers));
            }
        };
        try (HostedFixture fixture = new HostedFixture(host); ClusterSession session = fixture.connect().start(SPEC)) {
            assertThatThrownBy(() -> session.faults().arm(rule("r")))
                    .isInstanceOfSatisfying(BackendError.CapabilityMissing.class, e -> {
                        assertThat(e.missing()).extracting(CapabilityId::value).containsExactly("fault.arming");
                        assertThat(e).hasMessageContaining("not armed");
                    });
        }
    }

    @Test
    void malformedErrorMetadataOnAMutatingCallIsUnresolvedNotSomeOtherException() {
        HostedBackend host = new HostedBackend(new InMemoryBackend()) {
            @Override
            public void armRule(ControlProto.ArmRuleRequest request, StreamObserver<ControlProto.ArmRuleResponse> out) {
                io.grpc.Metadata trailers = new io.grpc.Metadata();
                trailers.put(
                        io.grpc.Metadata.Key.of(ControlErrors.ERROR_KEY_NAME, io.grpc.Metadata.BINARY_BYTE_MARSHALLER),
                        new byte[] {(byte) 0xFF, (byte) 0xFF, (byte) 0xFF});
                out.onError(Status.FAILED_PRECONDITION.asRuntimeException(trailers));
            }
        };
        try (HostedFixture fixture = new HostedFixture(host); ClusterSession session = fixture.connect().start(SPEC)) {
            assertThatThrownBy(() -> session.faults().arm(rule("r")))
                    .isInstanceOf(BackendError.Unresolved.class)
                    .hasMessageContaining("malformed");
        }
    }

    @Test
    void closeReachesTheBackendOnceAndLeavesNoSessionBehind() {
        HostedBackend host = new HostedBackend(new InMemoryBackend());
        try (HostedFixture fixture = new HostedFixture(host)) {
            ClusterSession session = fixture.connect().start(SPEC);
            assertThat(host.openSessions()).isEqualTo(1);

            session.close();
            session.close();

            assertThat(host.openSessions()).isZero();
        }
    }

    // --- the observation stream breaks its promises ---

    private static ControlProto.ObserveResponse subscribed(Long next) {
        ControlProto.ObserveResponse.Subscribed.Builder builder = ControlProto.ObserveResponse.Subscribed.newBuilder();
        if (next != null) {
            builder.setNextSequence(next);
        }
        return ControlProto.ObserveResponse.newBuilder().setSubscribed(builder).build();
    }

    private static ControlProto.ObserveResponse event(long sequence) {
        ScenarioEvent armed = new ScenarioEvent.RuleArmed(
                new EventId("e" + sequence), sequence, Instant.EPOCH, new RuleId("r"), Optional.empty());
        return ControlProto.ObserveResponse.newBuilder().setEvent(WireMapper.toWire(armed)).build();
    }

    private static ObservationProbe observeScripted(ReplayPosition position, Consumer<StreamObserver<ControlProto.ObserveResponse>> script)
            throws Exception {
        HostedBackend host = new HostedBackend(new ObservingBackend(ObservingBackend.ALL_OBSERVATION, 8, ObservingBackend.Flaw.NONE)) {
            @Override
            void observe(ControlProto.ObserveRequest request, StreamObserver<ControlProto.ObserveResponse> out, HostedBackend.Credits credits) {
                script.accept(out);
            }
        };
        try (HostedFixture fixture = new HostedFixture(host); ClusterSession session = fixture.connect().start(SPEC)) {
            ObservationProbe probe = ObservationProbe.subscribe(session, position);
            probe.awaitEnd(WAIT);
            return probe;
        }
    }

    private static void assertBroke(ObservationProbe probe, String messagePart) {
        assertThat(probe.completed()).as("a broken stream is never a completion").isFalse();
        assertThat(probe.error()).isPresent();
        assertThat(probe.error().get()).isInstanceOf(BackendError.TransportFailure.class).hasMessageContaining(messagePart);
    }

    @Test
    void aSkippedEventFailsTheSubscriptionAndIsNeverDelivered() throws Exception {
        ObservationProbe probe = observeScripted(ReplayPosition.startOfSession(), out -> {
            out.onNext(subscribed(1L));
            out.onNext(event(1));
            out.onNext(event(3));
            out.onCompleted();
        });

        assertBroke(probe, "expected sequence 2 but received 3");
        assertThat(probe.events()).extracting(ScenarioEvent::sequence).containsExactly(1L);
    }

    @Test
    void aRepeatedEventFailsTheSubscription() throws Exception {
        ObservationProbe probe = observeScripted(ReplayPosition.startOfSession(), out -> {
            out.onNext(subscribed(1L));
            out.onNext(event(1));
            out.onNext(event(1));
            out.onCompleted();
        });

        assertBroke(probe, "an event repeated");
        assertThat(probe.events()).hasSize(1);
    }

    @Test
    void aReplayThatStartsElsewhereThanRequestedFails() throws Exception {
        ObservationProbe probe = observeScripted(ReplayPosition.from(5), out -> {
            out.onNext(subscribed(3L));
            out.onNext(event(3));
            out.onCompleted();
        });

        assertBroke(probe, "subscribed from 5 but the backend starts at 3");
        assertThat(probe.events()).isEmpty();
    }

    @Test
    void aReplayEstablishedWithoutSayingWhereItStartsFails() throws Exception {
        ObservationProbe probe = observeScripted(ReplayPosition.from(5), out -> {
            out.onNext(subscribed(null));
            out.onCompleted();
        });

        assertBroke(probe, "without saying where it starts");
    }

    @Test
    void aLiveSubscriptionThatStartsAnywhereIsHeldToContinuityFromItsFirstEvent() throws Exception {
        ObservationProbe probe = observeScripted(ReplayPosition.live(), out -> {
            out.onNext(subscribed(null));
            out.onNext(event(40));
            out.onNext(event(41));
            out.onNext(event(43));
            out.onCompleted();
        });

        assertBroke(probe, "expected sequence 42 but received 43");
        assertThat(probe.events()).extracting(ScenarioEvent::sequence).containsExactly(40L, 41L);
    }

    @Test
    void anEventBeforeTheSubscriptionIsEstablishedFails() throws Exception {
        ObservationProbe probe = observeScripted(ReplayPosition.startOfSession(), out -> {
            out.onNext(event(1));
            out.onCompleted();
        });

        assertBroke(probe, "before the subscription was established");
    }

    @Test
    void aStreamThatEndsBeforeItWasEstablishedFailsRatherThanCompleting() throws Exception {
        ObservationProbe probe = observeScripted(ReplayPosition.startOfSession(), StreamObserver::onCompleted);

        assertBroke(probe, "before the subscription was established");
    }

    @Test
    void aMessageThatCarriesNothingIsAProtocolViolation() throws Exception {
        ObservationProbe probe = observeScripted(ReplayPosition.startOfSession(), out -> {
            out.onNext(subscribed(1L));
            out.onNext(ControlProto.ObserveResponse.getDefaultInstance());
        });

        assertBroke(probe, "neither Subscribed nor an event");
    }

    @Test
    void aMalformedEventIsAProtocolViolation() throws Exception {
        ObservationProbe probe = observeScripted(ReplayPosition.startOfSession(), out -> {
            out.onNext(subscribed(1L));
            out.onNext(ControlProto.ObserveResponse.newBuilder()
                    .setEvent(ControlProto.ScenarioEvent.newBuilder().setEventId("e1").setSequence(1))
                    .build());
        });

        assertBroke(probe, "protocol violation");
    }

    @Test
    void aLossReportedByTheBackendIsTypedAndFailsThatSubscription() throws Exception {
        ObservationProbe probe = observeScripted(ReplayPosition.startOfSession(), out -> {
            out.onNext(subscribed(1L));
            out.onNext(event(1));
            out.onError(ControlErrors.toStatus(new BackendError.ObservationLost(2, 9)));
        });

        assertThat(probe.completed()).isFalse();
        assertThat(probe.error()).containsInstanceOf(BackendError.ObservationLost.class);
        BackendError.ObservationLost lost = (BackendError.ObservationLost) probe.error().get();
        assertThat(lost.requested()).isEqualTo(2);
        assertThat(lost.oldestRetained()).isEqualTo(9);
        assertThat(probe.events()).hasSize(1);
    }

    @Test
    void aSubscriberIsGivenItsSubscriptionBeforeAFailureThatComesFirst() throws Exception {
        HostedBackend host = new HostedBackend(new ObservingBackend(ObservingBackend.ALL_OBSERVATION, 8, ObservingBackend.Flaw.NONE)) {
            @Override
            void observe(ControlProto.ObserveRequest request, StreamObserver<ControlProto.ObserveResponse> out, HostedBackend.Credits credits) {
                out.onError(ControlErrors.toStatus(new BackendError.ObservationLost(1, 5)));
            }
        };
        try (HostedFixture fixture = new HostedFixture(host); ClusterSession session = fixture.connect().start(SPEC)) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());

            assertThat(probe.awaitEnd(WAIT)).isTrue();
            assertThat(probe.awaitSubscribed(WAIT)).as("onSubscribe comes before onError").isTrue();
            assertThat(probe.error()).containsInstanceOf(BackendError.ObservationLost.class);
        }
    }

    @Test
    void aConnectionLostMidStreamIsATransportFailureNeverACompletion() throws Exception {
        HostedBackend host = new HostedBackend(new ObservingBackend(ObservingBackend.ALL_OBSERVATION, 8, ObservingBackend.Flaw.NONE)) {
            @Override
            void observe(ControlProto.ObserveRequest request, StreamObserver<ControlProto.ObserveResponse> out, HostedBackend.Credits credits) {
                out.onNext(subscribed(1L));
                out.onNext(event(1));
            }
        };
        try (HostedFixture fixture = new HostedFixture(host)) {
            ClusterSession session = fixture.connect().start(SPEC);
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());
            assertThat(probe.awaitSequence(1, WAIT)).isTrue();

            fixture.server.shutdownNow();

            assertThat(probe.awaitEnd(WAIT)).isTrue();
            assertThat(probe.completed()).isFalse();
            assertThat(probe.error()).containsInstanceOf(BackendError.TransportFailure.class);
            // The server is gone, so the session cannot be released remotely, and says so.
            assertThatThrownBy(session::close).isInstanceOf(BackendError.TransportFailure.class);
        }
    }

    // --- demand and cancellation ---

    @Test
    void demandIsFlowControlEndToEnd() throws Exception {
        ObservingBackend double_ = new ObservingBackend(ObservingBackend.ALL_OBSERVATION, 64, ObservingBackend.Flaw.NONE);
        try (HostedFixture fixture = new HostedFixture(double_); ClusterSession session = fixture.connect().start(SPEC)) {
            for (int i = 0; i < 4; i++) {
                session.faults().arm(rule("r" + i));
            }
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession(), 1);
            assertThat(probe.awaitEvents(1, WAIT)).isTrue();

            // Four events are recorded and one was asked for: the others wait in the backend, not here.
            Thread.sleep(300);
            assertThat(probe.events()).hasSize(1);

            probe.request(2);
            assertThat(probe.awaitEvents(3, WAIT)).isTrue();
            Thread.sleep(300);
            assertThat(probe.events()).hasSize(3);

            probe.request(1);
            assertThat(probe.awaitEvents(4, WAIT)).isTrue();
            assertThat(probe.events()).extracting(ScenarioEvent::sequence).containsExactly(1L, 2L, 3L, 4L);
        }
    }

    @Test
    void repeatedUnboundedDemandDoesNotOverflowAndStallTheStream() throws Exception {
        ObservingBackend double_ = new ObservingBackend(ObservingBackend.ALL_OBSERVATION, 64, ObservingBackend.Flaw.NONE);
        try (HostedFixture fixture = new HostedFixture(double_); ClusterSession session = fixture.connect().start(SPEC)) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession(), 5);
            assertThat(probe.awaitSubscribed(WAIT)).isTrue();
            probe.request(Long.MAX_VALUE);
            probe.request(Long.MAX_VALUE);
            probe.request(Integer.MAX_VALUE);
            for (int i = 0; i < 20; i++) {
                session.faults().arm(rule("r" + i));
            }

            assertThat(probe.awaitEvents(20, WAIT)).as("demand summed past the int range must still deliver").isTrue();
            assertThat(probe.error()).isEmpty();
        }
    }

    @Test
    void aFailureWhoseDetailCannotBeReadStillReachesTheSubscriber() throws Exception {
        HostedBackend host = new HostedBackend(new ObservingBackend(ObservingBackend.ALL_OBSERVATION, 8, ObservingBackend.Flaw.NONE)) {
            @Override
            void observe(ControlProto.ObserveRequest request, StreamObserver<ControlProto.ObserveResponse> out, HostedBackend.Credits credits) {
                io.grpc.Metadata trailers = new io.grpc.Metadata();
                trailers.put(ControlErrors.ERROR_KEY, ControlProto.ControlError.newBuilder()
                        .setKind(ControlProto.ControlError.Kind.KIND_CAPABILITY_MISSING)
                        .addMissingCapabilityIds("")
                        .build());
                out.onError(Status.FAILED_PRECONDITION.asRuntimeException(trailers));
            }
        };
        try (HostedFixture fixture = new HostedFixture(host); ClusterSession session = fixture.connect().start(SPEC)) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());

            assertThat(probe.awaitEnd(WAIT)).as("the subscriber must be told, not left waiting").isTrue();
            assertThat(probe.error()).containsInstanceOf(BackendError.TransportFailure.class);
        }
    }

    @Test
    void cancellingASubscriptionReachesTheBackend() throws Exception {
        CountDownLatch cancelled = new CountDownLatch(1);
        HostedBackend host = new HostedBackend(new ObservingBackend(ObservingBackend.ALL_OBSERVATION, 8, ObservingBackend.Flaw.NONE)) {
            @Override
            void observe(ControlProto.ObserveRequest request, StreamObserver<ControlProto.ObserveResponse> out, HostedBackend.Credits credits) {
                credits.whenCancelled(cancelled::countDown);
                out.onNext(subscribed(1L));
            }
        };
        try (HostedFixture fixture = new HostedFixture(host); ClusterSession session = fixture.connect().start(SPEC)) {
            CountDownLatch subscribed = new CountDownLatch(1);
            Flow.Subscription[] held = new Flow.Subscription[1];
            session.observations().events(ReplayPosition.startOfSession()).subscribe(new Flow.Subscriber<ScenarioEvent>() {
                @Override
                public void onSubscribe(Flow.Subscription subscription) {
                    held[0] = subscription;
                    subscribed.countDown();
                }

                @Override
                public void onNext(ScenarioEvent item) {}

                @Override
                public void onError(Throwable throwable) {}

                @Override
                public void onComplete() {}
            });
            assertThat(subscribed.await(WAIT.toMillis(), TimeUnit.MILLISECONDS)).isTrue();

            held[0].cancel();

            assertThat(cancelled.await(WAIT.toMillis(), TimeUnit.MILLISECONDS)).as("the backend learned of the cancellation").isTrue();
        }
    }
}
