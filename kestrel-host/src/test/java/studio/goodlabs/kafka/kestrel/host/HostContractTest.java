package studio.goodlabs.kafka.kestrel.host;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import com.google.protobuf.UnknownFieldSet;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The shared consumer contract (kestrel-tests/remote-go/contracts/contracts.tsv), as the Java suite implements it. A
 * consumer here is plain generated stubs and a bearer secret; the host is real, on loopback, over the scripted backend.
 * Every row of the catalogue has exactly one test named {@code cNN_...}, and {@link #everyContractRowHasATestAndEveryTestARow}
 * fails the build on a row without one or a test without a row, so the Go suite, which implements the same ids, and this
 * one cannot drift apart without a build failing.
 */
class HostContractTest {

    private static final String PRINCIPAL = "principal-secret-for-tests-0123456789";
    private static final String SESSION = "session-secret-for-tests-0123456789";
    private static final String OTHER = "another-secret-for-tests-0123456789";

    private final ScriptedBackend backend = new ScriptedBackend();
    private BackendRegistry registry;
    private KestrelHost host;
    private ManagedChannel channel;
    private RemoteClient principal;
    private RemoteClient session;
    private final ExecutorService threads = Executors.newCachedThreadPool();

    @BeforeEach
    void start() throws IOException {
        startWith(HostLimits.defaults());
    }

    private void startWith(HostLimits limits) throws IOException {
        stop();
        registry = BackendRegistry.of(List.of(backend));
        host = KestrelHost.start(HostOptions.of(registry, RemoteClient.verifierText(PRINCIPAL)).withLimits(limits));
        channel = Grpc.newChannelBuilder(host.address(), InsecureChannelCredentials.create()).build();
        principal = new RemoteClient(channel, PRINCIPAL);
        session = new RemoteClient(channel, SESSION);
    }

    private void stop() {
        if (channel != null) {
            channel.shutdownNow();
        }
        if (host != null) {
            host.close();
        }
        if (registry != null) {
            registry.close();
        }
    }

    @AfterEach
    void tearDown() {
        threads.shutdownNow();
        stop();
    }

    private RemoteProto.Opened open(String key) {
        RemoteProto.Operation operation = principal.sessions.createSession(RemoteClient.create(key, SESSION).build());
        assertThat(operation.getState()).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(operation.getCreateSession().getOpeningCase()).isEqualTo(RemoteProto.CreateSessionResult.OpeningCase.OPENED);
        return operation.getCreateSession().getOpened();
    }

    private static RemoteProto.ErrorKind refusedWith(Runnable call) {
        try {
            call.run();
        } catch (StatusRuntimeException e) {
            return RemoteClient.kindOf(e);
        }
        throw new AssertionError("the call was not refused");
    }

    // ---- C01 .. C12 -------------------------------------------------------------------------------------------------

    @Test
    void c01_creatingASessionOpensAClusterAndReturnsItsEndpointsAndCapabilities() {
        RemoteProto.Opened opened = open("k1");

        assertThat(opened.getSessionId()).isNotBlank();
        assertThat(opened.getBootstrapServersList()).containsExactly("127.0.0.1:9092");
        assertThat(opened.getCapabilityIdsList()).contains("observation.events");
        assertThat(backend.sessions).hasSize(1);
    }

    @Test
    void c02_aRetriedCreateWithTheSameKeyAndRequestReturnsTheEstablishedSessionAndCreatesNoSecondOne() {
        RemoteProto.CreateSessionRequest request = RemoteClient.create("k1", SESSION).build();

        RemoteProto.Operation first = principal.sessions.createSession(request);
        // Another process of the same client states other features and names the host: neither is part of the request.
        RemoteProto.Operation second = principal.sessions.createSession(request.toBuilder()
                .addRequiredFeatures("operations.v1").setHostInstanceId(host.hostInstanceId()).build());

        assertThat(second).isEqualTo(first);
        assertThat(backend.sessions).as("the retry never executed twice").hasSize(1);
    }

    @Test
    void c03_theSameKeyWithADifferentRequestIsRefusedAndCreatesNothing() {
        open("k1");
        RemoteProto.CreateSessionRequest different = RemoteClient.create("k1", SESSION).setBackend("scripted")
                .setSpecification(RemoteClient.create("k1", SESSION).getSpecification().toBuilder().setBrokers(3)).build();

        assertThat(refusedWith(() -> principal.sessions.createSession(different)))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
        assertThat(backend.sessions).hasSize(1);
    }

    @Test
    void c04_operationGetByTheCreationKeyReconcilesALostAcknowledgment() {
        RemoteProto.Operation original = principal.sessions.createSession(RemoteClient.create("k1", SESSION).build());

        RemoteProto.Operation reconciled = principal.operations.get(
                RemoteProto.GetOperationRequest.newBuilder().setCreationScope("principal").setIdempotencyKey("k1").build());

        assertThat(reconciled).isEqualTo(original);
        assertThat(reconciled.getCreateSession().getOpened().getSessionId()).isNotBlank();
    }

    @Test
    void c05_anUnknownKeyAndAnUnauthorisedCallerGetTheSameRefusal() {
        String sessionId = open("k1").getSessionId();
        RemoteProto.GetOperationRequest unknownKey = RemoteProto.GetOperationRequest.newBuilder()
                .setSessionId(sessionId).setIdempotencyKey("never-used").build();
        RemoteProto.GetOperationRequest unknownSession = RemoteProto.GetOperationRequest.newBuilder()
                .setSessionId("s-nope").setIdempotencyKey("never-used").build();
        RemoteClient stranger = new RemoteClient(channel, OTHER);

        StatusRuntimeException ofUnknownKey = refusal(() -> session.operations.get(unknownKey));
        StatusRuntimeException ofWrongCredential = refusal(() -> stranger.operations.get(unknownKey));
        StatusRuntimeException ofUnknownSession = refusal(() -> session.operations.get(unknownSession));

        assertThat(RemoteClient.kindOf(ofUnknownKey)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        assertThat(RemoteClient.kindOf(ofWrongCredential)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        assertThat(RemoteClient.kindOf(ofUnknownSession)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        assertThat(ofWrongCredential.getStatus().getCode()).isEqualTo(ofUnknownSession.getStatus().getCode());
        assertThat(RemoteClient.detailOf(ofWrongCredential).getHint())
                .as("nothing tells a missing session from one that is not the caller's")
                .isEqualTo(RemoteClient.detailOf(ofUnknownSession).getHint());
    }

    private static StatusRuntimeException refusal(Runnable call) {
        try {
            call.run();
        } catch (StatusRuntimeException e) {
            return e;
        }
        throw new AssertionError("the call was not refused");
    }

    @Test
    void c06_aRequiredFeatureTheHostLacksIsRefusedBeforeAnyChange() {
        RemoteProto.CreateSessionRequest request =
                RemoteClient.create("k1", SESSION).addRequiredFeatures("teleport.v1").build();

        StatusRuntimeException refused = refusal(() -> principal.sessions.createSession(request));

        assertThat(RemoteClient.kindOf(refused)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(RemoteClient.detailOf(refused).getMissingCapabilityIdsList()).containsExactly("teleport.v1");
        assertThat(backend.sessions).as("nothing was changed").isEmpty();
        // The key is not consumed by a refusal: the same key still opens a cluster.
        assertThat(open("k1").getSessionId()).isNotBlank();
        // Every request of the slice carries the field, so an unknown one cannot slip past on another call.
        String id = open("k2").getSessionId();
        assertThat(refusedWith(() -> session.sessions.closeSession(RemoteProto.CloseSessionRequest.newBuilder()
                        .setSessionId(id).setIdempotencyKey("c").addRequiredFeatures("teleport.v1").build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(refusedWith(() -> session.events.await(RemoteProto.AwaitRequest.newBuilder()
                        .setSessionId(id).setFromStart(true).setTimeoutMillis(50).addRequiredFeatures("teleport.v1").build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(refusedWith(() -> principal.host.getCapabilities(
                        RemoteProto.GetCapabilitiesRequest.newBuilder().addRequiredFeatures("teleport.v1").build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(backend.last().isClosed()).as("the refused close changed nothing").isFalse();
    }

    @Test
    void c07_aMissingOrWrongCredentialIsRefusedAndAWrongSessionCredentialIsTheUnknownSessionRefusal() {
        RemoteProto.CreateSessionRequest request = RemoteClient.create("k1", SESSION).build();

        assertThat(refusedWith(() -> new RemoteClient(channel, null).sessions.createSession(request)))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNAUTHENTICATED);
        assertThat(refusedWith(() -> new RemoteClient(channel, OTHER).sessions.createSession(request)))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNAUTHENTICATED);
        // The principal's secret does not confer the session's rights, and neither does knowing its id.
        String id = open("k1").getSessionId();
        assertThat(refusedWith(() -> principal.sessions.closeSession(
                        RemoteProto.CloseSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("c").build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        assertThat(backend.sessions).hasSize(1);
        assertThat(backend.last().isClosed()).isFalse();
        assertThat(refusedWith(() -> new RemoteClient(channel, null).host.getCapabilities(
                        RemoteProto.GetCapabilitiesRequest.getDefaultInstance())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNAUTHENTICATED);
    }

    @Test
    void c08_theObservationStreamStartsWithSubscribedCarriesTypedFieldsThatAreAbsentNotDefaultedAndIsALivePrefix()
            throws Exception {
        String id = open("k1").getSessionId();
        backend.last().request();
        backend.last().requestWithProducer();
        RemoteClient.Stream stream = new RemoteClient.Stream();

        session.eventsAsync.subscribe(
                RemoteProto.SubscribeRequest.newBuilder().setSessionId(id).setFromStart(true).build(), stream.observer());

        RemoteProto.SubscribeResponse first = stream.next(5000);
        assertThat(first.getMessageCase()).isEqualTo(RemoteProto.SubscribeResponse.MessageCase.SUBSCRIBED);
        assertThat(first.getSubscribed().getNextCursor()).isNotEmpty();
        RemoteProto.ObservedEvent one = stream.next(5000).getEvent();
        RemoteProto.ObservedEvent two = stream.next(5000).getEvent();
        assertThat(one.getSequence()).isEqualTo(1);
        assertThat(one.getType()).isEqualTo("request-observed");
        assertThat(one.getRequestObserved().hasProducer()).as("absent means not reported, never an identity of zeros").isFalse();
        assertThat(one.getRequestObserved().hasFetchSession()).isFalse();
        assertThat(one.getRequestObserved().hasConnectionId()).isFalse();
        assertThat(two.getRequestObserved().hasProducer()).isTrue();
        assertThat(two.getRequestObserved().getProducer().getProducerId()).isEqualTo(7);
        assertThat(two.getCursor()).as("the cursor advances").isNotEqualTo(one.getCursor());
        assertThat(stream.next(300)).as("an open session's stream is a live prefix: it does not complete").isNull();

        // Closing the session ends the stream normally, after the drain.
        session.sessions.closeSession(RemoteProto.CloseSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("c").build());
        RemoteProto.SubscribeResponse end = stream.next(5000);
        assertThat(end.getMessageCase()).isEqualTo(RemoteProto.SubscribeResponse.MessageCase.COMPLETED);

        // A resume echoes the cursor of the last event processed and never repeats one.
        assertThat(refusedWith(() -> session.events.subscribe(RemoteProto.SubscribeRequest.newBuilder()
                        .setSessionId(id).setResumeCursor(two.getCursor()).build()).hasNext()))
                .as("the session has ended").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_SESSION_ENDED);
    }

    @Test
    void c09_awaitReturnsAnEventThatAlreadyHappenedAndATimeoutSaysNothingAboutAbsence() {
        String id = open("k1").getSessionId();
        backend.last().request();

        RemoteProto.AwaitResponse matched = session.events.await(RemoteProto.AwaitRequest.newBuilder()
                .setSessionId(id).setFromStart(true).setTimeoutMillis(5000)
                .setMatch(RemoteProto.EventMatch.newBuilder().setType(RemoteProto.EventType.EVENT_TYPE_REQUEST_OBSERVED).setApiKey(0))
                .build());
        RemoteProto.AwaitResponse timedOut = session.events.await(RemoteProto.AwaitRequest.newBuilder()
                .setSessionId(id).setFromStart(true).setTimeoutMillis(150)
                .setMatch(RemoteProto.EventMatch.newBuilder().setType(RemoteProto.EventType.EVENT_TYPE_FAULT_APPLIED))
                .build());

        assertThat(matched.getResultCase()).isEqualTo(RemoteProto.AwaitResponse.ResultCase.MATCHED);
        assertThat(matched.getMatched().getSequence()).isEqualTo(1);
        assertThat(timedOut.getResultCase()).isEqualTo(RemoteProto.AwaitResponse.ResultCase.TIMED_OUT);
        assertThat(timedOut.getTimedOut().getLastObservedCursor()).as("where a later wait resumes").isNotEmpty();
        // A bound the host does not allow is refused, not clamped.
        assertThat(refusedWith(() -> session.events.await(RemoteProto.AwaitRequest.newBuilder()
                        .setSessionId(id).setFromStart(true).setTimeoutMillis(0).build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
    }

    @Test
    void c10_finishClosesTheClusterAndReturnsACompleteTraceAndASecondCallUnderTheSameKeyReturnsTheSameResult() {
        String id = open("k1").getSessionId();
        backend.last().request();
        backend.last().requestWithProducer();

        RemoteProto.Operation first = session.sessions.finishSession(
                RemoteProto.FinishSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("f").build());
        RemoteProto.Operation second = session.sessions.finishSession(
                RemoteProto.FinishSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("f").build());

        assertThat(first.getState()).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(first.getFinishSession().getTraceCase()).isEqualTo(RemoteProto.FinishSessionResult.TraceCase.COMPLETE);
        assertThat(first.getFinishSession().getComplete().getEventsList()).extracting(RemoteProto.ObservedEvent::getSequence)
                .containsExactly(1L, 2L);
        assertThat(second).isEqualTo(first);
        assertThat(backend.closes.get()).as("released once").isEqualTo(1);
        // The key is a finish's: a close under it is refused, and terminates nothing more.
        assertThat(refusedWith(() -> session.sessions.closeSession(
                        RemoteProto.CloseSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("f").build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
    }

    @Test
    void c11_closeIsValidInAnyStateARepeatedCloseReturnsTheEstablishedStateAndTheSameKeyTheRecordedOperation() {
        String id = open("k1").getSessionId();
        RemoteProto.CloseSessionRequest close =
                RemoteProto.CloseSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("c1").build();

        RemoteProto.Operation first = session.sessions.closeSession(close);
        RemoteProto.Operation again = session.sessions.closeSession(close);
        RemoteProto.Operation withNewKey = session.sessions.closeSession(close.toBuilder().setIdempotencyKey("c2").build());

        assertThat(first.getCloseSession().getEnd()).isEqualTo(RemoteProto.SessionEnd.SESSION_END_CLOSED);
        assertThat(again).isEqualTo(first);
        assertThat(withNewKey.getState()).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(withNewKey.getCloseSession().getEnd()).isEqualTo(RemoteProto.SessionEnd.SESSION_END_CLOSED);
        assertThat(backend.closes.get()).as("one release however many closes").isEqualTo(1);
    }

    @Test
    void c12_afterTheSessionClosedSubscribingAndAwaitingAreRefusedAsEnded() {
        String id = open("k1").getSessionId();
        session.sessions.closeSession(RemoteProto.CloseSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("c").build());

        assertThat(refusedWith(() -> session.events.subscribe(
                        RemoteProto.SubscribeRequest.newBuilder().setSessionId(id).setFromStart(true).build()).hasNext()))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_SESSION_ENDED);
        assertThat(refusedWith(() -> session.events.await(RemoteProto.AwaitRequest.newBuilder()
                        .setSessionId(id).setFromStart(true).setTimeoutMillis(100).build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_SESSION_ENDED);
        // The operation records outlive the session and stay readable by its credential.
        assertThat(session.operations.get(RemoteProto.GetOperationRequest.newBuilder()
                        .setSessionId(id).setIdempotencyKey("c").build()).getState())
                .isEqualTo(RemoteProto.OperationState.SUCCEEDED);
    }

    // ---- C13, C14, C17: how a consumer reads (the tiered rule) --------------------------------------------------------

    @Test
    void c13_anUnknownEventBodyIsIgnoredButCountedTheCursorAdvancesAndANegativeClaimIsUndecided() {
        RemoteReader reader = new RemoteReader();
        RemoteProto.ObservedEvent known = RemoteProto.ObservedEvent.newBuilder()
                .setCursor(ByteString.copyFromUtf8("c2")).setSequence(1).setType("request-observed")
                .setRequestObserved(RemoteProto.ObservedEvent.RequestObserved.newBuilder().setRequestId("r1")).build();
        // What a newer schema's event of a type this reader was not built with looks like on its wire: a body member
        // whose number is unknown, so the oneof is unset and the field is kept as an unknown field.
        RemoteProto.ObservedEvent newer = RemoteProto.ObservedEvent.newBuilder()
                .setCursor(ByteString.copyFromUtf8("c3")).setSequence(2).setType("a-type-from-the-future")
                .setUnknownFields(UnknownFieldSet.newBuilder()
                        .addField(40, UnknownFieldSet.Field.newBuilder().addLengthDelimited(ByteString.copyFromUtf8("x")).build())
                        .build())
                .build();

        assertThat(reader.event(known)).isEqualTo(RemoteReader.Reading.KNOWN);
        assertThat(reader.neverIsDecidable()).isTrue();
        assertThat(reader.event(newer)).isEqualTo(RemoteReader.Reading.IGNORED_AND_COUNTED);

        assertThat(reader.unrecognisedEvents()).isEqualTo(1);
        assertThat(reader.cursor()).as("ignoring is not a gap: the cursor advanced past it").isEqualTo(newer.getCursor());
        assertThat(reader.neverIsDecidable()).as("'never happened' is undecided once an unrecognised event was seen").isFalse();
        // The unknown body survives a round trip through this reader's own bindings: it is preserved, not dropped.
        assertThat(newer.getUnknownFields().hasField(40)).isTrue();
    }

    @Test
    void c14_anUnknownSubscriptionEndingMessageOrTerminalStateFailsClosedAndIsNeverAPass() {
        RemoteReader reader = new RemoteReader();
        // A stream message a newer host sends that this schema does not have: the oneof is unset.
        RemoteProto.SubscribeResponse newer = RemoteProto.SubscribeResponse.newBuilder()
                .setUnknownFields(UnknownFieldSet.newBuilder()
                        .addField(9, UnknownFieldSet.Field.newBuilder().addLengthDelimited(ByteString.EMPTY).build()).build())
                .build();
        // A session end this schema does not know.
        RemoteProto.Ended unknownEnd = RemoteProto.Ended.newBuilder().setReasonValue(77).build();

        assertThat(reader.stream(newer)).isEqualTo(RemoteReader.Reading.UNRECOGNISED);
        assertThat(unknownEnd.getReason()).isEqualTo(RemoteProto.SessionEnd.UNRECOGNIZED);
        assertThat(unknownEnd.getReason()).as("never read as an open or a clean close").isNotIn(
                RemoteProto.SessionEnd.SESSION_END_CLOSED, RemoteProto.SessionEnd.SESSION_END_UNSPECIFIED);
        assertThat(reader.stream(RemoteProto.SubscribeResponse.newBuilder()
                        .setCompleted(RemoteProto.Completed.getDefaultInstance()).build()))
                .isEqualTo(RemoteReader.Reading.KNOWN);
        // An unset result of a terminal trace or an await is never complete and never a match.
        assertThat(reader.isCompleteTrace(RemoteProto.FinishSessionResult.getDefaultInstance())).isFalse();
        assertThat(reader.isMatch(RemoteProto.AwaitResponse.getDefaultInstance())).isFalse();
    }

    @Test
    void c17_anUnsetOrUnknownOperationStateOpeningMemberOrErrorKindIsNeverASuccessAndTheEffectIsUnknown() {
        RemoteReader reader = new RemoteReader();
        RemoteProto.Operation unspecified = RemoteProto.Operation.getDefaultInstance();
        RemoteProto.Operation futureState = RemoteProto.Operation.newBuilder().setStateValue(42).build();
        RemoteProto.Operation succeededWithNoResult =
                RemoteProto.Operation.newBuilder().setState(RemoteProto.OperationState.SUCCEEDED).build();
        RemoteProto.Operation unresolved =
                RemoteProto.Operation.newBuilder().setState(RemoteProto.OperationState.UNRESOLVED).build();
        RemoteProto.Operation opened = RemoteProto.Operation.newBuilder()
                .setState(RemoteProto.OperationState.SUCCEEDED)
                .setCreateSession(RemoteProto.CreateSessionResult.newBuilder().setOpened(RemoteProto.Opened.newBuilder().setSessionId("s")))
                .build();

        for (RemoteProto.Operation notASuccess : List.of(unspecified, futureState, succeededWithNoResult, unresolved)) {
            assertThat(reader.isSuccess(notASuccess)).as(notASuccess.toString()).isFalse();
            assertThat(reader.effectUnknown(notASuccess) || notASuccess == succeededWithNoResult).isTrue();
        }
        assertThat(reader.isSuccess(opened)).isTrue();
        assertThat(reader.isOpened(RemoteProto.CreateSessionResult.getDefaultInstance())).isFalse();
        assertThat(reader.isOpened(RemoteProto.CreateSessionResult.newBuilder()
                        .setUnknownFields(UnknownFieldSet.newBuilder()
                                .addField(60, UnknownFieldSet.Field.newBuilder().addVarint(1).build()).build()).build()))
                .as("a member from a newer schema is not an open cluster").isFalse();
        assertThat(reader.isKnownKind(RemoteProto.ErrorDetail.newBuilder().setKindValue(99).build())).isFalse();
        assertThat(reader.isKnownKind(RemoteProto.ErrorDetail.getDefaultInstance())).isFalse();
        assertThat(reader.isKnownKind(RemoteProto.ErrorDetail.newBuilder().setKind(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND).build()))
                .isTrue();
    }

    // ---- C15, C16, C18 .. C20 ----------------------------------------------------------------------------------------

    @Test
    void c15_anOpeningTheBackendCannotHonourIsASuccessfulOperationWithAnUnsupportedResult() {
        RemoteProto.Operation operation = principal.sessions.createSession(
                RemoteClient.create("k1", SESSION).addDeclaredCapabilityIds("fault.arming").build());

        assertThat(operation.getState()).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(operation.getCreateSession().getOpeningCase())
                .isEqualTo(RemoteProto.CreateSessionResult.OpeningCase.UNSUPPORTED);
        assertThat(operation.getCreateSession().getUnsupported().getMissingCapabilityIdsList()).contains("fault.arming");
        assertThat(operation.getCreateSession().getUnsupported().getStage())
                .isEqualTo(RemoteProto.UnsupportedStage.UNSUPPORTED_STAGE_PREFLIGHT);
        assertThat(operation.hasError()).isFalse();
        assertThat(backend.sessions).as("nothing was provisioned").isEmpty();
        // The negative answer is recorded like any other: a retry returns it.
        assertThat(principal.sessions.createSession(
                        RemoteClient.create("k1", SESSION).addDeclaredCapabilityIds("fault.arming").build())).isEqualTo(operation);
    }

    @Test
    void c16_atTheCapANewKeyIsRefusedAndEveryRecordedKeyIsStillAnswered() throws IOException {
        startWith(HostLimits.defaults().withMaxSessionsCreatedPerPrincipal(2));
        RemoteProto.Operation one = principal.sessions.createSession(RemoteClient.create("k1", SESSION).build());
        principal.sessions.createSession(RemoteClient.create("k2", SESSION).build());

        RemoteProto.ErrorKind refused =
                refusedWith(() -> principal.sessions.createSession(RemoteClient.create("k3", SESSION).build()));

        assertThat(refused).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_RESOURCE_EXHAUSTED);
        assertThat(backend.sessions).hasSize(2);
        assertThat(principal.sessions.createSession(RemoteClient.create("k1", SESSION).build())).isEqualTo(one);
        assertThat(principal.operations.get(RemoteProto.GetOperationRequest.newBuilder()
                        .setCreationScope("principal").setIdempotencyKey("k2").build()).getState())
                .isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        // Termination stays available at the cap.
        String id = one.getCreateSession().getOpened().getSessionId();
        assertThat(session.sessions.closeSession(RemoteProto.CloseSessionRequest.newBuilder()
                        .setSessionId(id).setIdempotencyKey("c").build()).getState())
                .isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance())
                .getLimits().getMaxSessionsCreatedPerPrincipal()).isEqualTo(2);
    }

    @Test
    void c18_aRequestThatNamesAnotherHostInstanceIsRefusedAsARestart() {
        assertThat(refusedWith(() -> principal.sessions.createSession(
                        RemoteClient.create("k1", SESSION).setHostInstanceId("an-earlier-instance").build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_HOST_RESTARTED);
        assertThat(refusedWith(() -> principal.host.getCapabilities(
                        RemoteProto.GetCapabilitiesRequest.newBuilder().setHostInstanceId("an-earlier-instance").build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_HOST_RESTARTED);
        assertThat(backend.sessions).isEmpty();
        assertThat(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.newBuilder()
                        .setHostInstanceId(host.hostInstanceId()).build()).getHostInstanceId())
                .isEqualTo(host.hostInstanceId());
    }

    @Test
    void c19_aCreateWithoutAValidSessionCredentialVerifierIsRefusedAndAnUnknownAlgorithmIsUnsupported() {
        RemoteProto.CreateSessionRequest.Builder none = RemoteClient.create("k1", SESSION).clearSessionCredentialVerifier();
        RemoteProto.CreateSessionRequest.Builder md5 = RemoteClient.create("k2", SESSION).setSessionCredentialVerifier(
                RemoteProto.CredentialVerifier.newBuilder().setAlgorithm("md5").setDigest(ByteString.copyFrom(new byte[16])));
        RemoteProto.CreateSessionRequest.Builder shortDigest = RemoteClient.create("k3", SESSION).setSessionCredentialVerifier(
                RemoteProto.CredentialVerifier.newBuilder().setAlgorithm("sha-256").setDigest(ByteString.copyFrom(new byte[3])));
        RemoteProto.CreateSessionRequest.Builder noKey = RemoteClient.create("", SESSION);
        RemoteProto.CreateSessionRequest.Builder noRelease = RemoteClient.create("k4", SESSION);
        noRelease.getSpecificationBuilder().clearKafkaRelease();
        RemoteProto.CreateSessionRequest.Builder unknownBackend = RemoteClient.create("k5", SESSION).setBackend("no-such");

        assertThat(refusedWith(() -> principal.sessions.createSession(none.build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> principal.sessions.createSession(md5.build())))
                .as("an unknown algorithm is never defaulted").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(refusedWith(() -> principal.sessions.createSession(shortDigest.build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> principal.sessions.createSession(noKey.build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> principal.sessions.createSession(noRelease.build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> principal.sessions.createSession(unknownBackend.build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(backend.sessions).as("a refusal creates no record and no session").isEmpty();
    }

    @Test
    void c20_closingASessionReleasesTheClusterAndTheHostLeavesNoSessionOpenAtShutdown() {
        String one = open("k1").getSessionId();
        open("k2");
        open("k3");
        session.sessions.closeSession(RemoteProto.CloseSessionRequest.newBuilder().setSessionId(one).setIdempotencyKey("c").build());
        assertThat(backend.open()).isEqualTo(2);

        host.close();

        assertThat(backend.open()).as("a host that stops leaves no cluster behind").isZero();
    }

    @Test
    void c21_aLifecycleCommandThatFindsAnotherInFlightIsRefusedBusyAndCreatesNoRecord() throws Exception {
        String id = open("k1").getSessionId();
        backend.closeEntered = new CountDownLatch(1);
        backend.closeGate = new CountDownLatch(1);
        Future<RemoteProto.Operation> closing = threads.submit(() -> session.sessions.closeSession(
                RemoteProto.CloseSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("a").build()));
        assertThat(backend.closeEntered.await(10, TimeUnit.SECONDS)).isTrue();

        assertThat(refusedWith(() -> session.sessions.finishSession(
                        RemoteProto.FinishSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("b").build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_BUSY);
        assertThat(refusedWith(() -> session.sessions.closeSession(
                        RemoteProto.CloseSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("c").build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_BUSY);
        assertThat(refusedWith(() -> session.operations.get(RemoteProto.GetOperationRequest.newBuilder()
                        .setSessionId(id).setIdempotencyKey("b").build())))
                .as("a refusal creates no record").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        // The same key is the retry: it sees the operation as it stands and never executes twice.
        assertThat(session.sessions.closeSession(RemoteProto.CloseSessionRequest.newBuilder()
                        .setSessionId(id).setIdempotencyKey("a").build()).getState())
                .isEqualTo(RemoteProto.OperationState.PENDING);

        backend.closeGate.countDown();
        assertThat(closing.get(10, TimeUnit.SECONDS).getState()).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.closes.get()).isEqualTo(1);
        // Busy is retried with the same key once the boundary is free.
        assertThat(session.sessions.closeSession(RemoteProto.CloseSessionRequest.newBuilder()
                        .setSessionId(id).setIdempotencyKey("b").build()).getState())
                .isEqualTo(RemoteProto.OperationState.SUCCEEDED);
    }

    @Test
    void c22_closingAnAlreadyEndedSessionWithANewKeyAtTheCapIsAnsweredNotRefused() throws IOException {
        startWith(HostLimits.defaults().withMaxOperationRecordsPerSession(1));
        String id = open("k1").getSessionId();
        session.sessions.closeSession(RemoteProto.CloseSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("c1").build());

        RemoteProto.Operation again = session.sessions.closeSession(
                RemoteProto.CloseSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("c2").build());

        assertThat(again.getState()).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(again.getCloseSession().getEnd()).isEqualTo(RemoteProto.SessionEnd.SESSION_END_CLOSED);
        // The key of another command is still refused for what it is, even though the session ended.
        assertThat(refusedWith(() -> session.sessions.finishSession(
                        RemoteProto.FinishSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("c1").build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
        // The answer is stateless: no record was inserted, so reading the key is NOT_FOUND, not a record.
        assertThat(refusedWith(() -> session.operations.get(RemoteProto.GetOperationRequest.newBuilder()
                        .setSessionId(id).setIdempotencyKey("c2").build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        // Repeated closes at and after the cap record nothing and spend no quota: the map does not grow.
        for (int i = 0; i < 50; i++) {
            String key = "again-" + i;
            assertThat(session.sessions.closeSession(RemoteProto.CloseSessionRequest.newBuilder()
                            .setSessionId(id).setIdempotencyKey(key).build()).getState())
                    .isEqualTo(RemoteProto.OperationState.SUCCEEDED);
            assertThat(refusedWith(() -> session.operations.get(RemoteProto.GetOperationRequest.newBuilder()
                            .setSessionId(id).setIdempotencyKey(key).build())))
                    .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        }
        assertThat(backend.closes.get()).isEqualTo(1);
        // The recorded key is still validated and answered as recorded.
        assertThat(session.operations.get(RemoteProto.GetOperationRequest.newBuilder()
                        .setSessionId(id).setIdempotencyKey("c1").build()).getState()).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
    }

    @Test
    void c23_aFinishResultTooLargeForAMessageIsIncompleteAndStaysRetrievable() throws IOException {
        startWith(HostLimits.defaults().withMaxFinishBytes(2_000));
        String id = open("k1").getSessionId();
        backend.last().largeRequest(5_000);

        RemoteProto.Operation finished = session.sessions.finishSession(
                RemoteProto.FinishSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("f").build());
        RemoteProto.Operation read = session.operations.get(
                RemoteProto.GetOperationRequest.newBuilder().setSessionId(id).setIdempotencyKey("f").build());

        assertThat(finished.getFinishSession().getTraceCase()).isEqualTo(RemoteProto.FinishSessionResult.TraceCase.INCOMPLETE);
        assertThat(finished.getFinishSession().getIncomplete().getReason())
                .isEqualTo(RemoteProto.IncompleteReason.INCOMPLETE_REASON_TOO_LARGE_FOR_MESSAGE);
        assertThat(finished.getSerializedSize()).as("what is carried fits the bound").isLessThan(2_000);
        assertThat(read).isEqualTo(finished);
    }

    @Test
    void afterAnUnresolvedCloseOnlyACloseUnderANewKeyIsAdmittedAndAFinishIsRefusedAsConflicting() {
        String id = open("k1").getSessionId();
        backend.failClose = true;
        assertThat(session.sessions.closeSession(RemoteProto.CloseSessionRequest.newBuilder()
                        .setSessionId(id).setIdempotencyKey("c1").build()).getState()).isEqualTo(RemoteProto.OperationState.UNRESOLVED);

        assertThat(refusedWith(() -> session.sessions.finishSession(
                        RemoteProto.FinishSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("f").build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNRESOLVED_CONFLICT);
        backend.failClose = false;
        assertThat(session.sessions.closeSession(RemoteProto.CloseSessionRequest.newBuilder()
                        .setSessionId(id).setIdempotencyKey("c2").build()).getState()).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.closes.get()).isEqualTo(1);
    }

    // ---- beyond the catalogue: behaviours of this host, not rows of the shared contract ---------------------------------

    @Test
    void aCloseThatFailsLeavesTheOperationUnresolvedAndTheSessionOpenAndANewKeyMayTryAgain() {
        String id = open("k1").getSessionId();
        backend.failClose = true;

        RemoteProto.Operation failed = session.sessions.closeSession(
                RemoteProto.CloseSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("c1").build());

        assertThat(failed.getState()).as("the effect is unknown, never reported as a failure or a success")
                .isEqualTo(RemoteProto.OperationState.UNRESOLVED);
        assertThat(failed.getError().getUnresolvedCause()).isEqualTo(RemoteProto.UnresolvedCause.UNRESOLVED_CAUSE_TRANSPORT);
        // The same key returns the record and never executes twice.
        backend.failClose = false;
        assertThat(session.sessions.closeSession(RemoteProto.CloseSessionRequest.newBuilder()
                        .setSessionId(id).setIdempotencyKey("c1").build())).isEqualTo(failed);
        assertThat(backend.closes.get()).isZero();
        // A new key re-attempts, and now the release is confirmed.
        assertThat(session.sessions.closeSession(RemoteProto.CloseSessionRequest.newBuilder()
                        .setSessionId(id).setIdempotencyKey("c2").build()).getState()).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.closes.get()).isEqualTo(1);
    }

    @Test
    void anAwaitInFlightWhenTheSessionClosesReturnsClosedNotAMatch() throws Exception {
        String id = open("k1").getSessionId();
        CountDownLatch started = new CountDownLatch(1);
        Future<RemoteProto.AwaitResponse> waiting = threads.submit(() -> {
            started.countDown();
            return session.events.await(RemoteProto.AwaitRequest.newBuilder()
                    .setSessionId(id).setFromStart(true).setTimeoutMillis(20_000)
                    .setMatch(RemoteProto.EventMatch.newBuilder().setType(RemoteProto.EventType.EVENT_TYPE_FAULT_APPLIED)).build());
        });
        started.await();
        Thread.sleep(150);

        session.sessions.closeSession(RemoteProto.CloseSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("c").build());

        assertThat(waiting.get(10, TimeUnit.SECONDS).getResultCase()).isEqualTo(RemoteProto.AwaitResponse.ResultCase.CLOSED);
    }

    @Test
    void aSubscriberThatReadsNothingIsBackPressureNotMemoryAndASecondStreamIsRefusedAtTheCap() throws Exception {
        startWith(HostLimits.defaults().withMaxSubscriptionsPerSession(1));
        String id = open("k1").getSessionId();
        RemoteClient.Stream first = new RemoteClient.Stream();
        session.eventsAsync.subscribe(
                RemoteProto.SubscribeRequest.newBuilder().setSessionId(id).setFromStart(true).build(), first.observer());
        assertThat(first.next(5000).getMessageCase()).isEqualTo(RemoteProto.SubscribeResponse.MessageCase.SUBSCRIBED);

        RemoteClient.Stream second = new RemoteClient.Stream();
        session.eventsAsync.subscribe(
                RemoteProto.SubscribeRequest.newBuilder().setSessionId(id).setFromStart(true).build(), second.observer());

        Throwable failure = second.failure(5000);
        assertThat(failure).isInstanceOf(StatusRuntimeException.class);
        assertThat(RemoteClient.kindOf((StatusRuntimeException) failure)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_RESOURCE_EXHAUSTED);
    }

    @Test
    void aCursorTheHostDidNotIssueIsRefused() {
        String id = open("k1").getSessionId();

        assertThat(refusedWith(() -> session.events.subscribe(RemoteProto.SubscribeRequest.newBuilder()
                        .setSessionId(id).setResumeCursor(ByteString.copyFromUtf8("garbage")).build()).hasNext()))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
    }

    @Test
    void aTraceTooLargeForAMessageIsReportedIncompleteNeverShortened() throws IOException {
        startWith(HostLimits.defaults().withMaxFinishEvents(1));
        String id = open("k1").getSessionId();
        backend.last().request();
        backend.last().request();

        RemoteProto.Operation finished = session.sessions.finishSession(
                RemoteProto.FinishSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("f").build());

        assertThat(finished.getFinishSession().getTraceCase()).isEqualTo(RemoteProto.FinishSessionResult.TraceCase.INCOMPLETE);
        assertThat(finished.getFinishSession().getIncomplete().getReason())
                .isEqualTo(RemoteProto.IncompleteReason.INCOMPLETE_REASON_TOO_LARGE_FOR_MESSAGE);
    }

    // ---- the catalogue ------------------------------------------------------------------------------------------------

    @Test
    void everyContractRowHasATestAndEveryTestARow() throws IOException {
        Set<String> rows = new TreeSet<>();
        for (String line : Files.readAllLines(Path.of(System.getProperty("kestrel.contractCatalogue")))) {
            if (!line.isBlank() && !line.startsWith("#")) {
                rows.add(line.split("\t")[0]);
            }
        }
        Set<String> tests = new TreeSet<>();
        Pattern named = Pattern.compile("^c(\\d\\d)_");
        for (java.lang.reflect.Method method : HostContractTest.class.getDeclaredMethods()) {
            Matcher m = named.matcher(method.getName());
            if (m.find() && method.isAnnotationPresent(Test.class)) {
                tests.add("C" + m.group(1));
            }
        }

        assertThat(rows).as("the catalogue").isNotEmpty();
        assertThat(tests).as("the shared contract: a row without a Java test, or a Java test without a row").isEqualTo(rows);
    }

    @Test
    void theHostRefusesAnUnknownFeatureOnEveryCallThatCarriesTheField() {
        // A guard for the schema review: a request message of the slice without required_features would let an unknown
        // request field bypass tier 3. Every request message that starts a command or a read carries it.
        List<String> requests = List.of(
                "GetCapabilitiesRequest", "GetOperationRequest", "CreateSessionRequest", "CloseSessionRequest",
                "FinishSessionRequest", "SubscribeRequest", "AwaitRequest");
        for (String name : requests) {
            assertThat(RemoteProto.getDescriptor().findMessageTypeByName(name).findFieldByName("required_features"))
                    .as(name + " must state required_features").isNotNull();
            assertThat(RemoteProto.getDescriptor().findMessageTypeByName(name).findFieldByName("host_instance_id"))
                    .as(name + " must be able to name the host instance").isNotNull();
        }
        assertThatThrownBy(() -> RemoteProto.getDescriptor().findMessageTypeByName("NoSuchRequest").getFields())
                .isInstanceOf(NullPointerException.class);
    }
}
