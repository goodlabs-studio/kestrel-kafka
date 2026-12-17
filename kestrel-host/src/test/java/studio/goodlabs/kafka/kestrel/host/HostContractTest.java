// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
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
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
import org.junit.jupiter.api.Tag;

/**
 * The shared consumer contract (kestrel-tests/remote-go/contracts/contracts.tsv), as the Java suite implements it. A
 * consumer here is plain generated stubs and a bearer secret; the host is real, on loopback, over the scripted backend.
 * Every row of the catalogue has exactly one test named {@code cNN_...}, and {@link #everyContractRowHasATestAndEveryTestARow}
 * fails the build on a row without one or a test without a row, so the Go suite, which implements the same ids, and this
 * one cannot drift apart without a build failing.
 */
@Tag("slice:S10")
class HostContractTest {

    private static final String PRINCIPAL = "principal-secret-for-tests-0123456789";
    private static final String SESSION = "session-secret-for-tests-0123456789";
    private static final String OTHER = "another-secret-for-tests-0123456789";

    private final ScriptedBackend backend = new ScriptedBackend();
    /** A second backend under another name: the same portable definition runs on either (#205). */
    private final ScriptedBackend capable = new ScriptedBackend("scripted-capable");
    private BackendRegistry registry;
    private KestrelHost host;
    private ManagedChannel channel;
    private RemoteClient principal;
    private RemoteClient session;
    private final ExecutorService threads = Executors.newCachedThreadPool();
    private boolean scenariosServed = true;
    private RunLimits runLimits = RunLimits.defaults();

    @BeforeEach
    void start() throws IOException {
        startWith(HostLimits.defaults());
    }

    private void startWith(HostLimits limits) throws IOException {
        startWith(limits, true);
    }

    private void startWith(HostLimits limits, boolean witnesses) throws IOException {
        startWith(limits, witnesses, true);
    }

    private void startWith(HostLimits limits, boolean witnesses, boolean faults) throws IOException {
        startWith(limits, witnesses, faults, true);
    }

    private void startWith(HostLimits limits, boolean witnesses, boolean faults, boolean holds) throws IOException {
        stop();
        registry = BackendRegistry.of(List.of(backend, capable));
        host = KestrelHost.start(HostOptions.of(registry, RemoteClient.verifierText(PRINCIPAL)).withLimits(limits)
                .withWitnesses(witnesses).withFaults(faults).withHolds(holds)
                .withScenarios(scenariosServed).withRunLimits(runLimits));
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
    void c218_aSessionWhoseBackendHasAListenerNoFaultReachesReturnsItsAddressBesideTheBootstrapServersAndOneWithoutReturnsNone() {
        assertThat(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList())
                .contains("session.witness-endpoints.v1");

        RemoteProto.Opened plain = open("k1");
        assertThat(plain.getWitnessBootstrapServersList()).as("a single, interposed listener has no witness, and none is made up").isEmpty();

        backend.witnessAddresses = java.util.List.of("127.0.0.1:19092");
        RemoteProto.Opened witnessed = open("k2");
        assertThat(witnessed.getWitnessBootstrapServersList()).containsExactly("127.0.0.1:19092");
        assertThat(witnessed.getBootstrapServersList()).as("beside the bootstrap servers, never in place of them")
                .containsExactly("127.0.0.1:9092").doesNotContainAnyElementsOf(witnessed.getWitnessBootstrapServersList());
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
        // Until the host is inside the await itself (a state of its thread), not for a duration that hopes it got there.
        awaitCondition("the host to be inside the await", () -> inFlight("ClusterOpeningService$OpenHandle$AwaitSubscriber", "awaitResult"));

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

    // ---- C24 .. C34: state witnesses (B4b) ---------------------------------------------------------------------

    private static final TopicPartition T0 = new TopicPartition("t", 0);
    private static final TopicPartition T1 = new TopicPartition("t", 1);

    private static RemoteProto.TopicPartitionRef ref(String topic, int partition) {
        return RemoteProto.TopicPartitionRef.newBuilder().setTopic(topic).setPartition(partition).build();
    }

    private static RemoteProto.StateQuery committed(String group, RemoteProto.TopicPartitionRef... partitions) {
        return RemoteProto.StateQuery.newBuilder().setCommittedOffsets(
                RemoteProto.CommittedOffsetsQuery.newBuilder().setGroup(group).addAllPartitions(List.of(partitions))).build();
    }

    private static RemoteProto.StateQuery offsets(RemoteProto.TopicPartitionRef... partitions) {
        return RemoteProto.StateQuery.newBuilder().setPartitionOffsets(
                RemoteProto.PartitionOffsetsQuery.newBuilder().addAllPartitions(List.of(partitions))).build();
    }

    private static RemoteProto.ReadStateRequest read(String id, RemoteProto.StateQuery query, RemoteProto.StateGuarantee minimum) {
        return RemoteProto.ReadStateRequest.newBuilder().setSessionId(id).setQuery(query).setMinimum(minimum).build();
    }

    private static StateSnapshot snapshot(StateQuery query, StateValue value, OptionalLong frontier, ConsistencyGuarantee guarantee) {
        return new StateSnapshot(query, new StateAnswer.Present(value), frontier, guarantee, "scripted-simulator-state");
    }

    @Test
    void c24_readingCommittedOffsetsListsACommittedPartitionLeavesAnUncommittedOneAbsentAndStatesItsGuaranteeFrontierAndProvenance() {
        backend.stateScript = request -> {
            StateQuery.CommittedOffsets query = (StateQuery.CommittedOffsets) request.query();
            Map<TopicPartition, Long> offsets = query.group().equals("g") ? Map.of(T0, 5L) : Map.of();
            return snapshot(query, new StateValue.CommittedOffsetsValue(offsets), OptionalLong.of(3), ConsistencyGuarantee.AT_LEAST_FRONTIER);
        };
        String id = open("k1").getSessionId();
        RemoteReader reader = new RemoteReader();

        RemoteProto.StateWitness committedOne = session.state.readState(
                read(id, committed("g", ref("t", 0), ref("t", 1)), RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER));
        RemoteProto.StateWitness neverCommitted = session.state.readState(
                read(id, committed("nobody"), RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER));

        assertThat(reader.witness(committedOne)).isEqualTo(RemoteReader.WitnessReading.PRESENT);
        assertThat(committedOne.getPresent().getCommittedOffsets().getOffsetsList()).as("only the committed partition is listed").hasSize(1);
        assertThat(reader.committedOffset(committedOne, "t", 0)).hasValue(5);
        assertThat(reader.committedOffset(committedOne, "t", 1)).as("no commit is absent, never zero").isEmpty();
        assertThat(reader.frontier(committedOne)).hasValue(3);
        assertThat(committedOne.getGuarantee()).isEqualTo(RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER);
        assertThat(committedOne.getProvenance()).isEqualTo("scripted-simulator-state");
        assertThat(committedOne.getQuery().getCommittedOffsets().getGroup()).as("a witness is self describing").isEqualTo("g");
        assertThat(reader.witness(neverCommitted)).isEqualTo(RemoteReader.WitnessReading.PRESENT);
        assertThat(neverCommitted.getPresent().getCommittedOffsets().getOffsetsList()).as("a group with no commit is present and empty").isEmpty();
    }

    @Test
    void c25_readingPartitionOffsetsReturnsLogStartAndHighWatermarkWithTheFrontierAndNeverAWeakerGuaranteeThanAsked() {
        backend.stateScript = request -> {
            ConsistencyGuarantee given = request.minimum() == ConsistencyGuarantee.UNORDERED
                    ? ConsistencyGuarantee.UNORDERED
                    : ConsistencyGuarantee.AT_LEAST_FRONTIER;
            return snapshot(
                    request.query(),
                    new StateValue.PartitionOffsetsValue(Map.of(
                            T0, new StateValue.PartitionOffset(0, 3, OptionalLong.empty()),
                            T1, new StateValue.PartitionOffset(2, 9, OptionalLong.of(8)))),
                    given == ConsistencyGuarantee.UNORDERED ? OptionalLong.empty() : OptionalLong.of(4),
                    given);
        };
        String id = open("k1").getSessionId();
        RemoteReader reader = new RemoteReader();

        RemoteProto.StateWitness ordered = session.state.readState(
                read(id, offsets(ref("t", 0), ref("t", 1)), RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER));
        RemoteProto.StateWitness unordered = session.state.readState(
                read(id, offsets(ref("t", 0), ref("t", 1)), RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED));

        RemoteProto.PartitionOffsetsValue.Entry zero = ordered.getPresent().getPartitionOffsets().getOffsets(0);
        RemoteProto.PartitionOffsetsValue.Entry one = ordered.getPresent().getPartitionOffsets().getOffsets(1);
        assertThat(zero.getPartition()).as("entries are in topic then partition order").isEqualTo(ref("t", 0));
        assertThat(zero.getLogStart()).isZero();
        assertThat(zero.getHighWatermark()).isEqualTo(3);
        assertThat(zero.hasLastStableOffset()).as("a last stable offset the backend did not report is not zero").isFalse();
        assertThat(one.getLogStart()).isEqualTo(2);
        assertThat(one.getLastStableOffset()).isEqualTo(8);
        assertThat(reader.meets(ordered, RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER)).isTrue();
        assertThat(reader.frontier(ordered)).hasValue(4);
        assertThat(reader.frontier(unordered)).as("a frontier the backend did not state is not stated").isEmpty();
        assertThat(unordered.getGuarantee()).isEqualTo(RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED);
        assertThat(reader.meets(unordered, RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER)).isFalse();
    }

    @Test
    void c26_aWitnessKindTheSessionDoesNotAdvertiseIsRefusedUnsupportedWithTheMissingIdsAndNeverAnEmptyWitness() {
        backend.stateScript = request -> {
            throw new BackendError.CapabilityMissing(Set.of(new CapabilityId("state.read.log")), "no log read");
        };
        String id = open("k1").getSessionId();
        RemoteProto.StateQuery log = RemoteProto.StateQuery.newBuilder().setLog(RemoteProto.LogReadQuery.newBuilder()
                .setPartition(ref("t", 0)).setMaxRecords(10).setIsolation(RemoteProto.ReadIsolation.READ_ISOLATION_READ_COMMITTED)).build();

        StatusRuntimeException refused = refusal(() -> session.state.readState(
                read(id, log, RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED)));

        assertThat(RemoteClient.kindOf(refused)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(RemoteClient.detailOf(refused).getMissingCapabilityIdsList()).containsExactly("state.read.log");
        assertThat(backend.last().isClosed()).as("a refused read leaves the cluster as it was").isFalse();
    }

    @Test
    void c27_aGuaranteeTheSessionCannotGiveIsRefusedUnsupportedWithTheMissingIdsNeverAWeakerWitness() {
        backend.stateScript = request -> {
            throw new BackendError.CapabilityMissing(
                    Set.of(new CapabilityId("state.guarantee.atomic-at-frontier")), "cannot be atomic at a frontier");
        };
        String id = open("k1").getSessionId();

        StatusRuntimeException refused = refusal(() -> session.state.readState(
                read(id, offsets(ref("t", 0)), RemoteProto.StateGuarantee.STATE_GUARANTEE_ATOMIC_AT_FRONTIER)));

        assertThat(RemoteClient.kindOf(refused)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(RemoteClient.detailOf(refused).getMissingCapabilityIdsList()).containsExactly("state.guarantee.atomic-at-frontier");
    }

    @Test
    void c28_aWitnessOfAPartitionThatDoesNotExistIsRefusedNotFoundNeverZeroOffsets() {
        backend.stateScript = request -> {
            throw new BackendError.NotFound("partition t-7 does not exist");
        };
        String id = open("k1").getSessionId();

        assertThat(refusedWith(() -> session.state.readState(
                        read(id, offsets(ref("t", 7)), RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED))))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
    }

    @Test
    void c29_afterTheSessionEndedReadingAWitnessIsRefusedAsEnded() {
        backend.stateScript = request -> {
            throw new AssertionError("an ended session must not be read");
        };
        String id = open("k1").getSessionId();
        session.sessions.closeSession(RemoteProto.CloseSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("c").build());

        assertThat(refusedWith(() -> session.state.readState(
                        read(id, offsets(ref("t", 0)), RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED))))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_SESSION_ENDED);
        assertThat(backend.stateReads.get()).isZero();
    }

    @Test
    void c30_aWitnessRequestWithoutAQueryAMinimumOrWithAnUnspecifiedOrEmptyArgumentIsRefusedAndNothingIsRead() {
        backend.stateScript = request -> {
            throw new AssertionError("an invalid request must not reach the backend");
        };
        String id = open("k1").getSessionId();
        RemoteProto.StateGuarantee any = RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED;
        List<RemoteProto.ReadStateRequest> invalid = List.of(
                RemoteProto.ReadStateRequest.newBuilder().setSessionId(id).setMinimum(any).build(),
                read(id, offsets(ref("t", 0)), RemoteProto.StateGuarantee.STATE_GUARANTEE_UNSPECIFIED),
                read(id, committed(""), any),
                read(id, offsets(), any),
                read(id, RemoteProto.StateQuery.newBuilder().setLog(RemoteProto.LogReadQuery.newBuilder()
                        .setPartition(ref("t", 0)).setMaxRecords(10)).build(), any),
                read(id, RemoteProto.StateQuery.newBuilder().setLog(RemoteProto.LogReadQuery.newBuilder()
                        .setPartition(ref("t", 0)).setIsolation(RemoteProto.ReadIsolation.READ_ISOLATION_READ_COMMITTED)).build(), any));

        for (RemoteProto.ReadStateRequest request : invalid) {
            assertThat(refusedWith(() -> session.state.readState(request))).as(request.toString())
                    .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        }
        assertThat(backend.stateReads.get()).isZero();
    }

    @Test
    void c31_aClientThatRequiresAWitnessFeatureTheHostLacksOrTalksToAHostWithoutWitnessesIsRefusedBeforeAnyReadAndB1StillWorks()
            throws IOException {
        backend.stateScript = request -> {
            throw new AssertionError("a refused read must not reach the backend");
        };
        String id = open("k1").getSessionId();
        assertThat(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList())
                .contains("witness.v1", "witness.query.committed-offsets.v1", "witness.query.partition-offsets.v1", "witness.query.log.v1");

        // A feature this host does not know is refused unsupported and names it.
        StatusRuntimeException refused = refusal(() -> session.state.readState(
                read(id, offsets(ref("t", 0)), RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED).toBuilder()
                        .addRequiredFeatures("witness.v99").build()));
        assertThat(RemoteClient.kindOf(refused)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(RemoteClient.detailOf(refused).getMissingCapabilityIdsList()).containsExactly("witness.v99");
        assertThat(backend.stateReads.get()).isZero();

        // A host of the B1 surface only does not advertise the feature, refuses a client that requires it on every call,
        // does not serve the service, and serves every B1 call to a client that does not.
        startWith(HostLimits.defaults(), false);
        assertThat(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList())
                .noneMatch(feature -> feature.startsWith("witness."));
        assertThat(refusedWith(() -> principal.host.getCapabilities(
                        RemoteProto.GetCapabilitiesRequest.newBuilder().addRequiredFeatures("witness.v1").build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(refusedWith(() -> principal.sessions.createSession(
                        RemoteClient.create("k1", SESSION).addRequiredFeatures("witness.v1").build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        String b1 = open("k2").getSessionId();
        assertThat(session.events.await(RemoteProto.AwaitRequest.newBuilder().setSessionId(b1).setFromStart(true).setTimeoutMillis(20).build())
                        .getResultCase()).isEqualTo(RemoteProto.AwaitResponse.ResultCase.TIMED_OUT);
        StatusRuntimeException notServed = refusal(() -> session.state.readState(
                read(b1, offsets(ref("t", 0)), RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED)));
        assertThat(notServed.getStatus().getCode()).isEqualTo(io.grpc.Status.Code.UNIMPLEMENTED);
        assertThat(session.sessions.finishSession(RemoteProto.FinishSessionRequest.newBuilder().setSessionId(b1).setIdempotencyKey("f").build())
                        .getState()).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
    }

    @Test
    void c32_readingAWitnessIsAReadItCreatesNoOperationRecordAndTakesNoConflictBoundary() throws IOException {
        startWith(HostLimits.defaults().withMaxOperationRecordsPerSession(1));
        backend.stateScript = request -> snapshot(
                request.query(), new StateValue.PartitionOffsetsValue(Map.of(T0, new StateValue.PartitionOffset(0, 1, OptionalLong.empty()))),
                OptionalLong.empty(), ConsistencyGuarantee.UNORDERED);
        String id = open("k1").getSessionId();

        for (int i = 0; i < 5; i++) {
            session.state.readState(read(id, offsets(ref("t", 0)), RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED));
        }

        // With a cap of one record, a finish is refused once a record has been used: reads left the one slot free.
        RemoteProto.Operation finished = session.sessions.finishSession(
                RemoteProto.FinishSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("f").build());
        assertThat(finished.getState()).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.stateReads.get()).isEqualTo(5);
        assertThat(refusedWith(() -> session.operations.get(RemoteProto.GetOperationRequest.newBuilder()
                        .setSessionId(id).setIdempotencyKey("read-1").build())))
                .as("a read has no key and no record").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
    }

    @Test
    void c33_anUnsupportedOrUnavailableWitnessIsNeverReadAsPresentEmptyOrZeroAndAnUnsetOrUnknownAnswerValueOrGuaranteeIsUnrecognised() {
        RemoteReader reader = new RemoteReader();
        RemoteProto.StateWitness unsupported = RemoteProto.StateWitness.newBuilder()
                .setUnsupported(RemoteProto.StateRefusal.newBuilder().setReason("a group type the backend does not model"))
                .setGuarantee(RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED).setProvenance("p").build();
        RemoteProto.StateWitness unavailable = RemoteProto.StateWitness.newBuilder()
                .setUnavailable(RemoteProto.StateRefusal.newBuilder().setReason("a transition"))
                .setGuarantee(RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED).setProvenance("p").build();
        RemoteProto.StateWitness noAnswer = RemoteProto.StateWitness.newBuilder()
                .setGuarantee(RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED).build();
        RemoteProto.StateWitness futureAnswer = RemoteProto.StateWitness.newBuilder()
                .setGuarantee(RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED)
                .setUnknownFields(UnknownFieldSet.newBuilder()
                        .addField(30, UnknownFieldSet.Field.newBuilder().addLengthDelimited(ByteString.EMPTY).build()).build())
                .build();
        RemoteProto.StateWitness presentWithNoValue = RemoteProto.StateWitness.newBuilder()
                .setPresent(RemoteProto.StateValue.getDefaultInstance()).setGuarantee(RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED).build();
        RemoteProto.StateWitness futureGuarantee = RemoteProto.StateWitness.newBuilder()
                .setPresent(RemoteProto.StateValue.newBuilder().setCommittedOffsets(RemoteProto.CommittedOffsetsValue.getDefaultInstance()))
                .setGuaranteeValue(77).build();
        RemoteProto.StateWitness unspecifiedGuarantee = RemoteProto.StateWitness.newBuilder()
                .setPresent(RemoteProto.StateValue.newBuilder().setCommittedOffsets(RemoteProto.CommittedOffsetsValue.getDefaultInstance())).build();

        assertThat(reader.witness(unsupported)).isEqualTo(RemoteReader.WitnessReading.UNSUPPORTED);
        assertThat(reader.witness(unavailable)).isEqualTo(RemoteReader.WitnessReading.UNAVAILABLE);
        assertThat(unsupported.hasPresent() || unavailable.hasPresent()).as("neither carries a value to mistake for an empty one").isFalse();
        assertThat(reader.committedOffset(unsupported, "t", 0)).as("not zero, not absent-as-a-fact: no value at all").isEmpty();
        for (RemoteProto.StateWitness bad : List.of(noAnswer, futureAnswer, presentWithNoValue, futureGuarantee, unspecifiedGuarantee)) {
            assertThat(reader.witness(bad)).as(bad.toString()).isEqualTo(RemoteReader.WitnessReading.UNRECOGNISED);
            assertThat(reader.meets(bad, RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED)).as("never satisfies " + bad).isFalse();
        }
        assertThat(RemoteProto.StateWitness.newBuilder().setGuaranteeValue(77).build().getGuarantee())
                .isEqualTo(RemoteProto.StateGuarantee.UNRECOGNIZED);
    }

    @Test
    void c34_aFrontierThatIsNotSetIsNotZeroAndGivesOnlyUnorderedAPartitionWithNoCommitIsAbsentAndANullKeyIsNotAnEmptyOne() {
        RemoteReader reader = new RemoteReader();
        RemoteProto.StateWitness frontierless = RemoteProto.StateWitness.newBuilder()
                .setPresent(RemoteProto.StateValue.newBuilder().setCommittedOffsets(RemoteProto.CommittedOffsetsValue.newBuilder()
                        .addOffsets(RemoteProto.CommittedOffsetsValue.Entry.newBuilder().setPartition(ref("t", 0)).setOffset(0))))
                .setGuarantee(RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED).setProvenance("p").build();
        RemoteProto.StateWitness frontierAtZero = frontierless.toBuilder()
                .setGuarantee(RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER).setFrontier(0).build();
        RemoteProto.StateWitness claimsOrderWithoutAFrontier = frontierless.toBuilder()
                .setGuarantee(RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER).build();
        RemoteProto.LogValue.Record nullKey = RemoteProto.LogValue.Record.newBuilder().setOffset(0).setValue(ByteString.copyFromUtf8("v")).build();
        RemoteProto.LogValue.Record emptyKey = nullKey.toBuilder().setKey(ByteString.EMPTY).build();

        assertThat(frontierless.hasFrontier()).isFalse();
        assertThat(reader.frontier(frontierless)).as("not stated is not zero").isEmpty();
        assertThat(reader.frontier(frontierAtZero)).as("a stated zero is a stated zero").hasValue(0);
        assertThat(reader.meets(frontierless, RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED)).isTrue();
        assertThat(reader.meets(frontierless, RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER)).isFalse();
        assertThat(reader.meets(frontierAtZero, RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER)).isTrue();
        assertThat(reader.witness(claimsOrderWithoutAFrontier)).as("an ordering claimed with no frontier is malformed")
                .isEqualTo(RemoteReader.WitnessReading.UNRECOGNISED);
        assertThat(reader.committedOffset(frontierless, "t", 0)).as("a commit of zero is a commit").hasValue(0);
        assertThat(reader.committedOffset(frontierless, "t", 1)).as("no commit is absent, not zero").isEmpty();
        assertThat(nullKey.hasKey()).isFalse();
        assertThat(emptyKey.hasKey()).isTrue();
    }

    // ---- witnesses: what the catalogue does not pin because only a scripted backend can produce it -------------------------

    @Test
    void anUnsupportedOrUnavailableAnswerOfTheBackendStaysDistinctOnTheWireAndALogKeepsNullApartFromEmpty() {
        String id = open("k1").getSessionId();
        backend.stateScript = request -> new StateSnapshot(
                request.query(), new StateAnswer.Unsupported("a group type the backend does not model"), OptionalLong.empty(),
                ConsistencyGuarantee.UNORDERED, "scripted");
        RemoteProto.StateWitness unsupported = session.state.readState(
                read(id, committed("g"), RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED));
        backend.stateScript = request -> new StateSnapshot(
                request.query(), new StateAnswer.Unavailable("a transition"), OptionalLong.empty(), ConsistencyGuarantee.UNORDERED, "scripted");
        RemoteProto.StateWitness unavailable = session.state.readState(
                read(id, committed("g"), RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED));
        backend.stateScript = request -> snapshot(
                request.query(),
                new StateValue.LogValue(0, 3, List.of(
                        new StateValue.LogRecord(0, null, "a".getBytes()),
                        new StateValue.LogRecord(1, new byte[0], null),
                        new StateValue.LogRecord(2, "k".getBytes(), new byte[0])), false),
                OptionalLong.of(1), ConsistencyGuarantee.AT_LEAST_FRONTIER);
        RemoteProto.StateWitness log = session.state.readState(read(id, RemoteProto.StateQuery.newBuilder().setLog(
                RemoteProto.LogReadQuery.newBuilder().setPartition(ref("t", 0)).setMaxRecords(2)
                        .setIsolation(RemoteProto.ReadIsolation.READ_ISOLATION_READ_UNCOMMITTED)).build(),
                RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER));

        assertThat(unsupported.getAnswerCase()).isEqualTo(RemoteProto.StateWitness.AnswerCase.UNSUPPORTED);
        assertThat(unsupported.getUnsupported().getReason()).contains("group type");
        assertThat(unavailable.getAnswerCase()).isEqualTo(RemoteProto.StateWitness.AnswerCase.UNAVAILABLE);
        RemoteProto.LogValue value = log.getPresent().getLog();
        assertThat(value.getComplete()).as("a read that stopped at its bound is not complete").isFalse();
        assertThat(value.getEnd()).isEqualTo(3);
        assertThat(value.getRecords(0).hasKey()).isFalse();
        assertThat(value.getRecords(0).getValue().toStringUtf8()).isEqualTo("a");
        assertThat(value.getRecords(1).hasKey()).as("an empty key is a key").isTrue();
        assertThat(value.getRecords(1).hasValue()).as("a null value is not an empty one").isFalse();
        assertThat(value.getRecords(2).hasValue()).isTrue();
    }

    @Test
    void aWitnessTooLargeForAMessageIsRefusedResourceExhaustedNeverShortened() throws IOException {
        startWith(HostLimits.defaults().withMaxWitnessBytes(200));
        String id = open("k1").getSessionId();
        backend.stateScript = request -> snapshot(
                request.query(),
                new StateValue.LogValue(0, 1, List.of(new StateValue.LogRecord(0, null, new byte[1000])), true),
                OptionalLong.empty(), ConsistencyGuarantee.UNORDERED);

        assertThat(refusedWith(() -> session.state.readState(read(id, RemoteProto.StateQuery.newBuilder().setLog(
                        RemoteProto.LogReadQuery.newBuilder().setPartition(ref("t", 0)).setMaxRecords(1)
                                .setIsolation(RemoteProto.ReadIsolation.READ_ISOLATION_READ_UNCOMMITTED)).build(),
                        RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED))))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_RESOURCE_EXHAUSTED);
    }

    @Test
    void aBackendThatAnswersADifferentQuestionOrGivesAWeakerGuaranteeThanAskedIsAnInfrastructureFailureNeverAWitness() {
        String id = open("k1").getSessionId();
        backend.stateScript = request -> snapshot(
                request.query(), new StateValue.PartitionOffsetsValue(Map.of(T0, new StateValue.PartitionOffset(0, 1, OptionalLong.empty()))),
                OptionalLong.empty(), ConsistencyGuarantee.UNORDERED);
        assertThat(refusedWith(() -> session.state.readState(
                        read(id, offsets(ref("t", 0)), RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER))))
                .as("a weaker witness than the one asked for").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INFRASTRUCTURE);

        backend.stateScript = request -> snapshot(
                new StateQuery.PartitionOffsets(Set.of(T1)),
                new StateValue.PartitionOffsetsValue(Map.of(T1, new StateValue.PartitionOffset(0, 1, OptionalLong.empty()))),
                OptionalLong.empty(), ConsistencyGuarantee.UNORDERED);
        assertThat(refusedWith(() -> session.state.readState(
                        read(id, offsets(ref("t", 0)), RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED))))
                .as("the answer to another question").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INFRASTRUCTURE);
    }

    @Test
    void aWitnessIsReadOnlyWithTheSessionCredentialAndAWrongOneIsTheUnknownSessionRefusal() {
        backend.stateScript = request -> {
            throw new AssertionError("an unauthorised read must not reach the backend");
        };
        String id = open("k1").getSessionId();

        RemoteProto.ReadStateRequest request = read(id, offsets(ref("t", 0)), RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED);
        assertThat(refusedWith(() -> principal.state.readState(request))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        assertThat(refusedWith(() -> new RemoteClient(channel, null).state.readState(request)))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNAUTHENTICATED);
        assertThat(refusedWith(() -> session.state.readState(request.toBuilder().setHostInstanceId("another").build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_HOST_RESTARTED);
    }

    // ---- C35 .. C55: faults (B5) ----------------------------------------------------------------------------------

    /** A before-apply rule on the first Produce of t-0 that answers MESSAGE_TOO_LARGE, the one the real sidecar proves. */
    private static RemoteProto.FaultRuleSpec returnsError(String ruleId) {
        return RemoteProto.FaultRuleSpec.newBuilder()
                .setRuleId(ruleId)
                .setSelector(produceOfT0())
                .setPhase(RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY)
                .setAction(RemoteProto.FaultAction.newBuilder()
                        .setReturnError(RemoteProto.ReturnErrorAction.newBuilder().setErrorCode(10)))
                .build();
    }

    /** The loss of the acknowledgment of an applied Produce: a disconnect after the request was applied. */
    private static RemoteProto.FaultRuleSpec losesTheAcknowledgment(String ruleId) {
        return RemoteProto.FaultRuleSpec.newBuilder()
                .setRuleId(ruleId)
                .setSelector(produceOfT0())
                .setPhase(RemoteProto.RequestPhase.REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE)
                .setAction(RemoteProto.FaultAction.newBuilder()
                        .setDisconnectConnection(RemoteProto.DisconnectConnectionAction.getDefaultInstance()))
                .build();
    }

    private static RemoteProto.FaultRuleSpec observes(String ruleId) {
        return RemoteProto.FaultRuleSpec.newBuilder()
                .setRuleId(ruleId)
                .setSelector(produceOfT0())
                .setPhase(RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY)
                .setAction(RemoteProto.FaultAction.newBuilder().setObserve(RemoteProto.ObserveAction.getDefaultInstance()))
                .build();
    }

    private static RemoteProto.FaultSelector produceOfT0() {
        return RemoteProto.FaultSelector.newBuilder()
                .setApiKey(0).setTopic("t").setPartition(0).setOccurrence(1)
                .setScope(RemoteProto.OccurrenceScope.OCCURRENCE_SCOPE_CLUSTER)
                .build();
    }

    private RemoteProto.Operation arm(String sessionId, String key, RemoteProto.FaultRuleSpec rule) {
        return session.faults.armFault(
                RemoteProto.ArmFaultRequest.newBuilder().setSessionId(sessionId).setIdempotencyKey(key).setRule(rule).build());
    }

    private RemoteProto.Operation disarm(String sessionId, String key, String ruleId) {
        return session.faults.disarmFault(RemoteProto.DisarmFaultRequest.newBuilder()
                .setSessionId(sessionId).setIdempotencyKey(key).setRuleId(ruleId).build());
    }

    private RemoteProto.Operation disarmAll(String sessionId, String key) {
        return session.faults.disarmAllFaults(
                RemoteProto.DisarmAllFaultsRequest.newBuilder().setSessionId(sessionId).setIdempotencyKey(key).build());
    }

    private RemoteProto.WaitFaultResponse waitFor(
            String sessionId, String ruleId, RemoteProto.FaultWaitKind kind, long millis) {
        return session.faults.waitFault(RemoteProto.WaitFaultRequest.newBuilder()
                .setSessionId(sessionId).setRuleId(ruleId).setKind(kind).setTimeoutMillis((int) millis).build());
    }

    private RemoteProto.FaultStatus statusOf(String sessionId, String ruleId) {
        return session.faults.getFault(RemoteProto.GetFaultRequest.newBuilder().setSessionId(sessionId).setRuleId(ruleId).build());
    }

    private List<String> armedIn(String sessionId) {
        return session.faults.listFaults(RemoteProto.ListFaultsRequest.newBuilder().setSessionId(sessionId).build())
                .getArmedRuleIdsList();
    }

    /** A session of a backend that honours the Produce faults of the real sidecar. */
    private String openWithFaults(String key) {
        backend.faultsAdvertised = true;
        return open(key).getSessionId();
    }

    private static RemoteProto.OperationState stateOf(RemoteProto.Operation operation) {
        return operation.getState();
    }

    @Test
    void c35_armingAFaultReturnsItsRuleIdAndAReplayCursorAndTheBackendHoldsExactlyTheRuleThatWasSent() throws Exception {
        String id = openWithFaults("k1");

        RemoteProto.Operation armed = arm(id, "a1", returnsError("r1"));

        assertThat(stateOf(armed)).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(armed.getResultCase()).isEqualTo(RemoteProto.Operation.ResultCase.ARM_FAULT);
        assertThat(armed.getArmFault().getRuleId()).isEqualTo("r1");
        assertThat(armed.getArmFault().getReplayCursor()).as("observation was negotiated").isNotEmpty();
        // The backend holds the rule exactly as it was sent: nothing weaker, nothing defaulted.
        var held = backend.last().ruleOf("r1");
        assertThat(held).isNotNull();
        assertThat(held.phase()).isEqualTo(studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_APPLY);
        assertThat(held.action()).isEqualTo(new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.ReturnError(
                studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode.of(10)));
        assertThat(held.selector().api().value()).isZero();
        assertThat(held.selector().topic()).contains("t");
        assertThat(held.selector().partition()).contains(0);
        assertThat(held.selector().occurrence().nth()).isEqualTo(1);
        // It is in the ledger, armed, with nothing seen yet.
        assertThat(armedIn(id)).containsExactly("r1");
        RemoteProto.FaultStatus status = statusOf(id, "r1");
        assertThat(status.getState()).isEqualTo(RemoteProto.FaultState.FAULT_STATE_ARMED);
        assertThat(status.getHits()).isZero();
        assertThat(status.getApplied()).isZero();
        // The cursor names the rule's RuleArmed event: a subscription from it delivers that event first.
        RemoteClient.Stream stream = new RemoteClient.Stream();
        session.eventsAsync.subscribe(RemoteProto.SubscribeRequest.newBuilder()
                .setSessionId(id).setResumeCursor(armed.getArmFault().getReplayCursor()).build(), stream.observer());
        assertThat(stream.next(5000).getMessageCase()).isEqualTo(RemoteProto.SubscribeResponse.MessageCase.SUBSCRIBED);
        RemoteProto.SubscribeResponse first = stream.next(5000);
        assertThat(first.getEvent().getType()).isEqualTo("rule-armed");
        assertThat(first.getEvent().getRuleArmed().getRuleId()).isEqualTo("r1");
    }

    @Test
    void c36_aRetriedArmWithTheSameKeyAndRequestReturnsTheRecordedOperationAndArmsOnceAndADifferentRequestIsRefused() {
        String id = openWithFaults("k1");

        RemoteProto.Operation first = arm(id, "a1", returnsError("r1"));
        RemoteProto.Operation retry = session.faults.armFault(RemoteProto.ArmFaultRequest.newBuilder()
                .setSessionId(id).setIdempotencyKey("a1").setRule(returnsError("r1"))
                .addRequiredFeatures("fault.v1").setHostInstanceId(host.hostInstanceId()).build());
        RemoteProto.Operation reconciled = session.operations.get(RemoteProto.GetOperationRequest.newBuilder()
                .setSessionId(id).setIdempotencyKey("a1").build());

        assertThat(retry).isEqualTo(first);
        assertThat(reconciled).as("Operation.Get reconciles a lost acknowledgment").isEqualTo(first);
        assertThat(backend.arms.get()).as("the retry never executed twice").isEqualTo(1);
        assertThat(refusedWith(() -> arm(id, "a1", losesTheAcknowledgment("r1"))))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
        assertThat(refusedWith(() -> disarm(id, "a1", "r1")))
                .as("another command's key is not reusable").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
        assertThat(backend.arms.get()).isEqualTo(1);
        assertThat(backend.disarms.get()).isZero();
    }

    @Test
    void c37_waitingForAFaultFindsAnEventThatPrecededTheCallAndOneThatArrivesDuringIt() throws Exception {
        String id = openWithFaults("k1");
        arm(id, "a1", returnsError("r1"));
        backend.last().matchedAndApplied("r1", studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_APPLY, "return-error");

        // It fired BEFORE the wait was issued: the wait replays from the arming cursor and finds it.
        RemoteProto.WaitFaultResponse fired = waitFor(id, "r1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_FIRED, 10_000);
        RemoteProto.WaitFaultResponse matched = waitFor(id, "r1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_MATCHED, 10_000);

        assertThat(fired.getResultCase()).isEqualTo(RemoteProto.WaitFaultResponse.ResultCase.FIRED);
        assertThat(fired.getFired().getType()).isEqualTo("fault-applied");
        assertThat(fired.getFired().getFaultApplied().getRuleId()).isEqualTo("r1");
        assertThat(fired.getFired().getFaultApplied().getPhase()).isEqualTo(RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY);
        assertThat(matched.getResultCase()).isEqualTo(RemoteProto.WaitFaultResponse.ResultCase.FIRED);
        assertThat(matched.getFired().getType()).isEqualTo("rule-matched");
        RemoteProto.FaultStatus status = statusOf(id, "r1");
        assertThat(status.getState()).isEqualTo(RemoteProto.FaultState.FAULT_STATE_APPLIED);
        assertThat(status.getHits()).isEqualTo(1);
        assertThat(status.getApplied()).isEqualTo(1);

        // It fires DURING a wait on a second rule: nothing is lost whichever side of the call the event falls on.
        arm(id, "a2", returnsError("r2"));
        Future<RemoteProto.WaitFaultResponse> waiting = threads.submit(
                () -> waitFor(id, "r2", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_FIRED, 10_000));
        backend.last().matchedAndApplied("r2", studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_APPLY, "return-error");
        assertThat(waiting.get(15, TimeUnit.SECONDS).getResultCase()).isEqualTo(RemoteProto.WaitFaultResponse.ResultCase.FIRED);
    }

    @Test
    void c38_aWaitThatTimesOutSaysNothingAboutAbsenceAndOnlyACompleteTraceShowsTheRuleNeverMatched() {
        String id = openWithFaults("k1");
        arm(id, "a1", returnsError("r1"));
        backend.last().request();

        RemoteProto.WaitFaultResponse waited = waitFor(id, "r1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_FIRED, 200);

        assertThat(waited.getResultCase()).as("a timeout is not a fire, and it is not a pass").isEqualTo(RemoteProto.WaitFaultResponse.ResultCase.TIMED_OUT);
        assertThat(waited.getTimedOut().getHits()).isZero();
        assertThat(statusOf(id, "r1").getState()).as("nothing was seen, which is not 'never'").isEqualTo(RemoteProto.FaultState.FAULT_STATE_ARMED);
        // The negative claim rests on the completed trace: the rule was armed, and nothing of it matched or applied.
        RemoteProto.Operation finished = session.sessions.finishSession(
                RemoteProto.FinishSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("f").build());
        assertThat(finished.getFinishSession().getTraceCase()).isEqualTo(RemoteProto.FinishSessionResult.TraceCase.COMPLETE);
        List<RemoteProto.ObservedEvent> events = finished.getFinishSession().getComplete().getEventsList();
        assertThat(events).anyMatch(e -> e.hasRuleArmed() && e.getRuleArmed().getRuleId().equals("r1"));
        assertThat(events).noneMatch(e -> e.hasRuleMatched() && e.getRuleMatched().getRuleId().equals("r1"));
        assertThat(events).noneMatch(e -> e.hasFaultApplied() && e.getFaultApplied().getRuleId().equals("r1"));
    }

    @Test
    void c39_anObserveOnlyRuleIsMatchedNeverAppliedAndItsFiredWaitIsSatisfiedByTheMatch() {
        String id = openWithFaults("k1");
        arm(id, "a1", observes("r1"));
        backend.last().matched("r1");

        RemoteProto.WaitFaultResponse fired = waitFor(id, "r1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_FIRED, 10_000);

        assertThat(fired.getResultCase()).isEqualTo(RemoteProto.WaitFaultResponse.ResultCase.FIRED);
        assertThat(fired.getFired().getType()).isEqualTo("rule-matched");
        RemoteProto.FaultStatus status = statusOf(id, "r1");
        assertThat(status.getState()).as("nothing was applied, so it is never APPLIED").isEqualTo(RemoteProto.FaultState.FAULT_STATE_MATCHED);
        assertThat(status.getHits()).isEqualTo(1);
        assertThat(status.getApplied()).isZero();
    }

    @Test
    void c40_disarmingARuleRemovesItFromTheBackendAndTheLedgerAndIsIdempotent() {
        String id = openWithFaults("k1");
        arm(id, "a1", returnsError("r1"));

        RemoteProto.Operation disarmed = disarm(id, "d1", "r1");

        assertThat(stateOf(disarmed)).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(disarmed.getResultCase()).isEqualTo(RemoteProto.Operation.ResultCase.DISARM_FAULT);
        assertThat(disarmed.getDisarmFault().getRuleId()).isEqualTo("r1");
        assertThat(backend.last().armedRules()).isEmpty();
        assertThat(armedIn(id)).isEmpty();
        assertThat(statusOf(id, "r1").getState()).isEqualTo(RemoteProto.FaultState.FAULT_STATE_DISARMED);
        assertThat(disarm(id, "d1", "r1")).as("the same key returns the record").isEqualTo(disarmed);
        assertThat(stateOf(disarm(id, "d2", "r1"))).as("a disarm once it has succeeded is idempotent")
                .isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.disarms.get()).as("the backend was asked once").isEqualTo(1);
    }

    @Test
    void c41_disarmingEverythingLeavesNothingArmedAndReportsWhatItDisarmedWithNoResidual() {
        String id = openWithFaults("k1");
        arm(id, "a1", returnsError("r1"));
        arm(id, "a2", losesTheAcknowledgment("r2"));
        arm(id, "a3", observes("r3"));

        RemoteProto.Operation all = disarmAll(id, "x1");

        assertThat(stateOf(all)).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(all.getResultCase()).isEqualTo(RemoteProto.Operation.ResultCase.DISARM_ALL_FAULTS);
        assertThat(all.getDisarmAllFaults().getDisarmedList()).containsExactlyInAnyOrder("r1", "r2", "r3");
        assertThat(all.getDisarmAllFaults().getResidualList()).isEmpty();
        assertThat(backend.last().armedRules()).isEmpty();
        assertThat(armedIn(id)).isEmpty();
        // A second one, under a new key, has nothing to do and says so.
        RemoteProto.Operation again = disarmAll(id, "x2");
        assertThat(again.getDisarmAllFaults().getDisarmedList()).isEmpty();
        assertThat(again.getDisarmAllFaults().getResidualList()).isEmpty();
        assertThat(disarmAll(id, "x1")).as("the same key returns the record").isEqualTo(all);
    }

    @Test
    void c42_aBeforeApplyFaultIsArmedFiresIsWitnessedAsNotAppliedAndTheFinishedTraceShowsItsWholeLifeAndNothingStaysArmed() {
        String id = openWithFaults("k1");
        // The log of t-0 stays empty: the request was refused before it was applied.
        backend.stateScript = request -> snapshot(request.query(),
                new StateValue.PartitionOffsetsValue(Map.of(T0, new StateValue.PartitionOffset(0, 0, OptionalLong.empty()))),
                OptionalLong.of(5), ConsistencyGuarantee.AT_LEAST_FRONTIER);

        arm(id, "a1", returnsError("r1"));
        // The workload's Produce arrives: the rule matches it and answers before the request is applied.
        backend.last().matchedAndApplied("r1", studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_APPLY, "return-error");
        RemoteProto.WaitFaultResponse fired = waitFor(id, "r1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_FIRED, 10_000);
        RemoteProto.StateWitness witness = session.state.readState(
                read(id, offsets(ref("t", 0)), RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER));
        RemoteProto.Operation cleaned = disarmAll(id, "x1");
        RemoteProto.Operation finished = session.sessions.finishSession(
                RemoteProto.FinishSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("f").build());

        assertThat(fired.getResultCase()).isEqualTo(RemoteProto.WaitFaultResponse.ResultCase.FIRED);
        assertThat(witness.getPresent().getPartitionOffsets().getOffsets(0).getHighWatermark())
                .as("not applied: the log did not grow").isZero();
        assertThat(cleaned.getDisarmAllFaults().getResidualList()).isEmpty();
        assertThat(backend.last().armedRules()).as("nothing is left armed").isEmpty();
        assertThat(finished.getFinishSession().getTraceCase()).isEqualTo(RemoteProto.FinishSessionResult.TraceCase.COMPLETE);
        List<RemoteProto.ObservedEvent> events = finished.getFinishSession().getComplete().getEventsList();
        assertThat(events).anyMatch(e -> e.hasRuleArmed() && e.getRuleArmed().getRuleId().equals("r1"));
        assertThat(events).anyMatch(e -> e.hasRuleMatched() && e.getRuleMatched().getRuleId().equals("r1"));
        assertThat(events).filteredOn(e -> e.hasFaultApplied() && e.getFaultApplied().getRuleId().equals("r1"))
                .singleElement().satisfies(e -> assertThat(e.getFaultApplied().getPhase())
                        .isEqualTo(RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY));
        assertThat(witness.hasFrontier()).isTrue();
        assertThat(witness.getFrontier()).as("the witness is placed against the trace by its frontier").isGreaterThanOrEqualTo(1);
    }

    @Test
    void c43_anAfterApplyLossOfTheAcknowledgmentIsWitnessedAsAppliedAndTheFinishedTraceShowsTheAfterApplyPhase() {
        String id = openWithFaults("k1");
        // The request was applied before its acknowledgment was lost: the log of t-0 holds the record.
        backend.stateScript = request -> snapshot(request.query(),
                new StateValue.PartitionOffsetsValue(Map.of(T0, new StateValue.PartitionOffset(0, 1, OptionalLong.empty()))),
                OptionalLong.of(5), ConsistencyGuarantee.AT_LEAST_FRONTIER);

        arm(id, "a1", losesTheAcknowledgment("r1"));
        backend.last().matchedAndApplied(
                "r1", studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.AFTER_APPLY_BEFORE_RESPONSE, "disconnect");
        RemoteProto.WaitFaultResponse fired = waitFor(id, "r1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_FIRED, 10_000);
        RemoteProto.StateWitness witness = session.state.readState(
                read(id, offsets(ref("t", 0)), RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER));
        RemoteProto.Operation cleaned = disarmAll(id, "x1");
        RemoteProto.Operation finished = session.sessions.finishSession(
                RemoteProto.FinishSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("f").build());

        assertThat(fired.getFired().getFaultApplied().getPhase())
                .isEqualTo(RemoteProto.RequestPhase.REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE);
        assertThat(witness.getPresent().getPartitionOffsets().getOffsets(0).getHighWatermark())
                .as("applied: the log holds the record whose acknowledgment was lost").isEqualTo(1);
        assertThat(cleaned.getDisarmAllFaults().getResidualList()).isEmpty();
        assertThat(backend.last().armedRules()).isEmpty();
        List<RemoteProto.ObservedEvent> events = finished.getFinishSession().getComplete().getEventsList();
        assertThat(events).filteredOn(e -> e.hasFaultApplied() && e.getFaultApplied().getRuleId().equals("r1"))
                .singleElement().satisfies(e -> assertThat(e.getFaultApplied().getPhase())
                        .isEqualTo(RemoteProto.RequestPhase.REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE));
    }

    @Test
    void c171_anAfterApplyTypedErrorLeavesTheRecordAppliedOnceWhenTheIdempotentClientRetriesAndTheTraceShowsBothRequests() {
        String id = openWithFaults("k1");
        // The batch was appended once: the retry of the same producer identity and sequence did not duplicate it.
        backend.stateScript = request -> snapshot(request.query(),
                new StateValue.PartitionOffsetsValue(Map.of(T0, new StateValue.PartitionOffset(0, 1, OptionalLong.empty()))),
                OptionalLong.of(5), ConsistencyGuarantee.AT_LEAST_FRONTIER);
        RemoteProto.FaultRuleSpec rule = returnsError("r1").toBuilder()
                .setPhase(RemoteProto.RequestPhase.REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE)
                .setAction(RemoteProto.FaultAction.newBuilder()
                        .setReturnError(RemoteProto.ReturnErrorAction.newBuilder().setErrorCode(20)))
                .build();

        RemoteProto.Operation armed = arm(id, "a1", rule);
        // The cell is one the session advertises: nothing is refused, and the backend holds the rule as it was sent.
        assertThat(stateOf(armed)).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        var held = backend.last().ruleOf("r1");
        assertThat(held.phase()).isEqualTo(studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.AFTER_APPLY_BEFORE_RESPONSE);
        assertThat(held.action()).isEqualTo(new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.ReturnError(
                studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode.of(20)));

        backend.last().matchedAndApplied(
                "r1", studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.AFTER_APPLY_BEFORE_RESPONSE, "return-error");
        RemoteProto.WaitFaultResponse fired = waitFor(id, "r1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_FIRED, 10_000);
        RemoteProto.StateWitness witness = session.state.readState(
                read(id, offsets(ref("t", 0)), RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER));
        RemoteProto.Operation cleaned = disarmAll(id, "x1");
        RemoteProto.Operation finished = session.sessions.finishSession(
                RemoteProto.FinishSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("f").build());

        assertThat(fired.getFired().getFaultApplied().getPhase())
                .isEqualTo(RemoteProto.RequestPhase.REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE);
        assertThat(witness.getPresent().getPartitionOffsets().getOffsets(0).getHighWatermark())
                .as("applied once: the log holds the batch a single time").isEqualTo(1);
        assertThat(cleaned.getDisarmAllFaults().getResidualList()).isEmpty();
        assertThat(backend.last().armedRules()).isEmpty();
        List<RemoteProto.ObservedEvent> events = finished.getFinishSession().getComplete().getEventsList();
        assertThat(events).filteredOn(e -> e.hasFaultApplied() && e.getFaultApplied().getRuleId().equals("r1"))
                .singleElement().satisfies(e -> {
                    assertThat(e.getFaultApplied().getPhase())
                            .isEqualTo(RemoteProto.RequestPhase.REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE);
                    assertThat(e.getFaultApplied().getActionKind()).isEqualTo("return-error");
                });
    }

    // ---- C145, C146: partial errors ------------------------------------------------------------------------

    private static RemoteProto.FaultRuleSpec partialError(String ruleId, RemoteProto.RequestPhase phase, Integer code) {
        RemoteProto.ReturnPartitionErrorAction.Builder action = RemoteProto.ReturnPartitionErrorAction.newBuilder();
        if (code != null) {
            action.setErrorCode(code);
        }
        return RemoteProto.FaultRuleSpec.newBuilder()
                .setRuleId(ruleId)
                .setSelector(produceOfT0())
                .setPhase(phase)
                .setAction(RemoteProto.FaultAction.newBuilder().setReturnPartitionError(action))
                .build();
    }

    @Test
    void c145_aPartialErrorIsArmedOnlyBeforeApplyWithAStatedCodeAndTheBackendHoldsExactlyTheRuleThatWasSent() {
        String id = openWithFaults("k1");

        assertThat(refusedWith(() -> arm(id, "a1", partialError("p1", RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY, null))))
                .as("an unstated code (0 is a real code)").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> arm(id, "a2",
                        partialError("p2", RemoteProto.RequestPhase.REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE, 10))))
                .as("a phase after the request took effect").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertNoRecord(id, "a1");
        assertNoRecord(id, "a2");

        RemoteProto.Operation armed = arm(id, "a3", partialError("p3", RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY, 10));
        assertThat(stateOf(armed)).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        var held = backend.last().ruleOf("p3");
        assertThat(held.action()).isEqualTo(new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.ReturnPartitionError(
                studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode.of(10)));
        assertThat(held.phase()).isEqualTo(studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_APPLY);

        assertThat(refusedWith(() -> arm(id, "a4", partialError("p4", RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY, 4242))))
                .as("a code the session does not advertise").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertNoRecord(id, "a4");
    }

    @Test
    void c146_aPartialErrorFailsOnlyTheSelectedPartitionOfOneRequestAWitnessShowsOnlyTheOtherWasAppliedAndTheTraceShowsTheFault() {
        String id = openWithFaults("k1");
        // Partition 0 was not applied and partition 1 was: the high watermark of the first is 0, of the second 1.
        backend.stateScript = request -> snapshot(request.query(),
                new StateValue.PartitionOffsetsValue(Map.of(
                        T0, new StateValue.PartitionOffset(0, 0, OptionalLong.empty()),
                        new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition("t", 1),
                        new StateValue.PartitionOffset(0, 1, OptionalLong.empty()))),
                OptionalLong.of(5), ConsistencyGuarantee.AT_LEAST_FRONTIER);

        arm(id, "a1", partialError("p1", RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY, 10));
        backend.last().matchedAndApplied(
                "p1", studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_APPLY, "return-partition-error");
        RemoteProto.WaitFaultResponse fired = waitFor(id, "p1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_FIRED, 10_000);
        RemoteProto.StateWitness witness = session.state.readState(
                read(id, offsets(ref("t", 0), ref("t", 1)), RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER));
        RemoteProto.Operation cleaned = disarmAll(id, "x1");
        RemoteProto.Operation finished = session.sessions.finishSession(
                RemoteProto.FinishSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("f").build());

        assertThat(fired.getFired().getFaultApplied().getPhase()).isEqualTo(RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY);
        var entries = witness.getPresent().getPartitionOffsets().getOffsetsList();
        assertThat(entries).hasSize(2);
        assertThat(entries).filteredOn(e -> e.getPartition().getPartition() == 0)
                .singleElement().satisfies(e -> assertThat(e.getHighWatermark()).as("the failed partition was not applied").isZero());
        assertThat(entries).filteredOn(e -> e.getPartition().getPartition() == 1)
                .singleElement().satisfies(e -> assertThat(e.getHighWatermark()).as("the other partition was applied").isEqualTo(1));
        assertThat(cleaned.getDisarmAllFaults().getResidualList()).isEmpty();
        List<RemoteProto.ObservedEvent> events = finished.getFinishSession().getComplete().getEventsList();
        assertThat(events).filteredOn(e -> e.hasFaultApplied() && e.getFaultApplied().getRuleId().equals("p1"))
                .singleElement().satisfies(e -> assertThat(e.getFaultApplied().getPhase())
                        .isEqualTo(RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY));
    }

    // ---- C139 .. C144: cluster mutations ------------------------------------------------------------------

    private static RemoteProto.MutateStep availability(int broker, RemoteProto.BrokerAvailability availability) {
        return RemoteProto.MutateStep.newBuilder().setSetBrokerAvailability(
                RemoteProto.SetBrokerAvailabilityMutation.newBuilder().setBrokerId(broker).setAvailability(availability)).build();
    }

    private static RemoteProto.MutateStep closeConnections(int broker) {
        return RemoteProto.MutateStep.newBuilder().setCloseBrokerConnections(
                RemoteProto.CloseBrokerConnectionsMutation.newBuilder().setBrokerId(broker)).build();
    }

    private RemoteProto.Operation mutate(String sessionId, String key, RemoteProto.MutateStep mutation) {
        return session.cluster.executeMutation(RemoteProto.ExecuteMutationRequest.newBuilder()
                .setSessionId(sessionId).setIdempotencyKey(key).setMutation(mutation).build());
    }

    private RemoteProto.Operation mutateWithResult(String sessionId, String key, RemoteProto.MutateStep mutation) {
        return session.cluster.executeMutationWithResult(RemoteProto.ExecuteMutationRequest.newBuilder()
                .setSessionId(sessionId).setIdempotencyKey(key).setMutation(mutation).build());
    }

    @Test
    void aResultBearingMutationReportsTheEffectTheBackendEstablishedAndRefusesWhatItCannotReportBeforeAnyChange() {
        backend.mutationResultsAdvertised = true;
        String id = openWithMutations("results");
        assertThat(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList())
                .contains("cluster.mutation.results.v1");
        var add = RemoteProto.MutateStep.newBuilder().setAddBroker(RemoteProto.AddBrokerMutation.getDefaultInstance()).build();
        var added = mutateWithResult(id, "add-1", add);
        assertThat(added.getState()).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(added.getExecuteMutation().getKind()).isEqualTo("add-broker");
        assertThat(added.getExecuteMutation().getEffectCase()).isEqualTo(RemoteProto.ExecuteMutationResult.EffectCase.BROKER_ADDED);
        assertThat(added.getExecuteMutation().getBrokerAdded().hasBrokerId()).as("zero is a real broker identity: presence is explicit").isTrue();
        assertThat(added.getExecuteMutation().getBrokerAdded().getBrokerId()).isZero();
        var topic = RemoteProto.MutateStep.newBuilder().setCreateTopic(RemoteProto.CreateTopicMutation.newBuilder().setTopic(RemoteProto.TopicSpec.newBuilder().setName("results-topic").setPartitions(1))).build();
        assertThat(mutateWithResult(id, "topic-1", topic).getExecuteMutation().getEffectCase())
                .isEqualTo(RemoteProto.ExecuteMutationResult.EffectCase.APPLIED);
        int applied = backend.mutationsApplied.size();

        // A replay is the original operation and the backend is not asked again; the plain RPC cannot take over the key.
        assertThat(mutateWithResult(id, "add-1", add)).isEqualTo(added);
        assertThat(backend.mutationsApplied).hasSize(applied);
        assertThat(refusedWith(() -> mutate(id, "add-1", add))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);

        // The session supports the mutation but reports no result for its kind: refused UNSUPPORTED naming that capability, nothing changed.
        var refusal = refusal(() -> mutateWithResult(id, "no-result", availability(1, RemoteProto.BrokerAvailability.BROKER_AVAILABILITY_UNAVAILABLE)));
        assertThat(RemoteClient.kindOf(refusal)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(RemoteClient.detailOf(refusal).getMissingCapabilityIdsList()).containsExactly("cluster.mutation.result.set-broker-availability");
        assertThat(backend.mutationsApplied).as("a refused request changed nothing").hasSize(applied);
        // The unrequested form of the same mutation is unaffected and answers without an effect.
        assertThat(mutate(id, "plain", availability(1, RemoteProto.BrokerAvailability.BROKER_AVAILABILITY_UNAVAILABLE)).getExecuteMutation().getEffectCase())
                .isEqualTo(RemoteProto.ExecuteMutationResult.EffectCase.EFFECT_NOT_SET);
    }

    private String openWithMutations(String key) {
        backend.faultsAdvertised = true;
        backend.mutationsAdvertised = true;
        return open(key).getSessionId();
    }

    private static RemoteProto.MutateStep ceilingStep(Integer broker, Integer api, Integer max) {
        RemoteProto.SetApiVersionCeilingMutation.Builder set = RemoteProto.SetApiVersionCeilingMutation.newBuilder();
        if (broker != null) {
            set.setBrokerId(broker);
        }
        if (api != null) {
            set.setApiKey(api);
        }
        if (max != null) {
            set.setMaxVersion(max);
        }
        return RemoteProto.MutateStep.newBuilder().setSetApiVersionCeiling(set).build();
    }

    private static RemoteProto.MutateStep advertisedHostStep(Integer broker, String host) {
        RemoteProto.SetAdvertisedHostMutation.Builder set = RemoteProto.SetAdvertisedHostMutation.newBuilder();
        if (broker != null) {
            set.setBrokerId(broker);
        }
        if (host != null) {
            set.setHost(host);
        }
        return RemoteProto.MutateStep.newBuilder().setSetAdvertisedHost(set).build();
    }

    private static RemoteProto.MutateStep followersStep(String topic, Integer partition, int... followers) {
        RemoteProto.SetFollowersMutation.Builder set = RemoteProto.SetFollowersMutation.newBuilder();
        if (topic != null) {
            set.setPartition(RemoteProto.TopicPartitionRef.newBuilder().setTopic(topic).setPartition(partition));
        }
        for (int follower : followers) {
            set.addFollowerIds(follower);
        }
        return RemoteProto.MutateStep.newBuilder().setSetFollowers(set).build();
    }

    @Test
    void c153_followersAreExecutedOncePerKeyReachTheBackendExactlyAsSentAndAPartitionIsRequired() {
        String id = openWithMutations("k1");
        var type = studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.SetFollowers.class;

        RemoteProto.Operation first = mutate(id, "m1", followersStep("t", 0, 2, 1));
        RemoteProto.Operation restore = mutate(id, "m2", followersStep("t", 0));

        assertThat(stateOf(first)).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(first.getExecuteMutation().getKind()).isEqualTo("set-followers");
        assertThat(backend.mutationsApplied).hasSize(2).allSatisfy(m -> assertThat(m).isInstanceOf(type));
        var one = (studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.SetFollowers) backend.mutationsApplied.get(0);
        assertThat(one.partition().topic()).isEqualTo("t");
        assertThat(one.followers().stream().map(b -> b.value())).as("in the order sent").containsExactly(2, 1);
        var two = (studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.SetFollowers) backend.mutationsApplied.get(1);
        assertThat(two.followers()).as("none restores the leader alone").isEmpty();
        assertThat(stateOf(restore)).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(mutate(id, "m1", followersStep("t", 0, 2, 1))).as("the same key returns the record").isEqualTo(first);
        assertThat(mutate(id, "m3", followersStep("t", 0, 1, 2)).getState())
                .as("the same set named in another order is a new request under a new key").isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.mutationsApplied).as("and the repeat never executed twice").hasSize(3);

        assertThat(refusedWith(() -> mutate(id, "m4", followersStep(null, null, 1))))
                .as("no partition").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertNoRecord(id, "m4");
    }

    @Test
    void c159_aControllerIsChosenOncePerKeyReachesTheBackendExactlyAsSentAndABrokerIsRequired() {
        String id = openWithMutations("k1");
        RemoteProto.MutateStep step = RemoteProto.MutateStep.newBuilder()
                .setSetController(RemoteProto.SetControllerMutation.newBuilder().setBrokerId(0)).build();

        RemoteProto.Operation first = mutate(id, "m1", step);

        assertThat(stateOf(first)).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(first.getExecuteMutation().getKind()).isEqualTo("set-controller");
        assertThat(mutate(id, "m1", step)).as("the same key returns the record").isEqualTo(first);
        assertThat(backend.mutationsApplied).as("and never executes twice").hasSize(1);
        var applied = (studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.SetController) backend.mutationsApplied.get(0);
        assertThat(applied.broker().value()).as("0 is a real broker").isZero();
        assertThat(refusedWith(() -> mutate(id, "m2", RemoteProto.MutateStep.newBuilder()
                .setSetController(RemoteProto.SetControllerMutation.getDefaultInstance()).build())))
                .as("no broker").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertNoRecord(id, "m2");
    }

    private static RemoteProto.MutateStep acquireStep(String snapshot, String topic, String group, boolean noSource) {
        RemoteProto.AcquireResponseSnapshotMutation.Builder acquire = RemoteProto.AcquireResponseSnapshotMutation.newBuilder();
        if (snapshot != null) {
            acquire.setSnapshot(snapshot);
        }
        if (!noSource) {
            if (group != null) {
                acquire.setCoordinator(RemoteProto.AcquireResponseSnapshotMutation.CoordinatorSource.newBuilder().setGroup(group));
            } else {
                RemoteProto.AcquireResponseSnapshotMutation.MetadataSource.Builder md =
                        RemoteProto.AcquireResponseSnapshotMutation.MetadataSource.newBuilder();
                if (topic != null) {
                    md.setTopic(topic);
                }
                acquire.setMetadata(md);
            }
        }
        return RemoteProto.MutateStep.newBuilder().setAcquireResponseSnapshot(acquire).build();
    }

    @Test
    void c162_aSnapshotIsAcquiredOncePerKeyReachesTheBackendExactlyAsSentAndEveryFieldIsRequired() {
        String id = openWithMutations("k1");

        RemoteProto.Operation first = mutate(id, "m1", acquireStep("frozen", "t", null, false));

        assertThat(stateOf(first)).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(first.getExecuteMutation().getKind()).isEqualTo("acquire-response-snapshot");
        assertThat(mutate(id, "m1", acquireStep("frozen", "t", null, false))).as("the same key returns the record").isEqualTo(first);
        assertThat(backend.mutationsApplied).as("and never executes twice").hasSize(1);
        assertThat(backend.mutationsApplied.get(0)).isEqualTo(new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.AcquireResponseSnapshot(
                "frozen", new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.AcquireResponseSnapshot.Source.MetadataOf("t")));
        assertThat(stateOf(mutate(id, "m2", acquireStep("coord", null, "g", false)))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(refusedWith(() -> mutate(id, "m3", acquireStep(null, "t", null, false)))).as("no name")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> mutate(id, "m4", acquireStep("x", null, null, true)))).as("no source")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> mutate(id, "m5", acquireStep("x", null, null, false)))).as("no topic")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        for (String key : new String[] {"m3", "m4", "m5"}) {
            assertNoRecord(id, key);
        }
    }

    private static RemoteProto.MutateStep scramStep(String user, String password, boolean withMechanism) {
        RemoteProto.ChangeScramCredentialMutation.Builder change = RemoteProto.ChangeScramCredentialMutation.newBuilder();
        if (withMechanism) {
            change.setMechanism(RemoteProto.SaslMechanismSpec.SASL_MECHANISM_SPEC_SCRAM_SHA_256);
        }
        if (user != null) {
            change.setUser(user);
        }
        if (password != null) {
            change.setPassword(password);
        }
        return RemoteProto.MutateStep.newBuilder().setChangeScramCredential(change).build();
    }

    private static RemoteProto.MutateStep certificateStep(String chain, String key) {
        RemoteProto.ReplaceTlsCertificateMutation.Builder swap = RemoteProto.ReplaceTlsCertificateMutation.newBuilder();
        if (chain != null) {
            swap.setCertificateChainPem(chain);
        }
        if (key != null) {
            swap.setPrivateKeyPem(key);
        }
        return RemoteProto.MutateStep.newBuilder().setReplaceTlsCertificate(swap).build();
    }

    @Test
    void c164_aCredentialAndACertificateAreChangedThroughExecuteMutationWithWriteOnlySecretsTheBackendReceivesThemAndNothingTheHostSaysCarriesThem() {
        String id = openWithMutations("k1");
        List<String> everythingTheHostSaid = new ArrayList<>();

        RemoteProto.Operation first = mutate(id, "m1", scramStep("alice", PASSWORD_SECRET, true));
        RemoteProto.Operation cert = mutate(id, "m2", certificateStep("-----BEGIN CERTIFICATE-----\nCHAIN\n-----END CERTIFICATE-----\n", PRIVATE_KEY_SECRET));
        everythingTheHostSaid.add(first.toString());
        everythingTheHostSaid.add(cert.toString());

        assertThat(stateOf(first)).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(first.getExecuteMutation().getKind()).isEqualTo("change-scram-credential");
        assertThat(cert.getExecuteMutation().getKind()).isEqualTo("replace-tls-certificate");
        assertThat(mutate(id, "m1", scramStep("alice", PASSWORD_SECRET, true))).as("the same key returns the record").isEqualTo(first);
        assertThat(backend.mutationsApplied).as("and never executes twice").hasSize(2);
        assertThat(backend.mutationsApplied.get(0)).isEqualTo(new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.ChangeScramCredential(
                studio.goodlabs.kafka.kestrel.domain.cluster.SaslMechanism.SCRAM_SHA_256, "alice", PASSWORD_SECRET));
        assertThat(backend.mutationsApplied.get(1)).isInstanceOf(studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.ReplaceTlsCertificate.class);

        StatusRuntimeException reused = null;
        try {
            mutate(id, "m1", scramStep("alice", PASSWORD_SECRET + "x", true));
        } catch (StatusRuntimeException e) {
            reused = e;
        }
        assertThat(reused).isNotNull();
        assertThat(RemoteClient.kindOf(reused)).as("a different secret is a different request")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
        everythingTheHostSaid.add(reused.getMessage() + RemoteClient.detailOf(reused));

        for (RemoteProto.MutateStep incomplete : List.of(
                scramStep(null, PASSWORD_SECRET, true), scramStep("alice", null, true), scramStep("alice", PASSWORD_SECRET, false),
                certificateStep(null, PRIVATE_KEY_SECRET), certificateStep("chain", null))) {
            StatusRuntimeException refused = null;
            try {
                mutate(id, "bad", incomplete);
            } catch (StatusRuntimeException e) {
                refused = e;
            }
            assertThat(refused).as("not set is not stated").isNotNull();
            assertThat(RemoteClient.kindOf(refused)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
            everythingTheHostSaid.add(refused.getMessage() + RemoteClient.detailOf(refused));
        }
        assertNoRecord(id, "bad");
        for (String said : everythingTheHostSaid) {
            assertThat(said).doesNotContain(PASSWORD_SECRET).doesNotContain(PRIVATE_KEY_SECRET);
        }
        assertThat(everythingTheHostSaid.toString()).as("neither does the host's retained record of the operation")
                .doesNotContain(PASSWORD_SECRET).doesNotContain(PRIVATE_KEY_SECRET);
        assertThat(session.operations.get(RemoteProto.GetOperationRequest.newBuilder().setSessionId(id).setIdempotencyKey("m1").build()).toString())
                .doesNotContain(PASSWORD_SECRET);
    }

    @Test
    void c165_aPortableScenarioDefinitionThatCarriesACredentialOrCertificateChangeIsRefusedInvalidAndTheRefusalNamesNoSecret() {
        for (RemoteProto.MutateStep secretStep : List.of(
                scramStep("alice", PASSWORD_SECRET, true), certificateStep("chain", PRIVATE_KEY_SECRET))) {
            RemoteProto.ScenarioDefinition d = definition("c165").addSteps(mutation(secretStep.toBuilder())).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build();
            StatusRuntimeException refused = null;
            try {
                principal.scenarios.validateScenario(validating(d));
            } catch (StatusRuntimeException e) {
                refused = e;
            }
            assertThat(refused).isNotNull();
            assertThat(RemoteClient.kindOf(refused)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
            assertThat(String.valueOf(refused.getMessage()) + RemoteClient.detailOf(refused))
                    .doesNotContain(PASSWORD_SECRET).doesNotContain(PRIVATE_KEY_SECRET);
            assertThat(refusedWith(() -> createRun("k-secret", d))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        }
        assertThat(refusedWith(() -> principal.operations.get(RemoteProto.GetOperationRequest.newBuilder()
                .setRunCreationScope(com.google.protobuf.Empty.getDefaultInstance()).setIdempotencyKey("k-secret").build())))
                .as("no run record").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
    }

    @Test
    void c163_controllerForwardingIsExecutedOncePerKeyReachesTheBackendExactlyAsSentAndAnUnstatedSwitchIsRefused() {
        String id = openWithMutations("k1");

        RemoteProto.Operation first = mutate(id, "m1", RemoteProto.MutateStep.newBuilder()
                .setSetControllerForwarding(RemoteProto.SetControllerForwardingMutation.newBuilder().setEnabled(true)).build());
        RemoteProto.Operation off = mutate(id, "m2", RemoteProto.MutateStep.newBuilder()
                .setSetControllerForwarding(RemoteProto.SetControllerForwardingMutation.newBuilder().setEnabled(false)).build());

        assertThat(stateOf(first)).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(first.getExecuteMutation().getKind()).isEqualTo("set-controller-forwarding");
        assertThat(stateOf(off)).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.mutationsApplied).hasSize(2);
        assertThat(backend.mutationsApplied.get(0)).isEqualTo(new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.SetControllerForwarding(true));
        assertThat(backend.mutationsApplied.get(1)).as("off is a state of its own, not the absence of one")
                .isEqualTo(new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.SetControllerForwarding(false));
        assertThat(refusedWith(() -> mutate(id, "m3", RemoteProto.MutateStep.newBuilder()
                .setSetControllerForwarding(RemoteProto.SetControllerForwardingMutation.getDefaultInstance()).build())))
                .as("not set is not off").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertNoRecord(id, "m3");
    }

    @Test
    void c154_aCompactionIsExecutedOncePerKeyAndReachesTheBackend() {
        String id = openWithMutations("k1");
        RemoteProto.MutateStep step = RemoteProto.MutateStep.newBuilder()
                .setCompactLogs(RemoteProto.CompactLogsMutation.getDefaultInstance()).build();

        RemoteProto.Operation first = mutate(id, "m1", step);

        assertThat(stateOf(first)).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(first.getExecuteMutation().getKind()).isEqualTo("compact-logs");
        assertThat(mutate(id, "m1", step)).as("the same key returns the record").isEqualTo(first);
        assertThat(backend.mutationsApplied).as("and never executes twice").hasSize(1)
                .allSatisfy(m -> assertThat(m).isInstanceOf(studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.CompactLogs.class));
    }

    @Test
    void c151_anAdvertisedHostIsExecutedOncePerKeyReachesTheBackendExactlyAsSentAndAnUnstatedBrokerOrAnEmptyHostIsRefused() {
        String id = openWithMutations("k1");
        var type = studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.SetAdvertisedHost.class;

        RemoteProto.Operation first = mutate(id, "m1", advertisedHostStep(0, "rotated.example"));
        RemoteProto.Operation restore = mutate(id, "m2", advertisedHostStep(1, null));

        assertThat(stateOf(first)).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(first.getExecuteMutation().getKind()).isEqualTo("set-advertised-host");
        assertThat(backend.mutationsApplied).hasSize(2).allSatisfy(m -> assertThat(m).isInstanceOf(type));
        var one = (studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.SetAdvertisedHost) backend.mutationsApplied.get(0);
        assertThat(one.broker().value()).as("0 is a real broker").isZero();
        assertThat(one.host()).hasValue("rotated.example");
        var two = (studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.SetAdvertisedHost) backend.mutationsApplied.get(1);
        assertThat(two.host()).as("no host restores the advertised one").isEmpty();
        assertThat(stateOf(restore)).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(mutate(id, "m1", advertisedHostStep(0, "rotated.example"))).as("the same key returns the record").isEqualTo(first);
        assertThat(backend.mutationsApplied).as("and never executes twice").hasSize(2);

        assertThat(refusedWith(() -> mutate(id, "m3", advertisedHostStep(null, "rotated.example"))))
                .as("no broker (0 is a real broker)").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> mutate(id, "m4", advertisedHostStep(0, ""))))
                .as("an empty host").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertNoRecord(id, "m3");
        assertNoRecord(id, "m4");
    }

    @Test
    void c147_aVersionCeilingIsExecutedOncePerKeyReachesTheBackendExactlyAsSentAndAnUnstatedApiOrACeilingBelowZeroIsRefused() {
        String id = openWithMutations("k1");
        var ceiling = studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.SetApiVersionCeiling.class;

        RemoteProto.Operation first = mutate(id, "m1", ceilingStep(0, 0, 5));
        RemoteProto.Operation restore = mutate(id, "m2", ceilingStep(null, 0, null));

        assertThat(stateOf(first)).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(first.getExecuteMutation().getKind()).isEqualTo("set-api-version-ceiling");
        assertThat(backend.mutationsApplied).hasSize(2).allSatisfy(m -> assertThat(m).isInstanceOf(ceiling));
        var one = (studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.SetApiVersionCeiling) backend.mutationsApplied.get(0);
        assertThat(one.broker()).hasValueSatisfying(b -> assertThat(b.value()).isZero());
        assertThat(one.api().value()).as("0 is a real API key").isZero();
        assertThat(one.maxVersion()).hasValue(5);
        var two = (studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.SetApiVersionCeiling) backend.mutationsApplied.get(1);
        assertThat(two.broker()).as("no broker is every broker").isEmpty();
        assertThat(two.maxVersion()).as("no maximum restores the native one").isEmpty();
        assertThat(stateOf(restore)).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(mutate(id, "m1", ceilingStep(0, 0, 5))).as("the same key returns the record").isEqualTo(first);
        assertThat(backend.mutationsApplied).as("and never executes twice").hasSize(2);

        assertThat(refusedWith(() -> mutate(id, "m3", ceilingStep(0, null, 5))))
                .as("no API key (0 is a real key)").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> mutate(id, "m4", ceilingStep(0, 0, -1))))
                .as("a negative maximum").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertNoRecord(id, "m3");
        assertNoRecord(id, "m4");
    }

    private static RemoteProto.FaultRuleSpec withTimes(RemoteProto.FaultRuleSpec rule, Integer times) {
        RemoteProto.FaultSelector.Builder selector = rule.getSelector().toBuilder();
        if (times != null) {
            selector.setOccurrenceTimes(times);
        }
        return rule.toBuilder().setSelector(selector).build();
    }

    private static RemoteProto.FaultRuleSpec patchRule(String ruleId, RemoteProto.RequestPhase phase, RemoteProto.ResponsePatchSpec... patches) {
        RemoteProto.PatchResponseAction.Builder action = RemoteProto.PatchResponseAction.newBuilder();
        for (RemoteProto.ResponsePatchSpec patch : patches) {
            action.addPatches(patch);
        }
        return RemoteProto.FaultRuleSpec.newBuilder()
                .setRuleId(ruleId)
                .setSelector(RemoteProto.FaultSelector.newBuilder().setApiKey(3).setOccurrence(1)
                        .setScope(RemoteProto.OccurrenceScope.OCCURRENCE_SCOPE_CLUSTER))
                .setPhase(phase)
                .setAction(RemoteProto.FaultAction.newBuilder().setPatchResponse(action))
                .build();
    }

    private static RemoteProto.ResponsePatchSpec dropBroker(Integer broker) {
        RemoteProto.DropBrokerPatch.Builder p = RemoteProto.DropBrokerPatch.newBuilder();
        if (broker != null) {
            p.setBrokerId(broker);
        }
        return RemoteProto.ResponsePatchSpec.newBuilder().setDropBroker(p).build();
    }

    @Test
    void c150_aResponsePatchIsArmedOnlyAtBeforeSendWithStatedValuesTheBackendHoldsExactlyTheRuleAndAnOperationOfAnotherApiIsRefusedUnsupported() {
        String id = openWithFaults("k1");

        assertThat(refusedWith(() -> arm(id, "a1", patchRule("p1", RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY, dropBroker(1)))))
                .as("a patch before send").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> arm(id, "a2", patchRule("p2", RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_SEND))))
                .as("no operation").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> arm(id, "a3", patchRule("p3", RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_SEND, dropBroker(null)))))
                .as("a broker not stated (0 is a real broker)").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertNoRecord(id, "a1");
        assertNoRecord(id, "a2");
        assertNoRecord(id, "a3");

        RemoteProto.Operation armed = arm(id, "a4", patchRule("p4", RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_SEND, dropBroker(0)));
        assertThat(stateOf(armed)).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        var held = backend.last().ruleOf("p4");
        assertThat(held.phase()).isEqualTo(studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_SEND);
        assertThat(held.action()).isEqualTo(new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.PatchResponse(java.util.List.of(
                new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.DropBroker(0))));

        RemoteProto.ResponsePatchSpec throttle = RemoteProto.ResponsePatchSpec.newBuilder()
                .setSetThrottle(RemoteProto.SetThrottlePatch.newBuilder().setMillis(100)).build();
        assertThat(refusedWith(() -> arm(id, "a5", patchRule("p5", RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_SEND, throttle))))
                .as("an operation the session does not advertise for the rule's API")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertNoRecord(id, "a5");
    }

    private static RemoteProto.FaultRuleSpec patchRuleOn(int api, String ruleId, RemoteProto.ResponsePatchSpec... patches) {
        RemoteProto.PatchResponseAction.Builder action = RemoteProto.PatchResponseAction.newBuilder();
        for (RemoteProto.ResponsePatchSpec patch : patches) {
            action.addPatches(patch);
        }
        return RemoteProto.FaultRuleSpec.newBuilder()
                .setRuleId(ruleId)
                .setSelector(RemoteProto.FaultSelector.newBuilder().setApiKey(api).setOccurrence(1)
                        .setScope(RemoteProto.OccurrenceScope.OCCURRENCE_SCOPE_CLUSTER))
                .setPhase(RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_SEND)
                .setAction(RemoteProto.FaultAction.newBuilder().setPatchResponse(action))
                .build();
    }

    private static RemoteProto.ResponsePatchSpec coordinatorError(String key, Integer code) {
        RemoteProto.SetCoordinatorErrorPatch.Builder p = RemoteProto.SetCoordinatorErrorPatch.newBuilder();
        if (key != null) {
            p.setKey(key);
        }
        if (code != null) {
            p.setErrorCode(code);
        }
        return RemoteProto.ResponsePatchSpec.newBuilder().setSetCoordinatorError(p).build();
    }

    private static RemoteProto.ResponsePatchSpec highWatermark(String topic, Integer partition, Long offset) {
        RemoteProto.SetHighWatermarkPatch.Builder p = RemoteProto.SetHighWatermarkPatch.newBuilder();
        if (topic != null) {
            p.setTopic(topic);
        }
        if (partition != null) {
            p.setPartition(partition);
        }
        if (offset != null) {
            p.setOffset(offset);
        }
        return RemoteProto.ResponsePatchSpec.newBuilder().setSetHighWatermark(p).build();
    }

    private static RemoteProto.ResponsePatchSpec partitionReplicas(String topic, Integer partition, int[] replicas, int[] isr) {
        RemoteProto.SetPartitionReplicasPatch.Builder p = RemoteProto.SetPartitionReplicasPatch.newBuilder();
        if (topic != null) {
            p.setTopic(topic);
        }
        if (partition != null) {
            p.setPartition(partition);
        }
        for (int r : replicas) {
            p.addReplicas(r);
        }
        for (int r : isr) {
            p.addIsr(r);
        }
        return RemoteProto.ResponsePatchSpec.newBuilder().setSetPartitionReplicas(p).build();
    }

    private static RemoteProto.ResponsePatchSpec preferredReplica(String topic, Integer partition, Integer replica) {
        RemoteProto.SetPreferredReadReplicaPatch.Builder p = RemoteProto.SetPreferredReadReplicaPatch.newBuilder();
        if (topic != null) {
            p.setTopic(topic);
        }
        if (partition != null) {
            p.setPartition(partition);
        }
        if (replica != null) {
            p.setReplica(replica);
        }
        return RemoteProto.ResponsePatchSpec.newBuilder().setSetPreferredReadReplica(p).build();
    }

    private static RemoteProto.ResponsePatchSpec lastStableOffset(String topic, Integer partition, Long offset) {
        RemoteProto.SetLastStableOffsetPatch.Builder p = RemoteProto.SetLastStableOffsetPatch.newBuilder();
        if (topic != null) {
            p.setTopic(topic);
        }
        if (partition != null) {
            p.setPartition(partition);
        }
        if (offset != null) {
            p.setOffset(offset);
        }
        return RemoteProto.ResponsePatchSpec.newBuilder().setSetLastStableOffset(p).build();
    }

    @Test
    void c158_aCoordinatorErrorAndAFetchWatermarkAreArmedWithEveryFieldStatedAndTheBackendHoldsExactlyTheRule() {
        String id = openWithFaults("k1");

        assertThat(refusedWith(() -> arm(id, "a1", patchRuleOn(10, "p1", coordinatorError(null, 15)))))
                .as("a key not stated").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> arm(id, "a2", patchRuleOn(10, "p2", coordinatorError("g", null)))))
                .as("an error code not stated (0 is a real code)").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> arm(id, "a3", patchRuleOn(1, "p3", highWatermark("t", 0, null)))))
                .as("an offset not stated (0 is a real offset)").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> arm(id, "a4", patchRuleOn(1, "p4", lastStableOffset(null, 0, 7L)))))
                .as("a topic not stated").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> arm(id, "a4b", patchRuleOn(1, "p4b", preferredReplica("t", 0, null)))))
                .as("a replica not stated (0 is a real broker)").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        for (String key : new String[] {"a1", "a2", "a3", "a4", "a4b"}) {
            assertNoRecord(id, key);
        }

        assertThat(refusedWith(() -> arm(id, "a4c", patchRuleOn(3, "p4c", partitionReplicas("t", 0, new int[0], new int[0])))))
                .as("a replica set that states no replica").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertNoRecord(id, "a4c");
        assertThat(stateOf(arm(id, "a7b", patchRuleOn(3, "p7b", partitionReplicas("t", 0, new int[] {0, 1}, new int[0])))))
                .as("an empty in-sync set is a statement: nobody is in sync").isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().ruleOf("p7b").action()).isEqualTo(new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.PatchResponse(
                java.util.List.of(new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetPartitionReplicas("t", 0, java.util.List.of(0, 1), java.util.List.of()))));
        assertThat(stateOf(arm(id, "a7", patchRuleOn(1, "p7", preferredReplica("t", 0, 0))))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().ruleOf("p7").action()).isEqualTo(new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.PatchResponse(
                java.util.List.of(new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetPreferredReadReplica("t", 0, 0))));
        assertThat(stateOf(arm(id, "a5", patchRuleOn(10, "p5", coordinatorError("g", 15))))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().ruleOf("p5").action()).isEqualTo(new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.PatchResponse(
                java.util.List.of(new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetCoordinatorError(
                        "g", studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode.of(15)))));
        assertThat(stateOf(arm(id, "a6", patchRuleOn(1, "p6", highWatermark("t", 0, 0L), lastStableOffset("t", 0, 9L)))))
                .isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().ruleOf("p6").action()).isEqualTo(new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.PatchResponse(
                java.util.List.of(
                        new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetHighWatermark("t", 0, 0L),
                        new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetLastStableOffset("t", 0, 9L))));
    }

    private static RemoteProto.ResponsePatchSpec snapshotPatch(boolean capture, String snapshot) {
        if (capture) {
            RemoteProto.CaptureResponsePatch.Builder p = RemoteProto.CaptureResponsePatch.newBuilder();
            if (snapshot != null) {
                p.setSnapshot(snapshot);
            }
            return RemoteProto.ResponsePatchSpec.newBuilder().setCaptureResponse(p).build();
        }
        RemoteProto.ReplayResponsePatch.Builder p = RemoteProto.ReplayResponsePatch.newBuilder();
        if (snapshot != null) {
            p.setSnapshot(snapshot);
        }
        return RemoteProto.ResponsePatchSpec.newBuilder().setReplayResponse(p).build();
    }

    @Test
    void c160_aCaptureOrReplayIsArmedAsTheOnlyPatchWithItsSnapshotNamedAndTheBackendHoldsExactlyTheRule() {
        String id = openWithFaults("k1");

        assertThat(refusedWith(() -> arm(id, "a1", patchRuleOn(1, "p1", snapshotPatch(true, null)))))
                .as("a capture that names no snapshot").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> arm(id, "a2", patchRuleOn(1, "p2", snapshotPatch(false, null)))))
                .as("a replay that names no snapshot").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> arm(id, "a3", patchRuleOn(0, "p3", snapshotPatch(true, "s")))))
                .as("a capture of an API the session does not advertise it for").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        for (String key : new String[] {"a1", "a2", "a3"}) {
            assertNoRecord(id, key);
        }

        assertThat(stateOf(arm(id, "a4", patchRuleOn(1, "p4", snapshotPatch(true, "s"))))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().ruleOf("p4").action()).isEqualTo(new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.PatchResponse(
                java.util.List.of(new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.CaptureResponse("s"))));
        assertThat(stateOf(arm(id, "a5", patchRuleOn(1, "p5", snapshotPatch(false, "s"))))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().ruleOf("p5").action()).isEqualTo(new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.PatchResponse(
                java.util.List.of(new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.ReplayResponse("s"))));
    }

    private static RemoteProto.ResponsePatchSpec corruption(RemoteProto.FrameCorruption mode) {
        RemoteProto.FrameCorruptionPatch.Builder patch = RemoteProto.FrameCorruptionPatch.newBuilder();
        if (mode != null) {
            patch.setMode(mode);
        }
        return RemoteProto.ResponsePatchSpec.newBuilder().setCorruptFrame(patch).build();
    }

    @Test
    void c152_aFrameCorruptionIsArmedOnlyAtBeforeSendAsTheOnlyPatchWithItsModeStatedAndTheBackendHoldsExactlyTheRule() {
        String id = openWithFaults("k1");
        var before = RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_SEND;
        var truncate = RemoteProto.FrameCorruption.FRAME_CORRUPTION_TRUNCATE;

        assertThat(refusedWith(() -> arm(id, "a1", patchRule("p1", RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY, corruption(truncate)))))
                .as("a corruption before apply").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> arm(id, "a2", patchRule("p2", before, corruption(null)))))
                .as("no mode").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> arm(id, "a3", patchRule("p3", before, corruption(RemoteProto.FrameCorruption.FRAME_CORRUPTION_UNSPECIFIED)))))
                .as("an unspecified mode").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> arm(id, "a4", patchRule("p4", before, corruption(truncate), dropBroker(1)))))
                .as("a corruption spoils the encoded frame, so it is the only patch").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        for (String key : new String[] {"a1", "a2", "a3", "a4"}) {
            assertNoRecord(id, key);
        }

        RemoteProto.Operation armed = arm(id, "a5", patchRule("p5", before, corruption(truncate)));
        assertThat(stateOf(armed)).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().ruleOf("p5").action()).isEqualTo(new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.PatchResponse(
                java.util.List.of(new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.CorruptFrame(
                        studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.CorruptFrame.Mode.TRUNCATE))));
    }

    @Test
    void c149_aRuleLifetimeIsArmedAsStatedAnAbsentOneIsOnceAndAZeroOrNegativeCountIsRefusedBeforeAnyRecord() {
        String id = openWithFaults("k1");

        arm(id, "a1", withTimes(returnsError("once"), null));
        arm(id, "a2", withTimes(returnsError("counted"), 3));
        arm(id, "a3", withTimes(returnsError("forever"), -1));

        assertThat(backend.last().ruleOf("once").selector().occurrence().times()).as("absent is once").isEqualTo(1);
        assertThat(backend.last().ruleOf("counted").selector().occurrence().times()).isEqualTo(3);
        assertThat(backend.last().ruleOf("forever").selector().occurrence().isPersistent()).isTrue();
        assertThat(refusedWith(() -> arm(id, "a4", withTimes(returnsError("zero"), 0))))
                .as("0 is never read as once").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> arm(id, "a5", withTimes(returnsError("low"), -2))))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertNoRecord(id, "a4");
        assertNoRecord(id, "a5");

        backend.notAdvertised = java.util.Set.of("fault.lifetime.counted");
        String other = open("k2").getSessionId();
        assertThat(refusedWith(() -> arm(other, "b1", withTimes(returnsError("counted"), 3))))
                .as("a backend that cannot repeat a rule is refused, never left to fire it once")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertNoRecord(other, "b1");
    }

    @Test
    void c148_aHandshakeFaultIsARuleOnApiVersionsWithNoTopicAndTheBackendHoldsExactlyTheRuleThatWasSent() {
        String id = openWithFaults("k1");
        RemoteProto.FaultRuleSpec rule = RemoteProto.FaultRuleSpec.newBuilder()
                .setRuleId("hs")
                .setSelector(RemoteProto.FaultSelector.newBuilder().setApiKey(18).setOccurrence(1)
                        .setScope(RemoteProto.OccurrenceScope.OCCURRENCE_SCOPE_CLUSTER))
                .setPhase(RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY)
                .setAction(RemoteProto.FaultAction.newBuilder().setReturnError(RemoteProto.ReturnErrorAction.newBuilder().setErrorCode(35)))
                .build();

        RemoteProto.Operation armed = arm(id, "a1", rule);

        assertThat(stateOf(armed)).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        var held = backend.last().ruleOf("hs");
        assertThat((int) held.selector().api().value()).isEqualTo(18);
        assertThat(held.selector().topic()).as("no topic: an ApiVersions request names none").isEmpty();
        assertThat(held.action()).isEqualTo(new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.ReturnError(
                studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode.of(35)));
        RemoteProto.FaultRuleSpec unproven = rule.toBuilder().setRuleId("hs2")
                .setAction(RemoteProto.FaultAction.newBuilder().setReturnError(RemoteProto.ReturnErrorAction.newBuilder().setErrorCode(36)))
                .build();
        assertThat(refusedWith(() -> arm(id, "a2", unproven)))
                .as("a handshake code the session does not advertise").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertNoRecord(id, "a2");
    }

    @Test
    void c139_aClusterMutationIsExecutedOncePerKeyTheBackendReceivesExactlyWhatWasSentAndADifferentRequestUnderTheKeyIsRefused() {
        String id = openWithMutations("k1");
        RemoteProto.MutateStep down = availability(0, RemoteProto.BrokerAvailability.BROKER_AVAILABILITY_UNAVAILABLE);

        RemoteProto.Operation first = mutate(id, "m1", down);
        RemoteProto.Operation repeated = mutate(id, "m1", down);

        assertThat(stateOf(first)).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(first.getResultCase()).isEqualTo(RemoteProto.Operation.ResultCase.EXECUTE_MUTATION);
        assertThat(first.getExecuteMutation().getKind()).isEqualTo("set-broker-availability");
        assertThat(backend.mutationsApplied)
                .as("the backend received exactly the mutation that was sent, and a repeat of the key never executes twice")
                .containsExactly(new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.SetBrokerAvailability(
                        new studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId(0),
                        studio.goodlabs.kafka.kestrel.domain.cluster.BrokerAvailability.UNAVAILABLE));
        assertThat(repeated).isEqualTo(first);
        assertThat(refusedWith(() -> mutate(id, "m1", availability(0, RemoteProto.BrokerAvailability.BROKER_AVAILABILITY_AVAILABLE))))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
        assertThat(backend.mutationsApplied).as("the refused request was not executed").hasSize(1);
    }

    @Test
    void c140_aMutationTheSessionCannotHonourIsRefusedUnsupportedNamingTheMissingIdsBeforeAnyRecordAndNothingIsExecuted() {
        String id = openWithMutations("k1");
        // The scripted backend advertises availability but not the crash.
        backend.notAdvertised = java.util.Set.of("cluster.mutation.set-broker-availability.crashed");

        RemoteProto.ErrorKind kind = refusedWith(() -> mutate(id, "m1",
                availability(0, RemoteProto.BrokerAvailability.BROKER_AVAILABILITY_CRASHED)));

        assertThat(kind).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(backend.mutationsApplied).isEmpty();
        assertNoRecord(id, "m1");
    }

    @Test
    void c141_aMutationThatStatesNoKindNoBrokerOrNoAvailabilityIsRefusedInvalidBeforeAnyRecordAndTheBackendIsNotCalled() {
        String id = openWithMutations("k1");

        assertThat(refusedWith(() -> mutate(id, "m1", RemoteProto.MutateStep.getDefaultInstance())))
                .as("no kind").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> mutate(id, "m2", availability(0, RemoteProto.BrokerAvailability.BROKER_AVAILABILITY_UNSPECIFIED))))
                .as("no availability (never read as available)").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> mutate(id, "m3", RemoteProto.MutateStep.newBuilder().setSetBrokerAvailability(
                        RemoteProto.SetBrokerAvailabilityMutation.newBuilder()
                                .setAvailability(RemoteProto.BrokerAvailability.BROKER_AVAILABILITY_UNAVAILABLE)).build())))
                .as("no broker (0 is a real broker, so not set is not 0)").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(backend.mutationsApplied).isEmpty();
        assertNoRecord(id, "m1");
        assertNoRecord(id, "m2");
        assertNoRecord(id, "m3");
    }

    @Test
    void c142_anAvailabilityChangeIsWitnessedByTheConnectionStatsAndTheFinishedTraceShowsOneCloseWithTheReasonOfTheOutage() {
        String id = openWithMutations("k1");
        backend.statesAdvertised = true;
        java.util.concurrent.atomic.AtomicReference<StateValue.ConnectionStatsValue> stats = new java.util.concurrent.atomic.AtomicReference<>(
                new StateValue.ConnectionStatsValue(Map.of(0, new StateValue.ConnectionCounts(2, 0, 2))));
        backend.stateScript = request -> snapshot(request.query(), stats.get(), OptionalLong.of(5), ConsistencyGuarantee.AT_LEAST_FRONTIER);

        RemoteProto.Operation down = mutate(id, "m1", availability(0, RemoteProto.BrokerAvailability.BROKER_AVAILABILITY_UNAVAILABLE));
        backend.last().outage(studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason.BROKER_UNAVAILABLE, "conn-1");
        backend.last().outage(studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason.BROKER_UNAVAILABLE, "conn-2");
        stats.set(new StateValue.ConnectionStatsValue(Map.of(0, new StateValue.ConnectionCounts(2, 3, 0, OptionalLong.of(1), OptionalLong.of(1)))));
        RemoteProto.StateWitness witness = session.state.readState(RemoteProto.ReadStateRequest.newBuilder()
                .setSessionId(id)
                .setQuery(RemoteProto.StateQuery.newBuilder().setConnectionStats(RemoteProto.ConnectionStatsQuery.newBuilder().addBrokers(0)))
                .setMinimum(RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER)
                .build());
        RemoteProto.Operation finished = session.sessions.finishSession(
                RemoteProto.FinishSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("f").build());

        assertThat(stateOf(down)).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        RemoteProto.ConnectionStatsValue.Broker counts = witness.getPresent().getConnectionStats().getBrokers(0);
        assertThat(counts.getBrokerId()).isZero();
        assertThat(counts.getOpen()).as("every admitted connection was closed locally").isZero();
        assertThat(counts.getAccepted()).as("a refused connection is Rejected and never Accepted").isEqualTo(2);
        assertThat(counts.getRejected()).isEqualTo(3);
        assertThat(counts.getTlsHandshakesCompleted()).as("TLS handshakes are reported when the backend reports them").isEqualTo(1);
        assertThat(counts.getTlsHandshakesFailed()).isEqualTo(1);
        List<RemoteProto.ObservedEvent> events = finished.getFinishSession().getComplete().getEventsList();
        assertThat(events).filteredOn(RemoteProto.ObservedEvent::hasConnectionClosed)
                .extracting(e -> e.getConnectionClosed().getReason())
                .containsOnly(RemoteProto.ConnectionCloseReason.CONNECTION_CLOSE_REASON_BROKER_UNAVAILABLE)
                .hasSize(2);
        assertThat(events).filteredOn(RemoteProto.ObservedEvent::hasConnectionClosed)
                .extracting(e -> e.getConnectionClosed().getConnectionId()).doesNotHaveDuplicates();
    }

    @Test
    void c166_aCloseOfABrokersConnectionsIsExecutedOncePerKeyReachesTheBackendExactlyAsSentAndIsRefusedWithoutABrokerOrWhenNotAdvertised() {
        String id = openWithMutations("k1");

        RemoteProto.Operation first = mutate(id, "m1", closeConnections(0));
        RemoteProto.Operation repeated = mutate(id, "m1", closeConnections(0));

        assertThat(stateOf(first)).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(first.getExecuteMutation().getKind()).isEqualTo("close-broker-connections");
        assertThat(backend.mutationsApplied)
                .as("the backend received exactly the mutation that was sent (0 being a real broker), once")
                .containsExactly(new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.CloseBrokerConnections(
                        new studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId(0)));
        assertThat(repeated).isEqualTo(first);
        assertThat(refusedWith(() -> mutate(id, "m1", closeConnections(1))))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
        assertThat(refusedWith(() -> mutate(id, "m2", RemoteProto.MutateStep.newBuilder().setCloseBrokerConnections(
                        RemoteProto.CloseBrokerConnectionsMutation.getDefaultInstance()).build())))
                .as("no broker (0 is a real broker, so not set is not 0)").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertNoRecord(id, "m2");

        assertThat(backend.mutationsApplied).hasSize(1);
        backend.notAdvertised = java.util.Set.of("cluster.mutation.close-broker-connections");
        String bare = openWithMutations("k2");
        assertThat(refusedWith(() -> mutate(bare, "m3", closeConnections(0))))
                .as("a session that does not advertise the mutation refuses it naming the id, never a no-op")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertNoRecord(bare, "m3");
        assertThat(backend.mutationsApplied).hasSize(1);
    }

    @Test
    void c167_aCloseOfABrokersConnectionsIsWitnessedByTheConnectionStatsAndTheFinishedTraceShowsOneCloseEachWithTheReasonConnectionsClosed() {
        String id = openWithMutations("k1");
        backend.statesAdvertised = true;
        java.util.concurrent.atomic.AtomicReference<StateValue.ConnectionStatsValue> stats = new java.util.concurrent.atomic.AtomicReference<>(
                new StateValue.ConnectionStatsValue(Map.of(0, new StateValue.ConnectionCounts(2, 0, 2))));
        backend.stateScript = request -> snapshot(request.query(), stats.get(), OptionalLong.of(5), ConsistencyGuarantee.AT_LEAST_FRONTIER);

        RemoteProto.Operation closed = mutate(id, "m1", closeConnections(0));
        backend.last().outage(studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason.CONNECTIONS_CLOSED, "conn-1");
        backend.last().outage(studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason.CONNECTIONS_CLOSED, "conn-2");
        stats.set(new StateValue.ConnectionStatsValue(Map.of(0, new StateValue.ConnectionCounts(3, 0, 1))));
        RemoteProto.StateWitness witness = session.state.readState(RemoteProto.ReadStateRequest.newBuilder()
                .setSessionId(id)
                .setQuery(RemoteProto.StateQuery.newBuilder().setConnectionStats(RemoteProto.ConnectionStatsQuery.newBuilder().addBrokers(0)))
                .setMinimum(RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER)
                .build());
        RemoteProto.Operation finished = session.sessions.finishSession(
                RemoteProto.FinishSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("f").build());

        assertThat(stateOf(closed)).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        RemoteProto.ConnectionStatsValue.Broker counts = witness.getPresent().getConnectionStats().getBrokers(0);
        assertThat(counts.getOpen()).as("open drops by the two closed and the one dialled afterwards is open").isEqualTo(1);
        assertThat(counts.getAccepted()).as("the broker stayed available: the new connection is Accepted").isEqualTo(3);
        assertThat(counts.getRejected()).as("and none is Rejected").isZero();
        List<RemoteProto.ObservedEvent> events = finished.getFinishSession().getComplete().getEventsList();
        assertThat(events).filteredOn(RemoteProto.ObservedEvent::hasConnectionClosed)
                .extracting(e -> e.getConnectionClosed().getReason())
                .containsOnly(RemoteProto.ConnectionCloseReason.CONNECTION_CLOSE_REASON_CONNECTIONS_CLOSED)
                .hasSize(2);
        assertThat(events).filteredOn(RemoteProto.ObservedEvent::hasConnectionClosed)
                .extracting(e -> e.getConnectionClosed().getConnectionId()).doesNotHaveDuplicates();
    }

    @Test
    void c168_theCloseReasonConnectionsClosedIsReadAsExactlyThatAndNeverAsAnOutageAPeerCloseOrAFault() {
        RemoteReader reader = new RemoteReader();

        assertThat(reader.closeReading(RemoteProto.ConnectionCloseReason.CONNECTION_CLOSE_REASON_CONNECTIONS_CLOSED))
                .isEqualTo(RemoteReader.CloseReading.CONNECTIONS_CLOSED)
                .isNotIn(RemoteReader.CloseReading.BROKER_UNAVAILABLE, RemoteReader.CloseReading.PEER,
                        RemoteReader.CloseReading.FAULT, RemoteReader.CloseReading.UNRECOGNISED);
    }

    @Test
    void c169_theTypedDetailsOfRequestsReachTheRemoteConsumerExactlyAsTheSessionReportedThemAndAreNotSetForOtherRequests() {
        String id = open("k1").getSessionId();
        var details = studio.goodlabs.kafka.kestrel.domain.event.RequestDetails.class;
        var topics = studio.goodlabs.kafka.kestrel.domain.event.RequestTopics.class;
        backend.last().requestWithDetails(10, 4, studio.goodlabs.kafka.kestrel.domain.event.RequestDetails.ofCoordinatorKeys(
                new studio.goodlabs.kafka.kestrel.domain.event.CoordinatorKeys(
                        java.util.OptionalInt.of(1), List.of("txn-b", "txn-a"), false)));
        backend.last().requestWithDetails(10, 0, studio.goodlabs.kafka.kestrel.domain.event.RequestDetails.ofCoordinatorKeys(
                new studio.goodlabs.kafka.kestrel.domain.event.CoordinatorKeys(java.util.OptionalInt.empty(), List.of("g"), true)));
        backend.last().requestWithDetails(9, 8, studio.goodlabs.kafka.kestrel.domain.event.RequestDetails.ofGroups(
                new studio.goodlabs.kafka.kestrel.domain.event.RequestGroups(List.of("g1", "g2"), false)));
        backend.last().requestWithDetails(3, 12, studio.goodlabs.kafka.kestrel.domain.event.RequestDetails.ofTopics(
                new studio.goodlabs.kafka.kestrel.domain.event.RequestTopics(false, List.of(
                        studio.goodlabs.kafka.kestrel.domain.event.RequestTopics.Target.of("a"),
                        new studio.goodlabs.kafka.kestrel.domain.event.RequestTopics.Target(
                                new studio.goodlabs.kafka.kestrel.domain.event.TopicReference.Unresolved("0102"), java.util.OptionalInt.empty())),
                        false)));
        backend.last().requestWithDetails(3, 9, studio.goodlabs.kafka.kestrel.domain.event.RequestDetails.ofTopics(
                new studio.goodlabs.kafka.kestrel.domain.event.RequestTopics(true, List.of(), false)));
        backend.last().requestWithDetails(2, 5, studio.goodlabs.kafka.kestrel.domain.event.RequestDetails.ofTopics(
                new studio.goodlabs.kafka.kestrel.domain.event.RequestTopics(false, List.of(
                        studio.goodlabs.kafka.kestrel.domain.event.RequestTopics.Target.of("a", 3)), true)));
        backend.last().requestWithDetails(0, 9, studio.goodlabs.kafka.kestrel.domain.event.RequestDetails.ofProduce(java.util.Optional.of(
                new studio.goodlabs.kafka.kestrel.domain.event.ProduceCompression(List.of(
                        new studio.goodlabs.kafka.kestrel.domain.event.ProduceCompression.BatchCodec(
                                new studio.goodlabs.kafka.kestrel.domain.event.PartitionReference(
                                        new studio.goodlabs.kafka.kestrel.domain.event.TopicReference.Resolved("a"), 1), 4)), false))));
        backend.last().requestWithDetails(26, 3, studio.goodlabs.kafka.kestrel.domain.event.RequestDetails.ofEndTxn(false));
        backend.last().requestWithDetails(12, 4, studio.goodlabs.kafka.kestrel.domain.event.RequestDetails.NONE);
        RemoteProto.Operation finished = session.sessions.finishSession(
                RemoteProto.FinishSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("f").build());

        List<RemoteProto.ObservedEvent.RequestObserved> requests = finished.getFinishSession().getComplete().getEventsList().stream()
                .filter(RemoteProto.ObservedEvent::hasRequestObserved).map(RemoteProto.ObservedEvent::getRequestObserved).toList();
        assertThat(requests).hasSize(9);
        RemoteProto.CoordinatorKeys txn = requests.get(0).getDetails().getCoordinatorKeys();
        assertThat(txn.getKeyType()).isEqualTo(1);
        assertThat(txn.getKeysList()).as("in wire order").containsExactly("txn-b", "txn-a");
        assertThat(txn.getTruncated()).isFalse();
        RemoteProto.CoordinatorKeys v0 = requests.get(1).getDetails().getCoordinatorKeys();
        assertThat(v0.hasKeyType()).as("a version with no key type reports none, which is not 0").isFalse();
        assertThat(v0.getTruncated()).as("a cut list says so").isTrue();
        assertThat(requests.get(2).getDetails().getGroups().getGroupsList()).containsExactly("g1", "g2");
        RemoteProto.RequestTopics named = requests.get(3).getDetails().getTopics();
        assertThat(named.getTargets(0).getTopicName()).isEqualTo("a");
        assertThat(named.getTargets(1).getTopicId()).as("an id that was not resolved is the id, never a name").isEqualTo("0102");
        assertThat(named.getTargets(0).hasPartition()).isFalse();
        assertThat(requests.get(4).getDetails().getTopics().getAllTopics()).isTrue();
        RemoteProto.RequestTopics listed = requests.get(5).getDetails().getTopics();
        assertThat(listed.getTargets(0).getPartition()).isEqualTo(3);
        assertThat(listed.getTruncated()).isTrue();
        RemoteProto.RequestDetails produce = requests.get(6).getDetails();
        assertThat(produce.getProduceCompression().getBatches(0).getCodec()).isEqualTo(4);
        assertThat(produce.getProduceCompression().getBatches(0).getPartition().getPartition()).isEqualTo(1);
        RemoteProto.RequestDetails endTxn = requests.get(7).getDetails();
        assertThat(endTxn.hasEndTxnCommit()).as("an abort is a reported false").isTrue();
        assertThat(endTxn.getEndTxnCommit()).isFalse();
        assertThat(requests.get(8).hasDetails()).as("a request with no details has no member, not an empty one").isFalse();
        for (int i : new int[] {0, 1}) {
            RemoteProto.RequestDetails d = requests.get(i).getDetails();
            assertThat(d.hasGroups() || d.hasTopics() || d.hasProduceCompression() || d.hasEndTxnCommit())
                    .as("a FindCoordinator reports only its keys").isFalse();
        }
        assertThat(requests.get(7).getDetails().hasCoordinatorKeys() || requests.get(7).hasProduceAcks()).isFalse();
        assertThat(details).isNotNull();
        assertThat(topics).isNotNull();
    }

    @Test
    void c170_aReaderNeverReadsAnUnsetDetailAsAValueACutListAsWholeOrAnUnknownKeyTypeAsAGroup() {
        RemoteReader reader = new RemoteReader();
        RemoteProto.RequestDetails unset = RemoteProto.RequestDetails.getDefaultInstance();

        assertThat(unset.hasEndTxnCommit() || unset.hasCoordinatorKeys() || unset.hasGroups()
                || unset.hasTopics() || unset.hasProduceCompression())
                .as("members that are not set are not zero, false or empty: they are not reported").isFalse();
        RemoteProto.RequestDetails carried = RemoteProto.RequestDetails.newBuilder().setEndTxnCommit(false).build();
        assertThat(carried.hasEndTxnCommit())
                .as("a commit flag of false is a carried value, distinct from not reported").isTrue();

        assertThat(reader.keyType(RemoteProto.CoordinatorKeys.getDefaultInstance()))
                .as("version 0 has no key type").isEqualTo(RemoteReader.KeyTypeReading.NOT_REPORTED);
        assertThat(reader.keyType(RemoteProto.CoordinatorKeys.newBuilder().setKeyType(0).build()))
                .isEqualTo(RemoteReader.KeyTypeReading.GROUP);
        assertThat(reader.keyType(RemoteProto.CoordinatorKeys.newBuilder().setKeyType(1).build()))
                .isEqualTo(RemoteReader.KeyTypeReading.TRANSACTION);
        assertThat(reader.keyType(RemoteProto.CoordinatorKeys.newBuilder().setKeyType(77).build()))
                .as("a key type of a newer schema is never read as a group").isEqualTo(RemoteReader.KeyTypeReading.UNRECOGNISED);
        assertThat(reader.isWhole(true)).as("a cut list is a prefix, never the whole").isFalse();
        assertThat(reader.isWhole(false)).isTrue();
    }

    private static RemoteProto.StateQuery transactionQuery(String transactionalId) {
        return RemoteProto.StateQuery.newBuilder()
                .setTransactionState(RemoteProto.TransactionStateQuery.newBuilder().setTransactionalId(transactionalId)).build();
    }

    @Test
    void c155_aTransactionStateIsAWitnessOfTheIdAskedForAnAbsentIdDoesNotExistAndAnOpenTransactionStatesItsStartAndPartitions() {
        backend.stateScript = request -> {
            String asked = ((studio.goodlabs.kafka.kestrel.domain.state.StateQuery.TransactionState) request.query()).transactionalId();
            StateValue value = asked.equals("open")
                    ? new StateValue.TransactionStateValue("open", true, "Ongoing", 7, 2, 45_000, OptionalLong.of(1_700_000_000_000L),
                            List.of(new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition("t", 1),
                                    new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition("t", 0)))
                    : asked.equals("idle")
                            ? new StateValue.TransactionStateValue("idle", true, "Empty", 8, 0, 30_000, OptionalLong.empty(), List.of())
                            : new StateValue.TransactionStateValue(asked, false, "", 0, 0, 0, OptionalLong.empty(), List.of());
            return snapshot(request.query(), value, OptionalLong.of(5), ConsistencyGuarantee.AT_LEAST_FRONTIER);
        };
        String id = open("k1").getSessionId();
        RemoteProto.StateGuarantee unordered = RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED;

        RemoteProto.TransactionStateValue open = session.state.readState(read(id, transactionQuery("open"), unordered))
                .getPresent().getTransactionState();
        RemoteProto.TransactionStateValue idle = session.state.readState(read(id, transactionQuery("idle"), unordered))
                .getPresent().getTransactionState();
        RemoteProto.TransactionStateValue absent = session.state.readState(read(id, transactionQuery("never"), unordered))
                .getPresent().getTransactionState();

        assertThat(open.getTransactionalId()).isEqualTo("open");
        assertThat(open.getExists()).isTrue();
        assertThat(open.getState()).isEqualTo("Ongoing");
        assertThat(open.getProducerId()).isEqualTo(7);
        assertThat(open.getProducerEpoch()).isEqualTo(2);
        assertThat(open.getTimeoutMs()).isEqualTo(45_000);
        assertThat(open.getStartMs()).isEqualTo(1_700_000_000_000L);
        assertThat(open.getPartitionsList()).as("in topic and partition order").extracting(p -> p.getTopic() + "-" + p.getPartition())
                .containsExactly("t-0", "t-1");
        assertThat(idle.getExists()).isTrue();
        assertThat(idle.hasStartMs()).as("no transaction is open, so no start is stated: not set is not zero").isFalse();
        assertThat(idle.getPartitionsCount()).isZero();
        assertThat(absent.getExists()).as("an id the backend has no producer for does not exist").isFalse();
        assertThat(absent.hasState() || absent.hasProducerId() || absent.hasProducerEpoch() || absent.hasTimeoutMs() || absent.hasStartMs())
                .as("and states nothing else, which is not an empty transaction").isFalse();
        assertThat(refusedWith(() -> session.state.readState(read(id, transactionQuery(""), unordered))))
                .as("a query names its transactional id").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
    }

    @Test
    void c156_aTransactionStateThatContradictsItselfIsNeverReadAsAnEmptyTransaction() {
        RemoteReader reader = new RemoteReader();
        RemoteProto.StateWitness well = RemoteProto.StateWitness.newBuilder()
                .setPresent(RemoteProto.StateValue.newBuilder().setTransactionState(RemoteProto.TransactionStateValue.newBuilder()
                        .setTransactionalId("t").setExists(false)))
                .setGuarantee(RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED).setProvenance("p").build();
        RemoteProto.StateWitness absentWithAState = well.toBuilder().setPresent(RemoteProto.StateValue.newBuilder()
                .setTransactionState(RemoteProto.TransactionStateValue.newBuilder().setTransactionalId("t").setExists(false).setState("Ongoing"))).build();
        RemoteProto.StateWitness presentWithNoState = well.toBuilder().setPresent(RemoteProto.StateValue.newBuilder()
                .setTransactionState(RemoteProto.TransactionStateValue.newBuilder().setTransactionalId("t").setExists(true))).build();
        RemoteProto.StateWitness presentWithAState = well.toBuilder().setPresent(RemoteProto.StateValue.newBuilder()
                .setTransactionState(RemoteProto.TransactionStateValue.newBuilder().setTransactionalId("t").setExists(true).setState("Empty"))).build();

        assertThat(reader.witness(well)).isEqualTo(RemoteReader.WitnessReading.PRESENT);
        assertThat(reader.witness(presentWithAState)).isEqualTo(RemoteReader.WitnessReading.PRESENT);
        assertThat(reader.witness(absentWithAState)).as("an id that does not exist states nothing").isEqualTo(RemoteReader.WitnessReading.UNRECOGNISED);
        assertThat(reader.witness(presentWithNoState)).as("an id that exists states its state").isEqualTo(RemoteReader.WitnessReading.UNRECOGNISED);
    }

    @Test
    void c143_anUnspecifiedOrUnknownCloseReasonIsNeverReadAsAPeerCloseAnOutageOrACrash() {
        RemoteReader reader = new RemoteReader();

        assertThat(reader.closeReading(RemoteProto.ConnectionCloseReason.CONNECTION_CLOSE_REASON_BROKER_UNAVAILABLE))
                .isEqualTo(RemoteReader.CloseReading.BROKER_UNAVAILABLE);
        assertThat(reader.closeReading(RemoteProto.ConnectionCloseReason.CONNECTION_CLOSE_REASON_BROKER_CRASHED))
                .isEqualTo(RemoteReader.CloseReading.BROKER_CRASHED);
        assertThat(reader.closeReading(RemoteProto.ConnectionCloseReason.CONNECTION_CLOSE_REASON_UNSPECIFIED))
                .isEqualTo(RemoteReader.CloseReading.UNRECOGNISED);
        // A value of a newer schema: protobuf keeps the number and reports it as UNRECOGNIZED, which is not any cause.
        RemoteProto.ObservedEvent.ConnectionClosed newer = RemoteProto.ObservedEvent.ConnectionClosed.newBuilder()
                .setReasonValue(99).build();
        assertThat(newer.getReason()).isEqualTo(RemoteProto.ConnectionCloseReason.UNRECOGNIZED);
        assertThat(reader.closeReading(newer.getReason())).isEqualTo(RemoteReader.CloseReading.UNRECOGNISED);
    }

    @Test
    void c144_aMutationWhoseEffectIsUnknownIsUnresolvedNeverASuccessAndHoldsTheMutationBoundaryUntilTheSessionEnds() {
        String id = openWithMutations("k1");
        backend.mutationFailure = () -> new BackendError.Unresolved(
                "executing mutation set-broker-availability", BackendError.Unresolved.Cause.TRANSPORT, "the connection broke", null);

        RemoteProto.Operation unknown = mutate(id, "m1", availability(0, RemoteProto.BrokerAvailability.BROKER_AVAILABILITY_UNAVAILABLE));

        assertThat(stateOf(unknown)).isEqualTo(RemoteProto.OperationState.UNRESOLVED);
        assertThat(unknown.getResultCase()).as("an unresolved mutation is never a success").isNotEqualTo(RemoteProto.Operation.ResultCase.EXECUTE_MUTATION);
        assertThat(mutate(id, "m1", availability(0, RemoteProto.BrokerAvailability.BROKER_AVAILABILITY_UNAVAILABLE)))
                .as("the same key returns the record and never executes twice").isEqualTo(unknown);
        backend.mutationFailure = null;
        assertThat(refusedWith(() -> mutate(id, "m2", availability(0, RemoteProto.BrokerAvailability.BROKER_AVAILABILITY_AVAILABLE))))
                .as("the boundary of cluster mutations is held until the session ends")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNRESOLVED_CONFLICT);
        assertNoRecord(id, "m2");
        assertThat(backend.mutationsApplied).isEmpty();
    }

    private void assertNothingArmed(String id) {
        assertThat(backend.last().armedRules()).as("nothing was armed in the backend").isEmpty();
        assertThat(armedIn(id)).as("nothing is in the ledger").isEmpty();
    }

    private void assertNoRecord(String id, String key) {
        assertThat(refusedWith(() -> session.operations.get(RemoteProto.GetOperationRequest.newBuilder()
                        .setSessionId(id).setIdempotencyKey(key).build())))
                .as("a refusal creates no record").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
    }

    @Test
    void c44_aFaultTheSessionCannotHonourOrAValueTheHostDoesNotKnowIsRefusedUnsupportedNamingWhatIsMissingAndNothingIsArmed() {
        String id = openWithFaults("k1");
        RemoteProto.FaultRuleSpec beforeSend = returnsError("r1").toBuilder().setPhase(RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_SEND).build();
        RemoteProto.FaultRuleSpec otherCode = returnsError("r2").toBuilder().setAction(RemoteProto.FaultAction.newBuilder()
                .setReturnError(RemoteProto.ReturnErrorAction.newBuilder().setErrorCode(99))).build();
        RemoteProto.FaultRuleSpec futurePhase = returnsError("r3").toBuilder().setPhaseValue(77).build();

        StatusRuntimeException refusedSend = refusal(() -> arm(id, "a1", beforeSend));
        StatusRuntimeException refusedCode = refusal(() -> arm(id, "a2", otherCode));
        StatusRuntimeException refusedPhase = refusal(() -> arm(id, "a3", futurePhase));
        StatusRuntimeException refusedFeature = refusal(() -> session.faults.armFault(RemoteProto.ArmFaultRequest.newBuilder()
                .setSessionId(id).setIdempotencyKey("a4").setRule(returnsError("r4")).addRequiredFeatures("fault.v99").build()));

        assertThat(RemoteClient.kindOf(refusedSend)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(RemoteClient.detailOf(refusedSend).getMissingCapabilityIdsList()).containsExactly("fault.before-send.error.api-0.code-10");
        assertThat(RemoteClient.kindOf(refusedCode)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(RemoteClient.detailOf(refusedCode).getMissingCapabilityIdsList()).containsExactly("fault.before-apply.error.api-0.code-99");
        assertThat(RemoteClient.kindOf(refusedPhase)).as("a phase this host does not know is refused, never read as another one")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(RemoteClient.detailOf(refusedPhase).getMissingCapabilityIdsList()).containsExactly("fault.phase.77");
        assertThat(RemoteClient.kindOf(refusedFeature)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(RemoteClient.detailOf(refusedFeature).getMissingCapabilityIdsList()).containsExactly("fault.v99");
        assertThat(backend.arms.get()).as("the backend was never asked").isZero();
        assertNothingArmed(id);
        for (String key : List.of("a1", "a2", "a3", "a4")) {
            assertNoRecord(id, key);
        }
    }

    private static RemoteProto.FaultRuleSpec adminErrorRule(String ruleId, String topic) {
        RemoteProto.FaultSelector.Builder selector = RemoteProto.FaultSelector.newBuilder()
                .setApiKey(19).setOccurrence(1).setScope(RemoteProto.OccurrenceScope.OCCURRENCE_SCOPE_CLUSTER);
        if (topic != null) {
            selector.setTopic(topic);
        }
        return RemoteProto.FaultRuleSpec.newBuilder()
                .setRuleId(ruleId)
                .setSelector(selector)
                .setPhase(RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY)
                .setAction(RemoteProto.FaultAction.newBuilder()
                        .setReturnError(RemoteProto.ReturnErrorAction.newBuilder().setErrorCode(41)))
                .build();
    }

    /**
     * The compatibility case of the administrative topic predicate (ADR-0005 amendment of #58): a backend with the capabilities of an
     * earlier release, which honours NOT_CONTROLLER on CreateTopics but has no {@code fault.match.api-19.topic}. The unscoped rule is
     * armed; the topic-scoped rule is refused UNSUPPORTED naming exactly the missing cell, before the backend is asked, and is never
     * armed as an unscoped rule that would fail every CreateTopics.
     */
    @Test
    void aTopicPredicateOnAnAdministrationErrorTheSessionLacksIsRefusedUnsupportedNamingExactlyItAndNothingIsArmedForIt() {
        String id = openWithFaults("k1");

        arm(id, "a1", adminErrorRule("unscoped", null));
        assertThat(backend.arms.get()).as("the unscoped rule reached the backend").isEqualTo(1);

        StatusRuntimeException refused = refusal(() -> arm(id, "a2", adminErrorRule("scoped", "wanted")));

        assertThat(RemoteClient.kindOf(refused)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(RemoteClient.detailOf(refused).getMissingCapabilityIdsList()).containsExactly("fault.match.api-19.topic");
        assertThat(backend.arms.get()).as("the backend was never asked to arm the scoped rule").isEqualTo(1);
        assertThat(backend.last().armedRules()).extracting(studio.goodlabs.kafka.kestrel.domain.fault.RuleId::value).containsExactly("unscoped");
        assertThat(armedIn(id)).as("only the unscoped rule is in the ledger").containsExactly("unscoped");
        assertNoRecord(id, "a2");
    }

    @Test
    void aSessionThatAdvertisesNoFaultsRefusesToArmNamingFaultArming() {
        String id = open("k1").getSessionId();

        StatusRuntimeException refused = refusal(() -> arm(id, "a1", returnsError("r1")));

        assertThat(RemoteClient.kindOf(refused)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(RemoteClient.detailOf(refused).getMissingCapabilityIdsList()).contains("fault.arming");
        assertNoRecord(id, "a1");
    }

    @Test
    void c45_aRuleThatDoesNotSayWhatItMeansIsRefusedInvalidAndNothingIsArmed() {
        String id = openWithFaults("k1");
        RemoteProto.FaultRuleSpec base = returnsError("r1");
        java.util.Map<String, RemoteProto.FaultRuleSpec> cases = new java.util.LinkedHashMap<>();
        cases.put("no rule id", base.toBuilder().setRuleId("").build());
        cases.put("no selector", base.toBuilder().clearSelector().build());
        cases.put("no api key (0 is Produce, so unset is not 0)", base.toBuilder().setSelector(base.getSelector().toBuilder().clearApiKey()).build());
        cases.put("a negative api key", base.toBuilder().setSelector(base.getSelector().toBuilder().setApiKey(-1)).build());
        cases.put("an occurrence of 0", base.toBuilder().setSelector(base.getSelector().toBuilder().setOccurrence(0)).build());
        cases.put("no scope", base.toBuilder().setSelector(base.getSelector().toBuilder().setScope(RemoteProto.OccurrenceScope.OCCURRENCE_SCOPE_UNSPECIFIED)).build());
        cases.put("a partition without a topic", base.toBuilder().setSelector(base.getSelector().toBuilder().clearTopic()).build());
        cases.put("no phase", base.toBuilder().setPhase(RemoteProto.RequestPhase.REQUEST_PHASE_UNSPECIFIED).build());
        cases.put("no action", base.toBuilder().clearAction().build());
        cases.put("an error action with no code (0 is a real code, so unset is not 0)", base.toBuilder().setAction(
                RemoteProto.FaultAction.newBuilder().setReturnError(RemoteProto.ReturnErrorAction.getDefaultInstance())).build());
        cases.put("an observe rule that is not before apply", observes("r1").toBuilder()
                .setPhase(RemoteProto.RequestPhase.REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE).build());
        int key = 0;

        for (java.util.Map.Entry<String, RemoteProto.FaultRuleSpec> invalid : cases.entrySet()) {
            String k = "a" + (++key);
            assertThat(refusedWith(() -> arm(id, k, invalid.getValue())))
                    .as(invalid.getKey()).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
            assertNoRecord(id, k);
        }

        assertThat(backend.arms.get()).as("the backend was never asked").isZero();
        assertNothingArmed(id);
        // A request that needs no key or names no kind is refused as well.
        assertThat(refusedWith(() -> arm(id, "", base))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> waitFor(id, "r1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_UNSPECIFIED, 100)))
                .isIn(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
    }

    @Test
    void c46_armingARuleIdThatIsAlreadyArmedIsRefusedAlreadyExistsLeavesTheFirstArmedAndTheIdIsReusableOnceDisarmed() {
        String id = openWithFaults("k1");
        arm(id, "a1", returnsError("r1"));

        assertThat(refusedWith(() -> arm(id, "a2", losesTheAcknowledgment("r1")))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_ALREADY_EXISTS);

        assertNoRecord(id, "a2");
        assertThat(backend.arms.get()).as("the backend was not asked a second time").isEqualTo(1);
        assertThat(armedIn(id)).containsExactly("r1");
        assertThat(backend.last().ruleOf("r1").phase()).as("the first rule is untouched")
                .isEqualTo(studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_APPLY);
        disarm(id, "d1", "r1");
        RemoteProto.Operation again = arm(id, "a3", losesTheAcknowledgment("r1"));
        assertThat(stateOf(again)).as("a disarmed id is free again").isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(armedIn(id)).containsExactly("r1");
    }

    @Test
    void c47_aRuleThatWasNeverArmedIsNotFoundAndADisarmedRuleStaysReadableAsDisarmedAndItsWaitIsReleasedNotAFire() {
        String id = openWithFaults("k1");
        arm(id, "a1", returnsError("r1"));
        disarm(id, "d1", "r1");

        assertThat(refusedWith(() -> statusOf(id, "never"))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        assertThat(refusedWith(() -> waitFor(id, "never", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_FIRED, 100)))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        assertThat(refusedWith(() -> disarm(id, "d2", "never"))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        assertNoRecord(id, "d2");
        RemoteProto.FaultStatus stale = statusOf(id, "r1");
        RemoteProto.WaitFaultResponse released = waitFor(id, "r1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_FIRED, 5_000);

        assertThat(stale.getState()).isEqualTo(RemoteProto.FaultState.FAULT_STATE_DISARMED);
        assertThat(released.getResultCase()).as("a handle that stopped listening says nothing about absence")
                .isEqualTo(RemoteProto.WaitFaultResponse.ResultCase.RELEASED);
    }

    @Test
    void c48_afterTheSessionEndedEveryFaultCommandAndReadIsRefusedAsEndedAndARecordedKeyIsStillAnswered() {
        String id = openWithFaults("k1");
        RemoteProto.Operation armed = arm(id, "a1", returnsError("r1"));
        session.sessions.closeSession(RemoteProto.CloseSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("c").build());

        assertThat(refusedWith(() -> arm(id, "a2", returnsError("r2")))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_SESSION_ENDED);
        assertThat(refusedWith(() -> disarm(id, "d1", "r1"))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_SESSION_ENDED);
        assertThat(refusedWith(() -> disarmAll(id, "x1"))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_SESSION_ENDED);
        assertThat(refusedWith(() -> waitFor(id, "r1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_FIRED, 100)))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_SESSION_ENDED);
        assertThat(refusedWith(() -> statusOf(id, "r1"))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_SESSION_ENDED);
        assertThat(refusedWith(() -> armedIn(id))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_SESSION_ENDED);
        assertNoRecord(id, "a2");
        assertThat(arm(id, "a1", returnsError("r1"))).as("a retry of a recorded key still returns the record").isEqualTo(armed);
        assertThat(backend.arms.get()).isEqualTo(1);
    }

    private static boolean waiterInFlight() {
        return inFlight("SessionFaultLifecycle$Handle", "await");
    }

    /** Whether some thread is, right now, inside {@code method} of a class whose name contains {@code classPart}. */
    private static boolean inFlight(String classPart, String method) {
        return Thread.getAllStackTraces().values().stream().anyMatch(stack -> java.util.Arrays.stream(stack)
                .anyMatch(frame -> frame.getClassName().contains(classPart) && frame.getMethodName().equals(method)));
    }

    private static void awaitCondition(String what, java.util.function.BooleanSupplier condition) {
        long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > limit) {
                throw new AssertionError("timed out waiting for " + what);
            }
            java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(2));
        }
    }

    @Test
    void c49_cancellingAWaitReleasesTheWaiterLeavesTheRuleArmedAndALaterDisarmAllLeavesNothingBehind() throws Exception {
        String id = openWithFaults("k1");
        arm(id, "a1", returnsError("r1"));
        io.grpc.Context.CancellableContext call = io.grpc.Context.current().withCancellation();
        Future<RemoteProto.WaitFaultResponse> waiting = threads.submit(
                () -> call.call(() -> waitFor(id, "r1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_FIRED, 100_000)));
        awaitCondition("the host to be waiting", HostContractTest::waiterInFlight);

        call.cancel(null);

        assertThatThrownBy(() -> waiting.get(15, TimeUnit.SECONDS)).hasRootCauseInstanceOf(StatusRuntimeException.class)
                .rootCause().satisfies(e -> assertThat(((StatusRuntimeException) e).getStatus().getCode()).isEqualTo(io.grpc.Status.Code.CANCELLED));
        awaitCondition("the host's waiter to be released", () -> !waiterInFlight());
        assertThat(statusOf(id, "r1").getState()).as("cancelling a wait is not a disarm").isEqualTo(RemoteProto.FaultState.FAULT_STATE_ARMED);
        assertThat(waitFor(id, "r1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_FIRED, 100).getResultCase())
                .as("a later wait on the same rule is served").isEqualTo(RemoteProto.WaitFaultResponse.ResultCase.TIMED_OUT);
        RemoteProto.Operation cleaned = disarmAll(id, "x1");
        assertThat(cleaned.getDisarmAllFaults().getResidualList()).isEmpty();
        assertNothingArmed(id);
        assertThat(backend.subscriptionsEnded.get()).as("no subscription is left running").isEqualTo(backend.subscriptionsOpened.get());
    }

    @Test
    void c50_faultMutationsConsumeOperationRecordsAndAtTheCapANewKeyIsRefusedWhileWaitsAndReadsAreFree() throws IOException {
        startWith(HostLimits.defaults().withMaxOperationRecordsPerSession(2));
        String id = openWithFaults("k1");
        RemoteProto.Operation first = arm(id, "a1", returnsError("r1"));
        arm(id, "a2", observes("r2"));

        for (int i = 0; i < 5; i++) {
            statusOf(id, "r1");
            armedIn(id);
            waitFor(id, "r1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_FIRED, 20);
        }

        assertThat(refusedWith(() -> arm(id, "a3", returnsError("r3")))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_RESOURCE_EXHAUSTED);
        assertThat(refusedWith(() -> disarm(id, "d1", "r1"))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_RESOURCE_EXHAUSTED);
        assertThat(refusedWith(() -> disarmAll(id, "x1"))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_RESOURCE_EXHAUSTED);
        assertThat(arm(id, "a1", returnsError("r1"))).as("every recorded key is still answered").isEqualTo(first);
        assertThat(backend.arms.get()).isEqualTo(2);
        assertThat(stateOf(session.sessions.closeSession(
                        RemoteProto.CloseSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("c").build())))
                .as("a close is still admitted at the cap, and releases every rule").isEqualTo(RemoteProto.OperationState.SUCCEEDED);
    }

    @Test
    void c51_aCommandOnARuleThatFindsAnotherInFlightIsRefusedBusyCreatesNoRecordAndAnotherRuleIsNotBlocked() throws Exception {
        String id = openWithFaults("k1");
        backend.armGateRule = "r1";
        backend.armEntered = new CountDownLatch(1);
        backend.armGate = new CountDownLatch(1);
        Future<RemoteProto.Operation> inFlight = threads.submit(() -> arm(id, "a1", returnsError("r1")));
        assertThat(backend.armEntered.await(15, TimeUnit.SECONDS)).isTrue();

        StatusRuntimeException busy = refusal(() -> arm(id, "a2", losesTheAcknowledgment("r1")));
        assertThat(RemoteClient.kindOf(busy)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_BUSY);
        assertThat(RemoteClient.detailOf(busy).getRetryable()).isTrue();
        assertThat(refusedWith(() -> disarm(id, "d1", "r1"))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_BUSY);
        assertThat(refusedWith(() -> disarmAll(id, "x1"))).as("disarming everything waits for the rule in flight")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_BUSY);
        assertNoRecord(id, "a2");
        assertNoRecord(id, "x1");
        RemoteProto.Operation pending = session.operations.get(
                RemoteProto.GetOperationRequest.newBuilder().setSessionId(id).setIdempotencyKey("a1").build());
        assertThat(pending.getState()).as("the same key is the retry and reads the operation as it stands")
                .isEqualTo(RemoteProto.OperationState.PENDING);
        assertThat(stateOf(arm(id, "a3", observes("r2")))).as("another rule is another boundary").isEqualTo(RemoteProto.OperationState.SUCCEEDED);

        backend.armGate.countDown();

        assertThat(stateOf(inFlight.get(15, TimeUnit.SECONDS))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(armedIn(id)).containsExactlyInAnyOrder("r1", "r2");
        assertThat(refusedWith(() -> arm(id, "a2", losesTheAcknowledgment("r1"))))
                .as("once the boundary is free the retry meets the rule that landed: it is already armed")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_ALREADY_EXISTS);
    }

    @Test
    void c52_anArmWhoseEffectIsUnknownIsUnresolvedNeverASuccessAndItsRuleKeepsItsBoundaryUntilTheSessionEnds() {
        String id = openWithFaults("k1");
        backend.armApplies = true;
        backend.armFailure = () -> new BackendError.Unresolved("arming rule r1", BackendError.Unresolved.Cause.TRANSPORT, "the connection broke", null);

        RemoteProto.Operation unknown = arm(id, "a1", returnsError("r1"));
        backend.armFailure = null;

        assertThat(stateOf(unknown)).isEqualTo(RemoteProto.OperationState.UNRESOLVED);
        assertThat(unknown.getResultCase()).as("never a success").isEqualTo(RemoteProto.Operation.ResultCase.RESULT_NOT_SET);
        assertThat(unknown.getError().getUnresolvedCause()).isEqualTo(RemoteProto.UnresolvedCause.UNRESOLVED_CAUSE_TRANSPORT);
        assertThat(arm(id, "a1", returnsError("r1"))).as("the same key returns the record and never executes twice").isEqualTo(unknown);
        assertThat(backend.arms.get()).isEqualTo(1);
        // The rule's boundary is held, though the backend is healthy again: nothing infers that the rule is not armed.
        assertThat(refusedWith(() -> arm(id, "a2", returnsError("r1")))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNRESOLVED_CONFLICT);
        assertThat(refusedWith(() -> disarm(id, "d1", "r1"))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNRESOLVED_CONFLICT);
        assertNoRecord(id, "a2");
        assertNoRecord(id, "d1");
        // Another rule is another boundary, and disarming everything is still admitted and reports what it did.
        assertThat(stateOf(arm(id, "a3", observes("r2")))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        RemoteProto.Operation cleaned = disarmAll(id, "x1");
        assertThat(cleaned.getDisarmAllFaults().getResidualList()).isEmpty();
        assertThat(backend.last().armedRules()).as("the lifecycle rolled the rule back by id").isEmpty();
        assertThat(refusedWith(() -> arm(id, "a4", returnsError("r1"))))
                .as("the boundary is held until the session ends, even once a disarm succeeded")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNRESOLVED_CONFLICT);
        assertThat(session.sessions.finishSession(RemoteProto.FinishSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("f").build())
                .getFinishSession().getTraceCase()).as("the session can still end with its evidence").isEqualTo(RemoteProto.FinishSessionResult.TraceCase.COMPLETE);
    }

    @Test
    void anArmThatThrowsAnIllegalStateAfterInstallingWithAFailedRollbackIsUnresolvedAndKeepsItsBoundaryWhileATrueDuplicateIsStillAlreadyExists() {
        String id = openWithFaults("k1");
        backend.armApplies = true;
        backend.armFailure = () -> new IllegalStateException("the backend failed after installing the rule");
        backend.disarmFailure = () -> new BackendError.TransportFailure("the connection to the backend broke", null);

        RemoteProto.Operation unknown = arm(id, "a1", returnsError("r1"));
        backend.armFailure = null;
        backend.disarmFailure = null;

        assertThat(stateOf(unknown)).as("the rule may still exist: not a definite failure").isEqualTo(RemoteProto.OperationState.UNRESOLVED);
        assertThat(unknown.getError().getKind()).isNotEqualTo(RemoteProto.ErrorKind.ERROR_KIND_ALREADY_EXISTS);
        assertThat(refusedWith(() -> arm(id, "a2", returnsError("r1")))).as("its boundary is held until the session ends")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNRESOLVED_CONFLICT);
        assertNoRecord(id, "a2");

        // The opposite case: a rule that is plainly armed is a duplicate, established before anything is installed.
        assertThat(stateOf(arm(id, "b1", observes("r2")))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(refusedWith(() -> arm(id, "b2", observes("r2")))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_ALREADY_EXISTS);
        assertThat(backend.arms.get()).as("the duplicate never reached the backend").isEqualTo(2);
    }

    @Test
    void c53_disarmingEverythingThatCannotBeDisarmedReportsEachResidualAndTheOperationStaysASuccessWhoseReportIsTheAnswer() {
        String id = openWithFaults("k1");
        arm(id, "a1", returnsError("r1"));
        arm(id, "a2", observes("r2"));
        backend.disarmFailure = () -> new BackendError.TransportFailure("the connection to the backend broke", null);

        RemoteProto.Operation report = disarmAll(id, "x1");

        assertThat(stateOf(report)).as("the report is the answer").isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(report.getDisarmAllFaults().getDisarmedList()).isEmpty();
        assertThat(report.getDisarmAllFaults().getResidualList()).extracting(RemoteProto.ResidualFault::getRuleId)
                .containsExactlyInAnyOrder("r1", "r2");
        assertThat(report.getDisarmAllFaults().getResidualList()).allSatisfy(r -> assertThat(r.getReason()).isNotBlank());
        assertThat(armedIn(id)).as("what could not be disarmed is still in the ledger").containsExactlyInAnyOrder("r1", "r2");
        backend.disarmFailure = null;
        RemoteProto.Operation finished = disarmAll(id, "x2");
        assertThat(finished.getDisarmAllFaults().getDisarmedList()).containsExactlyInAnyOrder("r1", "r2");
        assertThat(finished.getDisarmAllFaults().getResidualList()).isEmpty();
        assertNothingArmed(id);
    }

    @Test
    void c55_aHostStartedWithoutFaultsIsExactlyThePreviousSurfaceAndAHostWithFaultsAdvertisesTheFaultFeatures() throws IOException {
        List<String> faultFeatures = List.of(
                "fault.v1", "fault.action.return-error.v1", "fault.action.disconnect-connection.v1", "fault.action.observe.v1");
        assertThat(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList())
                .as("a host with faults advertises the wire shape of every action kind").containsAll(faultFeatures);

        startWith(HostLimits.defaults(), true, false);
        RemoteProto.GetCapabilitiesResponse capabilities = principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance());

        assertThat(capabilities.getSupportedFeaturesList()).noneMatch(feature -> feature.startsWith("fault."));
        assertThat(capabilities.getSupportedFeaturesList()).as("witnesses are a separate switch").contains("witness.v1");
        StatusRuntimeException requiredAtHost = refusal(() -> principal.host.getCapabilities(
                RemoteProto.GetCapabilitiesRequest.newBuilder().addRequiredFeatures("fault.v1").build()));
        StatusRuntimeException requiredAtCreate = refusal(() -> principal.sessions.createSession(
                RemoteClient.create("k1", SESSION).addRequiredFeatures("fault.v1").build()));
        assertThat(RemoteClient.kindOf(requiredAtHost)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(RemoteClient.detailOf(requiredAtHost).getMissingCapabilityIdsList()).containsExactly("fault.v1");
        assertThat(RemoteClient.kindOf(requiredAtCreate)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(backend.sessions).as("a refused create provisioned nothing").isEmpty();
        // The service is not served: a standard UNIMPLEMENTED, which carries no typed detail and is read as unsupported.
        String id = openWithFaults("k2");
        StatusRuntimeException unserved = refusal(() -> arm(id, "a1", returnsError("r1")));
        assertThat(unserved.getStatus().getCode()).isEqualTo(io.grpc.Status.Code.UNIMPLEMENTED);
        assertThat(RemoteClient.detailOf(unserved)).isNull();
        // Every earlier call is served unchanged.
        backend.stateScript = request -> snapshot(request.query(),
                new StateValue.PartitionOffsetsValue(Map.of(T0, new StateValue.PartitionOffset(0, 0, OptionalLong.empty()))),
                OptionalLong.of(1), ConsistencyGuarantee.AT_LEAST_FRONTIER);
        assertThat(session.state.readState(read(id, offsets(ref("t", 0)), RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER))
                .getAnswerCase()).isEqualTo(RemoteProto.StateWitness.AnswerCase.PRESENT);
        assertThat(stateOf(session.sessions.finishSession(RemoteProto.FinishSessionRequest.newBuilder()
                .setSessionId(id).setIdempotencyKey("f").build()))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
    }

    @Test
    void c54_anUnsetOrUnknownWaitResultAFiredResultWithNoFireAnUnknownFaultStateAndADisarmReportThatIsNotCleanAreNeverReadAsAFireAKnownStateOrACleanDisarm() {
        RemoteReader reader = new RemoteReader();
        RemoteProto.ObservedEvent matched = RemoteProto.ObservedEvent.newBuilder()
                .setRuleMatched(RemoteProto.ObservedEvent.RuleMatched.newBuilder().setRuleId("r1")).build();
        RemoteProto.ObservedEvent applied = RemoteProto.ObservedEvent.newBuilder()
                .setFaultApplied(RemoteProto.ObservedEvent.FaultApplied.newBuilder().setRuleId("r1")).build();
        RemoteProto.ObservedEvent armedOnly = RemoteProto.ObservedEvent.newBuilder()
                .setRuleArmed(RemoteProto.ObservedEvent.RuleArmed.newBuilder().setRuleId("r1")).build();
        RemoteProto.WaitFaultResponse future = RemoteProto.WaitFaultResponse.newBuilder()
                .setUnknownFields(UnknownFieldSet.newBuilder()
                        .addField(30, UnknownFieldSet.Field.newBuilder().addLengthDelimited(ByteString.EMPTY).build()).build())
                .build();

        // A wait result: only a fired result that carries a fire is a fire.
        assertThat(reader.faultWait(RemoteProto.WaitFaultResponse.getDefaultInstance())).isEqualTo(RemoteReader.FaultWaitReading.UNRECOGNISED);
        assertThat(reader.faultWait(future)).as("a member of a newer schema").isEqualTo(RemoteReader.FaultWaitReading.UNRECOGNISED);
        assertThat(reader.faultWait(RemoteProto.WaitFaultResponse.newBuilder().setFired(RemoteProto.ObservedEvent.getDefaultInstance()).build()))
                .as("a fired result whose event this reader cannot read").isEqualTo(RemoteReader.FaultWaitReading.UNRECOGNISED);
        assertThat(reader.faultWait(RemoteProto.WaitFaultResponse.newBuilder().setFired(armedOnly).build()))
                .as("a RuleArmed is not a fire").isEqualTo(RemoteReader.FaultWaitReading.UNRECOGNISED);
        assertThat(reader.faultWait(RemoteProto.WaitFaultResponse.newBuilder().setFired(matched).build())).isEqualTo(RemoteReader.FaultWaitReading.FIRED);
        assertThat(reader.faultWait(RemoteProto.WaitFaultResponse.newBuilder().setFired(applied).build())).isEqualTo(RemoteReader.FaultWaitReading.FIRED);
        assertThat(reader.faultWait(RemoteProto.WaitFaultResponse.newBuilder().setTimedOut(RemoteProto.FaultWaitTimedOut.getDefaultInstance()).build()))
                .isEqualTo(RemoteReader.FaultWaitReading.TIMED_OUT);
        assertThat(reader.faultWait(RemoteProto.WaitFaultResponse.newBuilder().setReleased(RemoteProto.FaultWaitReleased.getDefaultInstance()).build()))
                .isEqualTo(RemoteReader.FaultWaitReading.RELEASED);
        assertThat(reader.faultWait(RemoteProto.WaitFaultResponse.newBuilder()
                        .setObservationFailed(RemoteProto.FaultObservationFailed.getDefaultInstance()).build()))
                .isEqualTo(RemoteReader.FaultWaitReading.OBSERVATION_FAILED);
        assertThat(reader.isFire(RemoteProto.WaitFaultResponse.getDefaultInstance())).isFalse();
        assertThat(reader.isFire(RemoteProto.WaitFaultResponse.newBuilder().setReleased(RemoteProto.FaultWaitReleased.getDefaultInstance()).build())).isFalse();

        // A state: only a state this reader knows is a reading.
        assertThat(reader.faultState(RemoteProto.FaultStatus.getDefaultInstance())).isEqualTo(RemoteReader.FaultReading.UNRECOGNISED);
        assertThat(reader.faultState(RemoteProto.FaultStatus.newBuilder().setStateValue(77).build())).isEqualTo(RemoteReader.FaultReading.UNRECOGNISED);
        assertThat(reader.faultState(RemoteProto.FaultStatus.newBuilder().setState(RemoteProto.FaultState.FAULT_STATE_ARMED).build()))
                .isEqualTo(RemoteReader.FaultReading.ARMED);
        assertThat(reader.faultState(RemoteProto.FaultStatus.newBuilder().setState(RemoteProto.FaultState.FAULT_STATE_DISARMED).build()))
                .isEqualTo(RemoteReader.FaultReading.DISARMED);

        // A disarm report: only a plain success with no residual is a clean disarm.
        RemoteProto.DisarmAllFaultsResult clean = RemoteProto.DisarmAllFaultsResult.newBuilder().addDisarmed("r1").build();
        RemoteProto.DisarmAllFaultsResult residual = clean.toBuilder()
                .addResidual(RemoteProto.ResidualFault.newBuilder().setRuleId("r2").setReason("the backend could not be reached")).build();
        RemoteProto.Operation.Builder succeeded = RemoteProto.Operation.newBuilder().setState(RemoteProto.OperationState.SUCCEEDED);
        assertThat(reader.isCleanDisarm(succeeded.build().toBuilder().setDisarmAllFaults(clean).build())).isTrue();
        assertThat(reader.isCleanDisarm(succeeded.build().toBuilder().setDisarmAllFaults(residual).build()))
                .as("a residual is never a clean disarm, whatever the operation state says").isFalse();
        assertThat(reader.isCleanDisarm(succeeded.build())).as("a success with no report").isFalse();
        assertThat(reader.isCleanDisarm(RemoteProto.Operation.newBuilder().setState(RemoteProto.OperationState.UNRESOLVED).setDisarmAllFaults(clean).build())).isFalse();
        assertThat(reader.isCleanDisarm(RemoteProto.Operation.newBuilder().setStateValue(77).setDisarmAllFaults(clean).build())).isFalse();
        // An arm whose effect is unknown is never a success, and an unknown state is as unknown.
        RemoteProto.Operation unknownArm = RemoteProto.Operation.newBuilder().setState(RemoteProto.OperationState.UNRESOLVED).build();
        assertThat(reader.isSuccess(unknownArm)).isFalse();
        assertThat(reader.effectUnknown(unknownArm)).isTrue();
        assertThat(reader.effectUnknown(RemoteProto.Operation.newBuilder().setStateValue(77).build())).isTrue();
        assertThat(reader.isSuccess(RemoteProto.Operation.newBuilder().setState(RemoteProto.OperationState.SUCCEEDED).build()))
                .as("a success that carries no result is not one").isFalse();
    }

    @Test
    void aFaultHandleOutlivesTheArmCallThatCreatedItSoItsObservationIsNeverTiedToThatCallsContext() {
        // Found by the integration check against the real sidecar: a gRPC client call made while serving ArmFault inherits
        // the server call's context, so when the arm call completes the handle's subscription is cancelled and every later
        // wait is "observation failed". The handle is detached from the call that created it.
        String id = openWithFaults("k1");

        arm(id, "a1", returnsError("r1"));

        assertThat(backend.lastSubscribeUnderACallContext)
                .as("the handle's subscription must not be cancelled when the ArmFault call ends").isFalse();
    }

    // ---- C56 .. C70: holds (C2b) ------------------------------------------------------------------------------------

    private static RemoteProto.FaultRuleSpec holdsRequest(String ruleId) {
        return RemoteProto.FaultRuleSpec.newBuilder()
                .setRuleId(ruleId)
                .setSelector(produceOfT0())
                .setPhase(RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY)
                .setAction(RemoteProto.FaultAction.newBuilder().setHoldRequest(RemoteProto.HoldRequestAction.getDefaultInstance()))
                .build();
    }

    private static RemoteProto.FaultRuleSpec withholdsResponse(String ruleId) {
        return RemoteProto.FaultRuleSpec.newBuilder()
                .setRuleId(ruleId)
                .setSelector(produceOfT0())
                .setPhase(RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_SEND)
                .setAction(RemoteProto.FaultAction.newBuilder()
                        .setWithholdResponse(RemoteProto.WithholdResponseAction.getDefaultInstance()))
                .build();
    }

    private RemoteProto.Operation release(String sessionId, String key, String ruleId) {
        return session.faults.releaseHold(RemoteProto.ReleaseHoldRequest.newBuilder()
                .setSessionId(sessionId).setIdempotencyKey(key).setRuleId(ruleId).build());
    }

    /** A session of a backend that honours the holds of the real sidecar (Produce's request hold and response hold). */
    private String openWithHolds(String key) {
        backend.holdsAdvertised = true;
        return open(key).getSessionId();
    }

    private static final List<String> HOLD_FEATURES =
            List.of("fault.hold.v1", "fault.action.hold-request.v1", "fault.action.withhold-response.v1");

    private List<RemoteProto.ObservedEvent> finishedEvents(String sessionId, String key) {
        RemoteProto.Operation finished = session.sessions.finishSession(
                RemoteProto.FinishSessionRequest.newBuilder().setSessionId(sessionId).setIdempotencyKey(key).build());
        assertThat(finished.getFinishSession().getTraceCase()).isEqualTo(RemoteProto.FinishSessionResult.TraceCase.COMPLETE);
        return finished.getFinishSession().getComplete().getEventsList();
    }

    /** What a witness of t-0 says: the log holds {@code end} records. */
    private void logHolds(java.util.concurrent.atomic.AtomicLong end) {
        backend.stateScript = request -> snapshot(request.query(),
                new StateValue.PartitionOffsetsValue(Map.of(T0, new StateValue.PartitionOffset(0, end.get(), OptionalLong.empty()))),
                OptionalLong.of(5), ConsistencyGuarantee.AT_LEAST_FRONTIER);
    }

    private long logEnd(String sessionId) {
        return session.state.readState(read(sessionId, offsets(ref("t", 0)), RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER))
                .getPresent().getPartitionOffsets().getOffsets(0).getHighWatermark();
    }

    @Test
    void c56_aHoldIsArmedOnlyForTheCellsTheSessionAdvertisesAndTheBackendHoldsExactlyTheRuleThatWasSent() {
        assertThat(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList())
                .as("a host with holds advertises them, on top of the faults").containsAll(HOLD_FEATURES).contains("fault.v1");
        String id = openWithHolds("k1");

        RemoteProto.Operation held = arm(id, "a1", holdsRequest("h1"));
        RemoteProto.Operation withheld = arm(id, "a2", withholdsResponse("w1"));

        assertThat(stateOf(held)).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(stateOf(withheld)).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().ruleOf("h1").action()).isEqualTo(new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.HoldRequest());
        assertThat(backend.last().ruleOf("h1").phase()).isEqualTo(studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_APPLY);
        assertThat(backend.last().ruleOf("w1").action())
                .isEqualTo(new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.WithholdResponse());
        assertThat(backend.last().ruleOf("w1").phase()).isEqualTo(studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_SEND);
        assertThat(armedIn(id)).containsExactlyInAnyOrder("h1", "w1");
        assertThat(statusOf(id, "h1").getState()).isEqualTo(RemoteProto.FaultState.FAULT_STATE_ARMED);
        assertThat(arm(id, "a1", holdsRequest("h1"))).as("a retried arm returns the record").isEqualTo(held);
        assertThat(backend.arms.get()).isEqualTo(2);
    }

    @Test
    void c57_releasingAHoldIsAMutationWhoseEstablishedOutcomeIsRetainedAndRepeatableAndNeverResolvesAHoldTwice() {
        String id = openWithHolds("k1");
        arm(id, "a1", holdsRequest("h1"));
        studio.goodlabs.kafka.kestrel.domain.event.RequestId request = backend.last().holdRequest("h1");
        assertThat(waitFor(id, "h1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_FIRED, 10_000).getFired().getFaultApplied().getActionKind())
                .isEqualTo("hold-request");

        RemoteProto.Operation released = release(id, "x1", "h1");

        assertThat(stateOf(released)).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(released.getResultCase()).isEqualTo(RemoteProto.Operation.ResultCase.RELEASE_HOLD);
        assertThat(released.getReleaseHold().getRuleId()).isEqualTo("h1");
        assertThat(released.getReleaseHold().getHoldsList()).singleElement().satisfies(outcome -> {
            assertThat(outcome.getHoldId()).isNotBlank();
            assertThat(outcome.getRequestId()).isEqualTo(request.value());
            assertThat(outcome.getState()).isEqualTo(RemoteProto.HoldState.HOLD_STATE_RELEASED);
            assertThat(outcome.getCause()).isEqualTo(RemoteProto.HoldCause.HOLD_CAUSE_RELEASE_REQUESTED);
        });
        RemoteProto.Operation retry = session.faults.releaseHold(RemoteProto.ReleaseHoldRequest.newBuilder()
                .setSessionId(id).setIdempotencyKey("x1").setRuleId("h1")
                .addRequiredFeatures("fault.hold.v1").setHostInstanceId(host.hostInstanceId()).build());
        assertThat(retry).as("a retry with the same key returns the record").isEqualTo(released);
        assertThat(session.operations.get(RemoteProto.GetOperationRequest.newBuilder().setSessionId(id).setIdempotencyKey("x1").build()))
                .as("Operation.Get reconciles a lost acknowledgment").isEqualTo(released);
        assertThat(backend.releases.get()).as("the retry never executed twice").isEqualTo(1);

        RemoteProto.Operation again = release(id, "x2", "h1");
        assertThat(again.getReleaseHold()).as("a second release returns the established outcome").isEqualTo(released.getReleaseHold());
        assertThat(finishedEvents(id, "f")).as("exactly one resolution, whatever was released twice")
                .filteredOn(RemoteProto.ObservedEvent::hasRequestHoldResolved).hasSize(1);
        assertThat(refusedWith(() -> release(id, "x1", "other")))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
        assertThat(refusedWith(() -> disarm(id, "x1", "h1")))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
    }

    @Test
    void c58_waitingForAResolutionTimesOutWhileTheHoldIsHeldAndFindsTheRecordedResolutionOfARequestHoldAndOfAResponseHold() {
        String id = openWithHolds("k1");
        arm(id, "a1", holdsRequest("h1"));
        arm(id, "a2", withholdsResponse("w1"));
        backend.last().holdRequest("h1");
        backend.last().withholdResponse("w1");

        assertThat(waitFor(id, "h1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_RESOLVED, 200).getResultCase())
                .as("held, so not resolved: a timeout says nothing about absence")
                .isEqualTo(RemoteProto.WaitFaultResponse.ResultCase.TIMED_OUT);
        assertThat(waitFor(id, "w1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_RESOLVED, 200).getResultCase())
                .isEqualTo(RemoteProto.WaitFaultResponse.ResultCase.TIMED_OUT);
        release(id, "x1", "h1");
        release(id, "x2", "w1");

        // The resolutions preceded these waits: they are replayed, never lost.
        RemoteProto.ObservedEvent request = waitFor(id, "h1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_RESOLVED, 10_000).getFired();
        RemoteProto.ObservedEvent response = waitFor(id, "w1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_RESOLVED, 10_000).getFired();
        assertThat(request.getType()).isEqualTo("request-hold-resolved");
        assertThat(request.getRequestHoldResolved().getRuleId()).isEqualTo("h1");
        assertThat(request.getRequestHoldResolved().getState()).isEqualTo(RemoteProto.HoldState.HOLD_STATE_RELEASED);
        assertThat(response.getType()).isEqualTo("response-released");
        assertThat(response.getResponseReleased().getState()).isEqualTo(RemoteProto.HoldState.HOLD_STATE_RELEASED);
        assertThat(response.getResponseReleased().getCause()).isEqualTo(RemoteProto.HoldCause.HOLD_CAUSE_RELEASE_REQUESTED);
    }

    @Test
    void c59_theFinishedTraceCarriesTheThreeHoldEventsWithTheirTypedFieldsAndCausesAndTheCloseDiscardsWhatNobodyReleased() {
        String id = openWithHolds("k1");
        arm(id, "a1", holdsRequest("h1"));
        arm(id, "a2", withholdsResponse("w1"));
        backend.last().holdRequest("h1");
        studio.goodlabs.kafka.kestrel.domain.event.RequestId withheldRequest = backend.last().withholdResponse("w1");
        release(id, "x1", "w1");

        // h1 is never released: finishing the session closes it, and the close discards what is still held.
        List<RemoteProto.ObservedEvent> events = finishedEvents(id, "f");

        RemoteProto.ObservedEvent held = events.stream()
                .filter(e -> e.hasFaultApplied() && e.getFaultApplied().getRuleId().equals("h1")).findFirst().orElseThrow();
        RemoteProto.ObservedEvent resolved = events.stream().filter(RemoteProto.ObservedEvent::hasRequestHoldResolved)
                .findFirst().orElseThrow();
        assertThat(resolved.getType()).isEqualTo("request-hold-resolved");
        assertThat(resolved.getRequestHoldResolved().getHoldId()).isNotBlank();
        assertThat(resolved.getRequestHoldResolved().getRuleId()).isEqualTo("h1");
        assertThat(resolved.getRequestHoldResolved().getRequestId()).isEqualTo(held.getFaultApplied().getRequestId());
        assertThat(resolved.getRequestHoldResolved().getConnectionId()).as("a hold exists only for a bound request").isNotBlank();
        assertThat(resolved.getRequestHoldResolved().getState()).isEqualTo(RemoteProto.HoldState.HOLD_STATE_DISCARDED);
        assertThat(resolved.getRequestHoldResolved().getCause()).isEqualTo(RemoteProto.HoldCause.HOLD_CAUSE_SESSION_CLOSED);
        assertThat(resolved.getCausedBy()).as("caused by the FaultApplied that established the hold").isEqualTo(held.getEventId());
        assertThat(resolved.getSequence()).isGreaterThan(held.getSequence());

        RemoteProto.ObservedEvent withheld = events.stream().filter(RemoteProto.ObservedEvent::hasResponseWithheld)
                .findFirst().orElseThrow();
        RemoteProto.ObservedEvent withholdApplied = events.stream()
                .filter(e -> e.hasFaultApplied() && e.getFaultApplied().getRuleId().equals("w1")).findFirst().orElseThrow();
        RemoteProto.ObservedEvent freed = events.stream().filter(RemoteProto.ObservedEvent::hasResponseReleased)
                .findFirst().orElseThrow();
        assertThat(withheld.getType()).isEqualTo("response-withheld");
        assertThat(withheld.getResponseWithheld().getRuleId()).isEqualTo("w1");
        assertThat(withheld.getResponseWithheld().getRequestId()).isEqualTo(withheldRequest.value());
        assertThat(withheld.getCausedBy()).isEqualTo(withholdApplied.getEventId());
        assertThat(freed.getType()).isEqualTo("response-released");
        assertThat(freed.getResponseReleased().getHoldId()).isEqualTo(withheld.getResponseWithheld().getHoldId());
        assertThat(freed.getResponseReleased().getState()).isEqualTo(RemoteProto.HoldState.HOLD_STATE_RELEASED);
        assertThat(freed.getCausedBy()).as("caused by the withholding").isEqualTo(withheld.getEventId());
        assertThat(events).filteredOn(RemoteProto.ObservedEvent::hasRequestHoldResolved).as("one resolution per hold").hasSize(1);
    }

    @Test
    void c60_aHoldTheSessionCannotHonourIsRefusedUnsupportedNamingTheCellsItLacksAndNothingIsArmed() {
        backend.faultsAdvertised = true; // faults, but no holds
        String id = open("k1").getSessionId();

        StatusRuntimeException request = refusal(() -> arm(id, "a1", holdsRequest("h1")));
        StatusRuntimeException response = refusal(() -> arm(id, "a2", withholdsResponse("w1")));

        assertThat(RemoteClient.kindOf(request)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(RemoteClient.detailOf(request).getMissingCapabilityIdsList()).contains("fault.before-apply.hold.api-0.signal");
        assertThat(RemoteClient.kindOf(response)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(RemoteClient.detailOf(response).getMissingCapabilityIdsList()).contains("fault.before-send.withhold.api-0.signal");
        assertNothingArmed(id);
        assertNoRecord(id, "a1");
        assertNoRecord(id, "a2");

        // A session that holds Produce does not hold Fetch: the cell is named, never weakened.
        backend.holdsAdvertised = true;
        String holding = open("k2").getSessionId();
        RemoteProto.FaultRuleSpec fetch = holdsRequest("h2").toBuilder()
                .setSelector(produceOfT0().toBuilder().setApiKey(1)).build();
        StatusRuntimeException other = refusal(() -> arm(holding, "a3", fetch));
        assertThat(RemoteClient.kindOf(other)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(RemoteClient.detailOf(other).getMissingCapabilityIdsList()).contains("fault.before-apply.hold.api-1.signal");
        assertThat(backend.last().armedRules()).isEmpty();
    }

    @Test
    void c61_aReleaseOfARuleThatWasNeverArmedIsNotFoundWithoutARecordAndOfARuleThatHoldsNothingYetAFailedOperationThatCanBeRetried() {
        String id = openWithHolds("k1");
        arm(id, "a1", holdsRequest("h1"));

        assertThat(refusedWith(() -> release(id, "x1", "nobody"))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        assertNoRecord(id, "x1");
        RemoteProto.Operation nothingYet = release(id, "x2", "h1");
        assertThat(stateOf(nothingYet)).as("the backend said, so the effect is known: it did not happen")
                .isEqualTo(RemoteProto.OperationState.FAILED);
        assertThat(nothingYet.getError().getKind()).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        assertThat(nothingYet.getResultCase()).isEqualTo(RemoteProto.Operation.ResultCase.RESULT_NOT_SET);

        backend.last().holdRequest("h1");
        assertThat(release(id, "x2", "h1")).as("the same key returns the failure, it is not executed again").isEqualTo(nothingYet);
        assertThat(backend.releases.get()).isEqualTo(1);
        RemoteProto.Operation released = release(id, "x3", "h1");
        assertThat(stateOf(released)).as("a new key, once the hold exists").isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(released.getReleaseHold().getHoldsCount()).isEqualTo(1);
    }

    @Test
    void c62_aReleaseOrAResolvedWaitOnARuleThatIsNotAHoldAndAHoldActionAtAPhaseItDoesNotHaveAreInvalidAndChangeNothing() {
        String id = openWithHolds("k1");
        arm(id, "a1", observes("o1"));

        assertThat(refusedWith(() -> release(id, "x1", "o1"))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> waitFor(id, "o1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_RESOLVED, 100)))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertNoRecord(id, "x1");
        assertThat(backend.releases.get()).as("the backend was never asked").isZero();

        RemoteProto.FaultRuleSpec requestAfterApply = holdsRequest("h1").toBuilder()
                .setPhase(RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_SEND).build();
        RemoteProto.FaultRuleSpec responseBeforeApply = withholdsResponse("w1").toBuilder()
                .setPhase(RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY).build();
        assertThat(refusedWith(() -> arm(id, "a2", requestAfterApply))).as("a request is held before it is applied")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> arm(id, "a3", responseBeforeApply))).as("a response is withheld before it is sent")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(backend.last().armedRules()).extracting(studio.goodlabs.kafka.kestrel.domain.fault.RuleId::value).containsExactly("o1");
        assertNoRecord(id, "a2");
        assertNoRecord(id, "a3");
    }

    @Test
    void c63_aReleaseResolvesOnlyTheHoldsOfTheArmingItGoesThroughAndAnEarlierArmingsHoldStaysHeldUntilTheSessionEnds() {
        String id = openWithHolds("k1");
        arm(id, "a1", holdsRequest("h1"));
        studio.goodlabs.kafka.kestrel.domain.event.RequestId earlier = backend.last().holdRequest("h1");
        assertThat(disarm(id, "d1", "h1").getState()).isEqualTo(RemoteProto.OperationState.SUCCEEDED);

        // A disarmed rule is not asked to release anything, so what an armed rule of the same id holds later is safe.
        assertThat(refusedWith(() -> release(id, "x0", "h1"))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        assertThat(backend.releases.get()).isZero();
        assertNoRecord(id, "x0");

        arm(id, "a2", holdsRequest("h1"));
        studio.goodlabs.kafka.kestrel.domain.event.RequestId later = backend.last().holdRequest("h1");
        RemoteProto.Operation released = release(id, "x1", "h1");

        assertThat(released.getReleaseHold().getHoldsList()).as("only the new arming's hold").singleElement()
                .satisfies(outcome -> assertThat(outcome.getRequestId()).isEqualTo(later.value()));
        List<RemoteProto.ObservedEvent> events = finishedEvents(id, "f");
        assertThat(events).filteredOn(e -> e.hasRequestHoldResolved() && e.getRequestHoldResolved().getRequestId().equals(earlier.value()))
                .as("the earlier arming's hold was not released: the close discarded it").singleElement().satisfies(e -> {
                    assertThat(e.getRequestHoldResolved().getState()).isEqualTo(RemoteProto.HoldState.HOLD_STATE_DISCARDED);
                    assertThat(e.getRequestHoldResolved().getCause()).isEqualTo(RemoteProto.HoldCause.HOLD_CAUSE_SESSION_CLOSED);
                });
        assertThat(events).filteredOn(e -> e.hasRequestHoldResolved() && e.getRequestHoldResolved().getRequestId().equals(later.value()))
                .singleElement().satisfies(e -> assertThat(e.getRequestHoldResolved().getState())
                        .isEqualTo(RemoteProto.HoldState.HOLD_STATE_RELEASED));
        // Every rule-bound event states the generation of its arming, so the two armings of the id are told apart on the wire.
        assertThat(events).filteredOn(e -> e.hasRuleArmed() && e.getRuleArmed().getRuleId().equals("h1"))
                .extracting(e -> e.getRuleArmed().hasArming() ? e.getRuleArmed().getArming() : -1L).containsExactly(1L, 2L);
        assertThat(events).filteredOn(e -> e.hasRequestHoldResolved() && e.getRequestHoldResolved().getRequestId().equals(earlier.value()))
                .singleElement().satisfies(e -> assertThat(e.getRequestHoldResolved().getArming()).as("the earlier arming's").isEqualTo(1));
        assertThat(events).filteredOn(e -> e.hasRequestHoldResolved() && e.getRequestHoldResolved().getRequestId().equals(later.value()))
                .singleElement().satisfies(e -> assertThat(e.getRequestHoldResolved().getArming()).isEqualTo(2));
    }

    @Test
    void c64_afterTheSessionEndedAReleaseAndAResolvedWaitAreRefusedAsEndedAndARecordedReleaseKeyIsStillAnswered() {
        String id = openWithHolds("k1");
        arm(id, "a1", holdsRequest("h1"));
        backend.last().holdRequest("h1");
        RemoteProto.Operation released = release(id, "x1", "h1");
        session.sessions.closeSession(RemoteProto.CloseSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("c").build());

        assertThat(refusedWith(() -> release(id, "x2", "h1"))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_SESSION_ENDED);
        assertThat(refusedWith(() -> waitFor(id, "h1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_RESOLVED, 100)))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_SESSION_ENDED);
        assertNoRecord(id, "x2");
        assertThat(release(id, "x1", "h1")).as("a retry of a recorded key still returns the record").isEqualTo(released);
        assertThat(backend.releases.get()).isEqualTo(1);
    }

    @Test
    void c65_aReleaseWhoseEffectIsUnknownIsUnresolvedNeverASuccessKeepsItsRulesBoundaryAndTheTraceReconcilesIt() {
        String id = openWithHolds("k1");
        arm(id, "a1", holdsRequest("h1"));
        arm(id, "a2", holdsRequest("h2"));
        backend.last().holdRequest("h1");
        backend.releaseApplies = true;
        backend.releaseFailure = () -> new BackendError.Unresolved("releasing rule h1", BackendError.Unresolved.Cause.TRANSPORT,
                "the connection broke", null);

        RemoteProto.Operation unknown = release(id, "x1", "h1");
        backend.releaseFailure = null;

        assertThat(stateOf(unknown)).isEqualTo(RemoteProto.OperationState.UNRESOLVED);
        assertThat(unknown.getResultCase()).as("never a success").isEqualTo(RemoteProto.Operation.ResultCase.RESULT_NOT_SET);
        assertThat(unknown.getError().getUnresolvedCause()).isEqualTo(RemoteProto.UnresolvedCause.UNRESOLVED_CAUSE_TRANSPORT);
        assertThat(release(id, "x1", "h1")).as("the same key returns the record and never executes twice").isEqualTo(unknown);
        assertThat(backend.releases.get()).isEqualTo(1);
        // The rule's boundary is held until the session ends, though the backend is healthy again.
        assertThat(refusedWith(() -> release(id, "x2", "h1"))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNRESOLVED_CONFLICT);
        assertThat(refusedWith(() -> disarm(id, "d1", "h1"))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNRESOLVED_CONFLICT);
        assertNoRecord(id, "x2");
        // The trace is the evidence to reconcile by: the hold was in fact released. Another rule is another boundary.
        RemoteProto.ObservedEvent resolved = waitFor(id, "h1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_RESOLVED, 10_000).getFired();
        assertThat(resolved.getRequestHoldResolved().getState()).isEqualTo(RemoteProto.HoldState.HOLD_STATE_RELEASED);
        backend.last().holdRequest("h2");
        assertThat(stateOf(release(id, "x3", "h2"))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
    }

    @Test
    void c66_aHostStartedWithoutHoldsIsTheFaultSurfaceBeforeThemAndRefusesEveryHoldCallNamingTheFeatureItLacks() throws IOException {
        startWith(HostLimits.defaults(), true, true, false);
        RemoteProto.GetCapabilitiesResponse capabilities = principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance());
        assertThat(capabilities.getSupportedFeaturesList()).contains("fault.v1", "fault.action.return-error.v1")
                .doesNotContainAnyElementsOf(HOLD_FEATURES);
        StatusRuntimeException required = refusal(() -> principal.host.getCapabilities(
                RemoteProto.GetCapabilitiesRequest.newBuilder().addRequiredFeatures("fault.hold.v1").build()));
        assertThat(RemoteClient.kindOf(required)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(RemoteClient.detailOf(required).getMissingCapabilityIdsList()).containsExactly("fault.hold.v1");

        String id = openWithHolds("k1");
        StatusRuntimeException hold = refusal(() -> arm(id, "a1", holdsRequest("h1")));
        StatusRuntimeException withhold = refusal(() -> arm(id, "a2", withholdsResponse("w1")));
        StatusRuntimeException release = refusal(() -> release(id, "x1", "h1"));
        StatusRuntimeException resolved = refusal(() -> waitFor(id, "h1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_RESOLVED, 100));
        assertThat(RemoteClient.kindOf(hold)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(RemoteClient.detailOf(hold).getMissingCapabilityIdsList()).containsExactly("fault.action.hold-request.v1");
        assertThat(RemoteClient.detailOf(withhold).getMissingCapabilityIdsList()).containsExactly("fault.action.withhold-response.v1");
        assertThat(RemoteClient.kindOf(release)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(RemoteClient.detailOf(release).getMissingCapabilityIdsList()).containsExactly("fault.hold.v1");
        assertThat(RemoteClient.kindOf(resolved)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertNothingArmed(id);
        assertThat(backend.arms.get()).as("nothing reached the backend").isZero();
        assertThat(stateOf(arm(id, "a3", returnsError("r1")))).as("the rest of the fault surface is served unchanged")
                .isEqualTo(RemoteProto.OperationState.SUCCEEDED);

        startWith(HostLimits.defaults(), true, false, true);
        assertThat(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList())
                .as("a host without faults has no holds either").noneMatch(feature -> feature.startsWith("fault."));
    }

    @Test
    void c67_anUnsetOrUnknownHoldStateOrCauseAMismatchOfThemAndAResolutionWithNoConnectionAreNeverReadAsAReleaseOrAResolution() {
        RemoteReader reader = new RemoteReader();
        RemoteProto.ObservedEvent.RequestHoldResolved.Builder good = RemoteProto.ObservedEvent.RequestHoldResolved.newBuilder()
                .setHoldId("hold-1").setRuleId("r1").setRequestId("req-1").setConnectionId("conn-1")
                .setState(RemoteProto.HoldState.HOLD_STATE_RELEASED).setCause(RemoteProto.HoldCause.HOLD_CAUSE_RELEASE_REQUESTED);
        java.util.function.Function<RemoteProto.ObservedEvent.RequestHoldResolved.Builder, RemoteProto.ObservedEvent> request =
                b -> RemoteProto.ObservedEvent.newBuilder().setRequestHoldResolved(b).build();

        assertThat(reader.resolution(request.apply(good))).isEqualTo(RemoteReader.HoldReading.RELEASED);
        assertThat(reader.resolution(request.apply(good.clone().setState(RemoteProto.HoldState.HOLD_STATE_DISCARDED)
                .setCause(RemoteProto.HoldCause.HOLD_CAUSE_CONNECTION_LOST)))).isEqualTo(RemoteReader.HoldReading.DISCARDED);
        assertThat(reader.resolution(request.apply(good.clone().setState(RemoteProto.HoldState.HOLD_STATE_UNSPECIFIED))))
                .as("an unset state").isEqualTo(RemoteReader.HoldReading.UNRECOGNISED);
        assertThat(reader.resolution(request.apply(good.clone().setStateValue(77)))).as("a state of a newer schema")
                .isEqualTo(RemoteReader.HoldReading.UNRECOGNISED);
        assertThat(reader.resolution(request.apply(good.clone().setCause(RemoteProto.HoldCause.HOLD_CAUSE_UNSPECIFIED))))
                .as("an unset cause").isEqualTo(RemoteReader.HoldReading.UNRECOGNISED);
        assertThat(reader.resolution(request.apply(good.clone().setCauseValue(77)))).as("a cause of a newer schema")
                .isEqualTo(RemoteReader.HoldReading.UNRECOGNISED);
        assertThat(reader.resolution(request.apply(good.clone().setCause(RemoteProto.HoldCause.HOLD_CAUSE_CONNECTION_LOST))))
                .as("a release that names a lost connection is no release").isEqualTo(RemoteReader.HoldReading.UNRECOGNISED);
        assertThat(reader.resolution(request.apply(good.clone().setState(RemoteProto.HoldState.HOLD_STATE_DISCARDED))))
                .as("a discard that names a release is no discard").isEqualTo(RemoteReader.HoldReading.UNRECOGNISED);
        assertThat(reader.resolution(request.apply(good.clone().clearConnectionId()))).as("a hold exists only for a bound request")
                .isEqualTo(RemoteReader.HoldReading.UNRECOGNISED);
        assertThat(reader.resolution(RemoteProto.ObservedEvent.getDefaultInstance())).isEqualTo(RemoteReader.HoldReading.UNRECOGNISED);
        assertThat(reader.resolution(RemoteProto.ObservedEvent.newBuilder().setResponseReleased(
                        RemoteProto.ObservedEvent.ResponseReleased.newBuilder().setHoldId("hold-2").setRequestId("req-2")
                                .setState(RemoteProto.HoldState.HOLD_STATE_RELEASED)
                                .setCause(RemoteProto.HoldCause.HOLD_CAUSE_RELEASE_REQUESTED)).build()))
                .isEqualTo(RemoteReader.HoldReading.RELEASED);
        assertThat(reader.resolution(RemoteProto.ObservedEvent.newBuilder().setResponseReleased(
                        RemoteProto.ObservedEvent.ResponseReleased.newBuilder().setHoldId("hold-2").setRequestId("req-2")).build()))
                .isEqualTo(RemoteReader.HoldReading.UNRECOGNISED);

        // A resolved wait is a fire only when the event it carries is a well formed resolution.
        assertThat(reader.resolvedWait(RemoteProto.WaitFaultResponse.newBuilder().setFired(request.apply(good)).build()))
                .isEqualTo(RemoteReader.FaultWaitReading.FIRED);
        assertThat(reader.resolvedWait(RemoteProto.WaitFaultResponse.newBuilder().setFired(request.apply(good.clone().setStateValue(77))).build()))
                .isEqualTo(RemoteReader.FaultWaitReading.UNRECOGNISED);
        assertThat(reader.resolvedWait(RemoteProto.WaitFaultResponse.newBuilder().setFired(RemoteProto.ObservedEvent.newBuilder()
                        .setFaultApplied(RemoteProto.ObservedEvent.FaultApplied.newBuilder().setRuleId("r1")).build()).build()))
                .as("the hold being applied is not its resolution").isEqualTo(RemoteReader.FaultWaitReading.UNRECOGNISED);
        assertThat(reader.resolvedWait(RemoteProto.WaitFaultResponse.newBuilder()
                        .setTimedOut(RemoteProto.FaultWaitTimedOut.getDefaultInstance()).build()))
                .isEqualTo(RemoteReader.FaultWaitReading.TIMED_OUT);

        // A release is read as a release only when every outcome in it is one: a discard is not a release, an unknown one is neither.
        RemoteProto.HoldOutcome released = RemoteProto.HoldOutcome.newBuilder().setHoldId("hold-1").setRequestId("req-1")
                .setState(RemoteProto.HoldState.HOLD_STATE_RELEASED).setCause(RemoteProto.HoldCause.HOLD_CAUSE_RELEASE_REQUESTED).build();
        RemoteProto.HoldOutcome discarded = released.toBuilder().setState(RemoteProto.HoldState.HOLD_STATE_DISCARDED)
                .setCause(RemoteProto.HoldCause.HOLD_CAUSE_SESSION_CLOSED).build();
        java.util.function.Function<RemoteProto.HoldOutcome[], RemoteProto.Operation> operation = outcomes -> {
            RemoteProto.ReleaseHoldResult.Builder result = RemoteProto.ReleaseHoldResult.newBuilder().setRuleId("r1");
            for (RemoteProto.HoldOutcome outcome : outcomes) {
                result.addHolds(outcome);
            }
            return RemoteProto.Operation.newBuilder().setState(RemoteProto.OperationState.SUCCEEDED).setReleaseHold(result).build();
        };
        assertThat(reader.isReleased(operation.apply(new RemoteProto.HoldOutcome[] {released}))).isTrue();
        assertThat(reader.isReleased(operation.apply(new RemoteProto.HoldOutcome[] {released, discarded}))).isFalse();
        assertThat(reader.isReleased(operation.apply(new RemoteProto.HoldOutcome[] {released.toBuilder().setStateValue(77).build()}))).isFalse();
        assertThat(reader.isReleased(operation.apply(new RemoteProto.HoldOutcome[] {}))).as("a release of nothing").isFalse();
        assertThat(reader.isReleased(RemoteProto.Operation.newBuilder().setState(RemoteProto.OperationState.SUCCEEDED).build())).isFalse();
        assertThat(reader.isReleased(operation.apply(new RemoteProto.HoldOutcome[] {released}).toBuilder()
                .setState(RemoteProto.OperationState.UNRESOLVED).build())).as("an unknown effect").isFalse();
    }

    @Test
    void c68_aRequestHoldIsHeldNotAppliedUntilReleasedThenAppliedOnceAndTheTraceShowsItsWholeLife() {
        String id = openWithHolds("k1");
        java.util.concurrent.atomic.AtomicLong end = new java.util.concurrent.atomic.AtomicLong();
        logHolds(end);
        arm(id, "a1", holdsRequest("h1"));
        backend.last().holdRequest("h1");

        RemoteProto.WaitFaultResponse held = waitFor(id, "h1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_FIRED, 10_000);
        long whileHeld = logEnd(id);
        RemoteProto.Operation released = release(id, "x1", "h1");
        end.set(1); // the released request is processed: the log now holds the record, once
        RemoteProto.WaitFaultResponse resolved = waitFor(id, "h1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_RESOLVED, 10_000);
        long afterwards = logEnd(id);
        List<RemoteProto.ObservedEvent> events = finishedEvents(id, "f");

        assertThat(held.getFired().getFaultApplied().getActionKind()).isEqualTo("hold-request");
        assertThat(whileHeld).as("a held request has had no effect").isZero();
        assertThat(released.getReleaseHold().getHoldsList()).singleElement()
                .satisfies(o -> assertThat(o.getState()).isEqualTo(RemoteProto.HoldState.HOLD_STATE_RELEASED));
        assertThat(resolved.getFired().getRequestHoldResolved().getState()).isEqualTo(RemoteProto.HoldState.HOLD_STATE_RELEASED);
        assertThat(afterwards).as("applied exactly once").isEqualTo(1);
        assertThat(events).filteredOn(RemoteProto.ObservedEvent::hasRequestHoldResolved).hasSize(1);
        assertThat(events).filteredOn(e -> e.hasFaultApplied() && e.getFaultApplied().getRuleId().equals("h1")).hasSize(1);
    }

    @Test
    void c69_theLossOfTheConnectionOfAHeldRequestDiscardsItItIsNeverAppliedAndALaterReleaseReturnsTheDiscard() {
        String id = openWithHolds("k1");
        java.util.concurrent.atomic.AtomicLong end = new java.util.concurrent.atomic.AtomicLong();
        logHolds(end);
        arm(id, "a1", holdsRequest("h1"));
        backend.last().holdRequest("h1");
        waitFor(id, "h1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_FIRED, 10_000);

        backend.last().loseConnections();
        RemoteProto.ObservedEvent resolved = waitFor(id, "h1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_RESOLVED, 10_000).getFired();
        RemoteProto.Operation late = release(id, "x1", "h1");

        assertThat(resolved.getRequestHoldResolved().getState()).isEqualTo(RemoteProto.HoldState.HOLD_STATE_DISCARDED);
        assertThat(resolved.getRequestHoldResolved().getCause()).isEqualTo(RemoteProto.HoldCause.HOLD_CAUSE_CONNECTION_LOST);
        assertThat(late.getReleaseHold().getHoldsList()).as("a release after a discard returns the discard and processes nothing")
                .singleElement().satisfies(o -> {
                    assertThat(o.getState()).isEqualTo(RemoteProto.HoldState.HOLD_STATE_DISCARDED);
                    assertThat(o.getCause()).isEqualTo(RemoteProto.HoldCause.HOLD_CAUSE_CONNECTION_LOST);
                });
        assertThat(new RemoteReader().isReleased(late)).as("a discard is never read as a release").isFalse();
        assertThat(logEnd(id)).as("a discarded request was never applied").isZero();
        assertThat(finishedEvents(id, "f")).filteredOn(RemoteProto.ObservedEvent::hasRequestHoldResolved).hasSize(1);
    }

    @Test
    void c70_aWithheldResponseHasItsEffectAlreadyAppliedAndIsNotSeenUntilItIsReleased() {
        String id = openWithHolds("k1");
        java.util.concurrent.atomic.AtomicLong end = new java.util.concurrent.atomic.AtomicLong(1); // processed before the response
        logHolds(end);
        arm(id, "a1", withholdsResponse("w1"));
        backend.last().withholdResponse("w1");

        RemoteProto.WaitFaultResponse fired = waitFor(id, "w1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_FIRED, 10_000);
        long whileWithheld = logEnd(id);
        RemoteProto.WaitFaultResponse unresolved = waitFor(id, "w1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_RESOLVED, 200);
        RemoteProto.Operation released = release(id, "x1", "w1");
        RemoteProto.ObservedEvent resolved = waitFor(id, "w1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_RESOLVED, 10_000).getFired();
        long afterwards = logEnd(id);
        List<RemoteProto.ObservedEvent> events = finishedEvents(id, "f");

        assertThat(fired.getFired().getFaultApplied().getActionKind()).isEqualTo("withhold-response");
        assertThat(whileWithheld).as("the effect is already applied while the response is withheld").isEqualTo(1);
        assertThat(unresolved.getResultCase()).as("not seen by the client, so not released").isEqualTo(RemoteProto.WaitFaultResponse.ResultCase.TIMED_OUT);
        assertThat(released.getReleaseHold().getHoldsList()).singleElement()
                .satisfies(o -> assertThat(o.getState()).isEqualTo(RemoteProto.HoldState.HOLD_STATE_RELEASED));
        assertThat(resolved.getType()).isEqualTo("response-released");
        assertThat(events).filteredOn(RemoteProto.ObservedEvent::hasResponseWithheld).hasSize(1);
        assertThat(events).filteredOn(RemoteProto.ObservedEvent::hasResponseReleased).hasSize(1);
        assertThat(afterwards).as("a release never applies the effect a second time").isEqualTo(1);
    }

    // ---- C71 .. C73: host death and two concurrent consumers (G4 items 6 and 8) ----------------------------------------

    private static Throwable failureOf(java.util.concurrent.Callable<?> call) {
        try {
            call.call();
        } catch (Throwable t) {
            return t;
        }
        throw new AssertionError("the call returned instead of failing");
    }

    /** What a client of a dead host got from one call: it failed, with this status, and no typed result came with it. */
    private static void assertFailedClosed(String call, Throwable failure) {
        Throwable cause = failure instanceof java.util.concurrent.ExecutionException ? failure.getCause() : failure;
        assertThat(cause).as(call + " must fail, never answer").isInstanceOf(StatusRuntimeException.class);
        StatusRuntimeException status = (StatusRuntimeException) cause;
        assertThat(status.getStatus().getCode()).as(call + ": a lost transport is unavailable").isEqualTo(io.grpc.Status.Code.UNAVAILABLE);
        assertThat(RemoteClient.detailOf(status)).as(call + ": a transport failure carries no typed result, so no success, no disarm, no trace").isNull();
    }

    @Test
    void c71_whenTheHostIsKilledEveryPendingCallFailsClosedUnavailableWithinItsDeadlineAMutationInFlightIsOfUnknownEffectAndNothingIsLeftListening()
            throws Exception {
        backend.holdsAdvertised = true;
        KillableProxy proxy = new KillableProxy(host.port());
        ManagedChannel doomedChannel = Grpc.newChannelBuilder(proxy.address(), InsecureChannelCredentials.create()).build();
        RemoteClient doomedPrincipal = new RemoteClient(doomedChannel, PRINCIPAL);
        RemoteClient doomed = new RemoteClient(doomedChannel, SESSION);
        try {
            String id = doomedPrincipal.sessions.createSession(RemoteClient.create("k1", SESSION).build())
                    .getCreateSession().getOpened().getSessionId();
            doomed.faults.armFault(RemoteProto.ArmFaultRequest.newBuilder().setSessionId(id).setIdempotencyKey("a1").setRule(returnsError("r1")).build());
            // A second session carries the lifecycle call in flight: finishing a session releases the waits on it, so the finish
            // of the first would end the wait before the host died and prove nothing about it.
            String other = doomedPrincipal.sessions.createSession(RemoteClient.create("k2", SESSION).build())
                    .getCreateSession().getOpened().getSessionId();

            // The client's pending calls: an open observation stream, a bounded wait for a fault that never fires, a lifecycle call and a mutation.
            RemoteClient.Stream stream = new RemoteClient.Stream();
            doomed.eventsAsync.subscribe(RemoteProto.SubscribeRequest.newBuilder().setSessionId(id).setFromStart(true).build(), stream.observer());
            assertThat(stream.next(10_000).hasSubscribed()).as("the stream is established").isTrue();
            Future<RemoteProto.WaitFaultResponse> waiting = threads.submit(() -> doomed.faults.withDeadlineAfter(60, TimeUnit.SECONDS)
                    .waitFault(RemoteProto.WaitFaultRequest.newBuilder().setSessionId(id).setRuleId("r1")
                            .setKind(RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_FIRED).setTimeoutMillis(50_000).build()));
            awaitCondition("the host to be waiting", HostContractTest::waiterInFlight);
            backend.armGate = new CountDownLatch(1);
            backend.armEntered = new CountDownLatch(1);
            backend.armGateRule = "r2";
            backend.closeGate = new CountDownLatch(1);
            backend.closeEntered = new CountDownLatch(1);
            Future<RemoteProto.Operation> arming = threads.submit(() -> doomed.faults.withDeadlineAfter(60, TimeUnit.SECONDS)
                    .armFault(RemoteProto.ArmFaultRequest.newBuilder().setSessionId(id).setIdempotencyKey("a2").setRule(returnsError("r2")).build()));
            assertThat(backend.armEntered.await(20, TimeUnit.SECONDS)).as("the arm is in the backend").isTrue();
            Future<RemoteProto.Operation> finishing = threads.submit(() -> doomed.sessions.withDeadlineAfter(60, TimeUnit.SECONDS)
                    .finishSession(RemoteProto.FinishSessionRequest.newBuilder().setSessionId(other).setIdempotencyKey("f").build()));
            assertThat(backend.closeEntered.await(20, TimeUnit.SECONDS)).as("the finish is in the backend").isTrue();

            long started = System.nanoTime();
            proxy.kill();

            assertFailedClosed("the wait", failureOf(waiting::get));
            assertFailedClosed("the arm in flight", failureOf(arming::get));
            assertFailedClosed("the finish in flight", failureOf(finishing::get));
            Throwable ended = null;
            for (Object message = stream.messages.poll(20, TimeUnit.SECONDS); message != null && ended == null;
                    message = stream.messages.poll(20, TimeUnit.SECONDS)) {
                if (message instanceof Throwable failure) {
                    ended = failure;
                } else if (message instanceof RemoteProto.SubscribeResponse response) {
                    stream.seen.add(response);
                }
            }
            assertThat(ended).as("the stream ends with a failure, never with Completed").isNotNull();
            assertFailedClosed("the stream", ended.getCause() instanceof StatusRuntimeException ? ended.getCause() : ended);
            assertThat(stream.seen).as("nothing the stream carried says the trace is complete")
                    .noneMatch(RemoteProto.SubscribeResponse::hasCompleted);
            assertThat(TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - started))
                    .as("every pending call failed because the transport did, not because a 60 second deadline ran out").isLessThan(30);

            // Afterwards nothing the client asks is answered, and nothing it asks reads as done.
            assertFailedClosed("a disarm", failureOf(() -> doomed.faults.withDeadlineAfter(20, TimeUnit.SECONDS).disarmFault(
                    RemoteProto.DisarmFaultRequest.newBuilder().setSessionId(id).setIdempotencyKey("d1").setRuleId("r1").build())));
            assertFailedClosed("a read of the rule", failureOf(() -> doomed.faults.withDeadlineAfter(20, TimeUnit.SECONDS).getFault(
                    RemoteProto.GetFaultRequest.newBuilder().setSessionId(id).setRuleId("r1").build())));
            assertFailedClosed("a retry of the finish", failureOf(() -> doomed.sessions.withDeadlineAfter(20, TimeUnit.SECONDS).finishSession(
                    RemoteProto.FinishSessionRequest.newBuilder().setSessionId(other).setIdempotencyKey("f").build())));
            // Nothing of the dead host is left listening (a listener closed while another thread is in accept may linger a moment).
            awaitCondition("the dead host's listener to refuse connections", () -> {
                try {
                    new java.net.Socket(java.net.InetAddress.getLoopbackAddress(), proxy.port()).close();
                    return false;
                } catch (java.net.ConnectException refused) {
                    return true;
                } catch (IOException unexpected) {
                    return false;
                }
            });

            // The effect of the mutation in flight is real on the host, which the client could not know: it is of unknown effect.
            // (The arm first: once the finish closes the session, an arm would meet a closed one.)
            backend.armGate.countDown();
            awaitCondition("the in-flight arm to land on the host", () -> backend.sessions.get(0).armedRules().stream()
                    .anyMatch(rule -> rule.value().equals("r2")));
            backend.closeGate.countDown();
        } finally {
            if (backend.armGate != null) {
                backend.armGate.countDown();
            }
            if (backend.closeGate != null) {
                backend.closeGate.countDown();
            }
            doomedChannel.shutdownNow();
            proxy.close();
        }
    }

    @Test
    void c72_aHostStartedAfterTheDeathOfAnotherHonoursNothingOfItNeitherItsInstanceItsSessionNorAnyOfItsKeys() throws Exception {
        String dead = host.hostInstanceId();
        String id = openWithFaults("k1");
        RemoteProto.Operation armed = arm(id, "a1", returnsError("r1"));

        BackendRegistry successorRegistry = BackendRegistry.of(List.of(backend));
        KestrelHost successor = KestrelHost.start(HostOptions.of(successorRegistry, RemoteClient.verifierText(PRINCIPAL)).withFaults(true));
        ManagedChannel successorChannel = Grpc.newChannelBuilder(successor.address(), InsecureChannelCredentials.create()).build();
        try {
            RemoteClient newPrincipal = new RemoteClient(successorChannel, PRINCIPAL);
            RemoteClient newSession = new RemoteClient(successorChannel, SESSION);
            assertThat(successor.hostInstanceId()).as("a new start has a new identity").isNotEqualTo(dead);
            int sessionsBefore = backend.sessions.size();

            // A request naming the dead instance is refused as a restart: a retry of the arm, of the creation and a read.
            assertThat(refusedWith(() -> newSession.faults.armFault(RemoteProto.ArmFaultRequest.newBuilder().setSessionId(id)
                    .setIdempotencyKey("a1").setRule(returnsError("r1")).setHostInstanceId(dead).build())))
                    .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_HOST_RESTARTED);
            assertThat(refusedWith(() -> newPrincipal.sessions.createSession(
                    RemoteClient.create("k1", SESSION).setHostInstanceId(dead).build())))
                    .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_HOST_RESTARTED);
            assertThat(refusedWith(() -> newSession.faults.getFault(RemoteProto.GetFaultRequest.newBuilder()
                    .setSessionId(id).setRuleId("r1").setHostInstanceId(dead).build())))
                    .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_HOST_RESTARTED);
            // One that names no instance finds no such session, and no key of the dead host is an established record.
            assertThat(refusedWith(() -> newSession.faults.armFault(RemoteProto.ArmFaultRequest.newBuilder().setSessionId(id)
                    .setIdempotencyKey("a1").setRule(returnsError("r1")).build())))
                    .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
            assertThat(refusedWith(() -> newSession.operations.get(
                    RemoteProto.GetOperationRequest.newBuilder().setSessionId(id).setIdempotencyKey("a1").build())))
                    .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
            assertThat(refusedWith(() -> newPrincipal.operations.get(
                    RemoteProto.GetOperationRequest.newBuilder().setCreationScope("principal").setIdempotencyKey("k1").build())))
                    .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
            assertThat(refusedWith(() -> newSession.sessions.finishSession(
                    RemoteProto.FinishSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("f").build())))
                    .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
            assertThat(backend.sessions).as("nothing was created or replayed by a refused request").hasSize(sessionsBefore);
            assertThat(armed.getState()).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        } finally {
            successorChannel.shutdownNow();
            successor.close();
            successorRegistry.close();
        }
    }

    // The isolation scenario, written once and run against the host over the scripted backend and, in the bites-test, over the
    // same backend with a deliberate flaw: its sessions share one ledger, one log and one set of holds.

    private static String ruleEventOf(RemoteProto.ObservedEvent e) {
        if (e.hasRuleArmed()) {
            return "rule-armed:" + e.getRuleArmed().getRuleId();
        } else if (e.hasRuleMatched()) {
            return "rule-matched:" + e.getRuleMatched().getRuleId();
        } else if (e.hasFaultApplied()) {
            return "fault-applied:" + e.getFaultApplied().getRuleId() + ":" + e.getFaultApplied().getActionKind();
        } else if (e.hasRequestHoldResolved()) {
            return "request-hold-resolved:" + e.getRequestHoldResolved().getRuleId() + ":" + e.getRequestHoldResolved().getState().name();
        }
        return null;
    }

    private static List<String> ruleEventsOf(List<RemoteProto.ObservedEvent> events) {
        return events.stream().map(HostContractTest::ruleEventOf).filter(java.util.Objects::nonNull).toList();
    }

    private record Own(List<String> armed, String state, int hits, int applied, long logEnd) {}

    private Own ownOf(RemoteClient client, String id) {
        RemoteProto.FaultStatus status = client.faults.getFault(RemoteProto.GetFaultRequest.newBuilder().setSessionId(id).setRuleId("r1").build());
        List<String> armed = client.faults.listFaults(RemoteProto.ListFaultsRequest.newBuilder().setSessionId(id).build()).getArmedRuleIdsList();
        long end = client.state.readState(read(id, offsets(ref("t", 0)), RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER))
                .getPresent().getPartitionOffsets().getOffsets(0).getHighWatermark();
        return new Own(List.copyOf(armed), status.getState().name(), status.getHits(), status.getApplied(), end);
    }

    /** What a session's live stream carries of its rules, from the start until its fault was applied. */
    private static List<String> liveRuleEvents(RemoteClient client, String id) throws InterruptedException {
        RemoteClient.Stream stream = new RemoteClient.Stream();
        client.eventsAsync.subscribe(RemoteProto.SubscribeRequest.newBuilder().setSessionId(id).setFromStart(true).build(), stream.observer());
        List<String> seen = new java.util.ArrayList<>();
        for (RemoteProto.SubscribeResponse m = stream.next(10_000); m != null; m = stream.next(10_000)) {
            String described = m.hasEvent() ? ruleEventOf(m.getEvent()) : null;
            if (described != null) {
                seen.add(described);
                if (m.getEvent().hasFaultApplied()) {
                    return seen;
                }
            }
        }
        seen.add("<the stream ended before the fault was applied>");
        return seen;
    }

    /** Runs both steps at once behind a latch and waits for both: a barrier, so nothing of the next phase starts before they are done. */
    private void inParallel(java.util.concurrent.Callable<?> holderStep, java.util.concurrent.Callable<?> errorerStep) throws Exception {
        CountDownLatch start = new CountDownLatch(1);
        Future<?> a = threads.submit(() -> { start.await(); return holderStep.call(); });
        Future<?> b = threads.submit(() -> { start.await(); return errorerStep.call(); });
        start.countDown();
        a.get(60, TimeUnit.SECONDS);
        b.get(60, TimeUnit.SECONDS);
    }

    private List<String> isolationViolations() throws Exception {
        List<String> v = new java.util.concurrent.CopyOnWriteArrayList<>();
        backend.holdsAdvertised = true;
        RemoteClient holder = session;
        RemoteClient errorer = new RemoteClient(channel, OTHER);
        String hId = principal.sessions.createSession(RemoteClient.create("open-holder", SESSION).build())
                .getCreateSession().getOpened().getSessionId();
        String eId = principal.sessions.createSession(RemoteClient.create("open-errorer", OTHER).build())
                .getCreateSession().getOpened().getSessionId();
        ScriptedBackend.Session hs = backend.sessions.get(0);
        ScriptedBackend.Session es = backend.sessions.get(1);
        java.util.concurrent.atomic.AtomicLong hEnd = new java.util.concurrent.atomic.AtomicLong();
        java.util.concurrent.atomic.AtomicLong eEnd = new java.util.concurrent.atomic.AtomicLong();
        hs.ownStateScript = request -> snapshot(request.query(),
                new StateValue.PartitionOffsetsValue(Map.of(T0, new StateValue.PartitionOffset(0, hEnd.get(), OptionalLong.empty()))),
                OptionalLong.of(5), ConsistencyGuarantee.AT_LEAST_FRONTIER);
        es.ownStateScript = request -> snapshot(request.query(),
                new StateValue.PartitionOffsetsValue(Map.of(T0, new StateValue.PartitionOffset(0, eEnd.get(), OptionalLong.empty()))),
                OptionalLong.of(5), ConsistencyGuarantee.AT_LEAST_FRONTIER);

        // The same rule id and the same key a1 in both sessions, armed together; both rules then fire on their own traffic.
        java.util.concurrent.atomic.AtomicReference<RemoteProto.Operation> holderArm = new java.util.concurrent.atomic.AtomicReference<>();
        java.util.concurrent.atomic.AtomicReference<RemoteProto.Operation> errorerArm = new java.util.concurrent.atomic.AtomicReference<>();
        inParallel(
                () -> holderArm.updateAndGet(x -> holder.faults.armFault(RemoteProto.ArmFaultRequest.newBuilder()
                        .setSessionId(hId).setIdempotencyKey("a1").setRule(holdsRequest("r1")).build())),
                () -> errorerArm.updateAndGet(x -> errorer.faults.armFault(RemoteProto.ArmFaultRequest.newBuilder()
                        .setSessionId(eId).setIdempotencyKey("a1").setRule(returnsError("r1")).build())));
        for (Map.Entry<String, RemoteProto.Operation> arm : Map.of("holder", holderArm.get(), "errorer", errorerArm.get()).entrySet()) {
            if (arm.getValue().getState() != RemoteProto.OperationState.SUCCEEDED) {
                v.add(arm.getKey() + ": arming r1 under the key a1 did not succeed: " + arm.getValue().getState());
            }
        }
        if (!v.isEmpty()) {
            return v;
        }
        inParallel(
                () -> hs.holdRequest("r1"),
                () -> { es.matchedAndApplied("r1", studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_APPLY, "return-error"); return null; });
        inParallel(
                () -> holder.faults.waitFault(RemoteProto.WaitFaultRequest.newBuilder().setSessionId(hId).setRuleId("r1")
                        .setKind(RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_FIRED).setTimeoutMillis(10_000).build()),
                () -> errorer.faults.waitFault(RemoteProto.WaitFaultRequest.newBuilder().setSessionId(eId).setRuleId("r1")
                        .setKind(RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_FIRED).setTimeoutMillis(10_000).build()));

        Own hold = ownOf(holder, hId);
        Own fail = ownOf(errorer, eId);
        for (Map.Entry<String, Own> entry : Map.of("holder", hold, "errorer", fail).entrySet()) {
            Own own = entry.getValue();
            if (!own.armed().equals(List.of("r1"))) {
                v.add(entry.getKey() + ": armed rules " + own.armed() + ", want [r1]");
            }
            if (own.hits() != 1 || own.applied() != 1) {
                v.add(entry.getKey() + ": r1 has " + own.hits() + " hits and " + own.applied() + " applications, want 1 and 1");
            }
            if (own.logEnd() != 0) {
                v.add(entry.getKey() + ": the witness reads end offset " + own.logEnd() + ", nothing was applied yet");
            }
        }
        List<String> holderLive = liveRuleEvents(holder, hId);
        List<String> errorerLive = liveRuleEvents(errorer, eId);
        if (!holderLive.equals(List.of("rule-armed:r1", "rule-matched:r1", "fault-applied:r1:hold-request"))) {
            v.add("holder: live events " + holderLive + ", want its own arm, match and hold only");
        }
        if (!errorerLive.equals(List.of("rule-armed:r1", "rule-matched:r1", "fault-applied:r1:return-error"))) {
            v.add("errorer: live events " + errorerLive + ", want its own arm, match and error answer only");
        }

        // The errorer releases r1 under the holder's key x1: its r1 is no hold rule, so it is refused and the holder's hold is untouched.
        try {
            errorer.faults.releaseHold(RemoteProto.ReleaseHoldRequest.newBuilder().setSessionId(eId).setIdempotencyKey("x1").setRuleId("r1").build());
            v.add("errorer: releasing a rule that is no hold succeeded");
        } catch (StatusRuntimeException refused) {
            if (RemoteClient.kindOf(refused) != RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT) {
                v.add("errorer: releasing a rule that is no hold was refused " + RemoteClient.kindOf(refused));
            }
        }
        if (holder.faults.waitFault(RemoteProto.WaitFaultRequest.newBuilder().setSessionId(hId).setRuleId("r1")
                .setKind(RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_RESOLVED).setTimeoutMillis(300).build()).getResultCase()
                != RemoteProto.WaitFaultResponse.ResultCase.TIMED_OUT) {
            v.add("holder: its hold was resolved by the other session's release");
        }

        // The errorer disarms its r1 (key d1): the holder's stays armed and unchanged.
        errorer.faults.disarmFault(RemoteProto.DisarmFaultRequest.newBuilder().setSessionId(eId).setIdempotencyKey("d1").setRuleId("r1").build());
        Own errorerAfter = ownOf(errorer, eId);
        if (!errorerAfter.armed().isEmpty() || !errorerAfter.state().equals("FAULT_STATE_DISARMED")) {
            v.add("errorer: after its disarm it reads " + errorerAfter);
        }
        if (!ownOf(holder, hId).equals(hold)) {
            v.add("holder: changed when the other session disarmed its r1");
        }

        // The holder releases under the same key x1; its record is applied once; the errorer's witness and counts did not move.
        try {
            RemoteProto.Operation released = holder.faults.releaseHold(
                    RemoteProto.ReleaseHoldRequest.newBuilder().setSessionId(hId).setIdempotencyKey("x1").setRuleId("r1").build());
            if (released.getReleaseHold().getHoldsCount() != 1
                    || released.getReleaseHold().getHolds(0).getState() != RemoteProto.HoldState.HOLD_STATE_RELEASED) {
                v.add("holder: its release did not release its hold: " + released.getReleaseHold());
            }
        } catch (StatusRuntimeException refused) {
            v.add("holder: its release under the key x1 was refused " + RemoteClient.kindOf(refused));
        }
        hEnd.set(1);
        Own holderReleased = ownOf(holder, hId);
        if (holderReleased.logEnd() != 1) {
            v.add("holder: the witness reads end offset " + holderReleased.logEnd() + " after its release, want 1");
        }
        Own errorerLater = ownOf(errorer, eId);
        if (errorerLater.logEnd() != 0 || errorerLater.hits() != 1 || errorerLater.applied() != 1) {
            v.add("errorer: its witness or counts moved with the other session's release: " + errorerLater);
        }

        // The errorer finishes (its cluster is closed) while the holder keeps working under the same keys; each trace is its own.
        java.util.concurrent.atomic.AtomicReference<List<String>> errorerEvents = new java.util.concurrent.atomic.AtomicReference<>(List.of());
        inParallel(
                () -> {
                    errorerEvents.set(ruleEventsOf(errorer.sessions.finishSession(RemoteProto.FinishSessionRequest.newBuilder()
                            .setSessionId(eId).setIdempotencyKey("f").build()).getFinishSession().getComplete().getEventsList()));
                    return null;
                },
                () -> {
                    if (!ownOf(holder, hId).armed().equals(List.of("r1"))) {
                        v.add("holder: not armed while the other session finishes");
                    }
                    return holder.faults.disarmFault(RemoteProto.DisarmFaultRequest.newBuilder()
                            .setSessionId(hId).setIdempotencyKey("d1").setRuleId("r1").build());
                });
        List<String> holderEvents = ruleEventsOf(holder.sessions.finishSession(RemoteProto.FinishSessionRequest.newBuilder()
                .setSessionId(hId).setIdempotencyKey("f").build()).getFinishSession().getComplete().getEventsList());
        List<String> wantHolder = List.of("rule-armed:r1", "rule-matched:r1", "fault-applied:r1:hold-request",
                "request-hold-resolved:r1:HOLD_STATE_RELEASED");
        List<String> wantErrorer = List.of("rule-armed:r1", "rule-matched:r1", "fault-applied:r1:return-error");
        if (!holderEvents.equals(wantHolder)) {
            v.add("holder: finished trace " + holderEvents + ", want " + wantHolder);
        }
        if (!errorerEvents.get().equals(wantErrorer)) {
            v.add("errorer: finished trace " + errorerEvents.get() + ", want " + wantErrorer);
        }
        return v;
    }

    @Test
    void c73_twoIndependentConsumersOfOneHostWithTheSameRuleIdsAndKeysNeverSeeEachOthersRulesHoldsCountsEventsWitnessesOrResults() throws Exception {
        assertThat(isolationViolations()).as("the consumers were not isolated").isEmpty();
    }

    @Test
    void theIsolationScenarioBitesABackendWhoseSessionsShareTheirLedgerLogAndHolds() throws Exception {
        backend.sharesStateAcrossSessions = true;

        List<String> violations = isolationViolations();

        assertThat(violations).as("the scenario must notice that two sessions share state").isNotEmpty();
    }

    // ---- C74 .. C83: scenario runs (D9) -----------------------------------------------------------------------------

    private static final RemoteReader RUNS = new RemoteReader();

    private static RemoteProto.ScenarioAssertion produceAtLeast(int n) {
        return RemoteProto.ScenarioAssertion.newBuilder()
                .setRequestObserved(RemoteProto.RequestObservedAssertion.newBuilder().setApiKey(0).setAtLeast(n)).build();
    }

    /** A definition for the scripted backend: one broker, one topic, an external workload and "at least one Produce". */
    private static RemoteProto.ScenarioDefinition.Builder definition(String name) {
        return RemoteProto.ScenarioDefinition.newBuilder()
                .setSchemaVersion(1)
                .setName(name)
                .setCluster(RemoteProto.ClusterSpec.newBuilder()
                        .setBrokers(1)
                        .addTopics(RemoteProto.TopicSpec.newBuilder().setName("t").setPartitions(1))
                        .setKafkaRelease(RemoteProto.KafkaRelease.newBuilder().setMajor(3).setMinor(7)))
                .setDeadlineMillis(120_000)
                .setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setUntyped(com.google.protobuf.Empty.getDefaultInstance()))
                .addAssertions(produceAtLeast(1));
    }

    private static RemoteProto.ScenarioStep startWorkloadStep() {
        return RemoteProto.ScenarioStep.newBuilder().setStartWorkload(RemoteProto.StartWorkloadStep.getDefaultInstance()).build();
    }

    private static RemoteProto.ScenarioStep awaitWorkloadStep() {
        return RemoteProto.ScenarioStep.newBuilder().setAwaitWorkload(RemoteProto.AwaitWorkloadStep.getDefaultInstance()).build();
    }

    /** Where a run executes (#205): the scripted backend, with no endpoint settings and no security. */
    private static RemoteProto.ExecutionTarget.Builder target(String backendName) {
        return RemoteProto.ExecutionTarget.newBuilder().setBackend(backendName);
    }

    private RemoteProto.Operation createRun(String key, RemoteProto.ScenarioDefinition definition) {
        return createRun(key, definition, target("scripted").build());
    }

    private RemoteProto.Operation createRun(String key, RemoteProto.ScenarioDefinition definition, RemoteProto.ExecutionTarget target) {
        return principal.scenarios.createRun(
                RemoteProto.CreateRunRequest.newBuilder().setIdempotencyKey(key).setDefinition(definition).addRequiredFeatures("scenario.workload-contract.v1").setTarget(target)
                        .addRequiredFeatures("scenario.assert.group-recovery.v1").build());
    }

    private String runIdOf(RemoteProto.Operation operation) {
        assertThat(operation.getState()).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(operation.getResultCase()).isEqualTo(RemoteProto.Operation.ResultCase.CREATE_RUN);
        assertThat(operation.getCreateRun().getRunId()).isNotBlank();
        return operation.getCreateRun().getRunId();
    }

    private RemoteProto.Run getRun(String runId) {
        return principal.scenarios.getRun(RemoteProto.GetRunRequest.newBuilder().setRunId(runId).build());
    }

    /**
     * Reads the run until it satisfies {@code until}. Polling observes state transitions, not elapsed time.
     * A terminal run cannot advance to an unmet milestone; fail with its actual outcome instead of exhausting the watchdog.
     */
    private RemoteProto.Run awaitRun(String runId, java.util.function.Predicate<RemoteProto.Run> until) {
        long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        RemoteProto.Run run = getRun(runId);
        while (!until.test(run)) {
            if (run.getState() == RemoteProto.RunState.RUN_STATE_TERMINAL) {
                throw new AssertionError("the run became terminal before reaching the awaited state: " + run);
            }
            if (System.nanoTime() > limit) {
                throw new AssertionError("the run did not reach the awaited state within 60s: " + run);
            }
            java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(2));
            run = getRun(runId);
        }
        return run;
    }

    private RemoteProto.Run awaitPublished(String runId) {
        return awaitRun(runId, r -> RUNS.run(r) == RemoteReader.RunReading.RUNNING && r.getBootstrapServersCount() > 0);
    }

    private RemoteProto.Run awaitTerminal(String runId) {
        return awaitRun(runId, r -> r.getState() == RemoteProto.RunState.RUN_STATE_TERMINAL);
    }

    private static final String SIGNALS_FEATURE = "scenario.signals.v1";

    /** A signal for the run, listing the feature SignalRun requires; the caller sets the one variant. */
    private static RemoteProto.SignalRunRequest.Builder signalOf(String runId) {
        return RemoteProto.SignalRunRequest.newBuilder().setRunId(runId).addRequiredFeatures(SIGNALS_FEATURE);
    }

    private RemoteProto.SignalRunResponse signalRun(RemoteProto.SignalRunRequest.Builder request) {
        return principal.scenarios.signalRun(request.build());
    }

    /** The final claim of a workload that reports nothing. */
    private RemoteProto.Run signal(String runId) {
        return signalRun(signalOf(runId).setBareCompletion(RemoteProto.BareCompletion.getDefaultInstance())).getRun();
    }

    private RemoteProto.Run cancel(String runId) {
        return principal.scenarios.cancelRun(RemoteProto.CancelRunRequest.newBuilder().setRunId(runId).build());
    }

    private void startWithRunLimits(RunLimits limits) throws IOException {
        runLimits = limits;
        startWith(HostLimits.defaults());
    }

    private RemoteProto.ValidateScenarioRequest validating(RemoteProto.ScenarioDefinition definition) {
        return RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(definition).addRequiredFeatures("scenario.workload-contract.v1")
                .addRequiredFeatures("scenario.assert.group-recovery.v1").build();
    }

    @Test
    void c74_validatingAScenarioDefinitionHasNoEffectAndAnInvalidOneOrAnUnknownVersionIsRefusedBeforeAnyRunRecordOrCluster() throws IOException {
        startWithRunLimits(RunLimits.defaults().withMaxRunsPerPrincipal(1));
        RemoteProto.ScenarioDefinition ok = definition("c74").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build();
        Map<String, RemoteProto.ScenarioDefinition> invalid = new java.util.LinkedHashMap<>();
        invalid.put("no name", definition(" ").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("no schema version", definition("n").setSchemaVersion(0).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("no cluster release", definition("n").setCluster(RemoteProto.ClusterSpec.newBuilder().setBrokers(1)).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("no assertions", definition("n").clearAssertions().addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("an unset step", definition("n").addSteps(RemoteProto.ScenarioStep.getDefaultInstance()).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("an unset assertion", definition("n").addAssertions(RemoteProto.ScenarioAssertion.getDefaultInstance()).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("an assertion that cannot fail",
                definition("n").clearAssertions().addAssertions(produceAtLeast(0)).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("at_least not set", definition("n").clearAssertions().addAssertions(RemoteProto.ScenarioAssertion.newBuilder()
                .setRequestObserved(RemoteProto.RequestObservedAssertion.newBuilder().setApiKey(0))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("exactly not set", definition("n").clearAssertions().addAssertions(RemoteProto.ScenarioAssertion.newBuilder()
                .setFaultApplied(RemoteProto.FaultAppliedAssertion.newBuilder().setRuleId("r1"))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("no deadline", definition("n").setDeadlineMillis(0).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        RemoteProto.ScenarioStep prepare = RemoteProto.ScenarioStep.newBuilder()
                .setPrepareObservation(RemoteProto.PrepareObservationStep.newBuilder().setRuleId("observed").setSelector(produceOfT0())).build();
        RemoteProto.ScenarioStep await = RemoteProto.ScenarioStep.newBuilder()
                .setAwaitObservation(RemoteProto.AwaitObservationStep.newBuilder().setRuleId("observed")).build();
        invalid.put("external workload without lifecycle", definition("n").build());
        invalid.put("start without completion", definition("n").addSteps(startWorkloadStep()).build());
        invalid.put("completion before start", definition("n").addSteps(awaitWorkloadStep()).addSteps(startWorkloadStep()).build());
        invalid.put("duplicate named witness", definition("n").addSteps(witnessStep("duplicate", "t", 0))
                .addSteps(witnessStep("duplicate", "t", 0)).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("a wait with no workload", definition("n").setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setNone(com.google.protobuf.Empty.getDefaultInstance())).addSteps(prepare).addSteps(await).build());
        invalid.put("await without preparation", definition("n").addSteps(startWorkloadStep()).addSteps(await).addSteps(awaitWorkloadStep()).build());
        invalid.put("await before preparation", definition("n").addSteps(startWorkloadStep()).addSteps(await).addSteps(prepare).addSteps(awaitWorkloadStep()).build());
        invalid.put("duplicate preparation", definition("n").addSteps(prepare).addSteps(prepare).addSteps(startWorkloadStep()).addSteps(await).addSteps(awaitWorkloadStep()).build());
        invalid.put("prepare after traffic starts", definition("n").addSteps(startWorkloadStep()).addSteps(awaitSignalStep("go")).addSteps(prepare).addSteps(awaitWorkloadStep()).build());
        invalid.put("prepare with no selector", definition("n").addSteps(RemoteProto.ScenarioStep.newBuilder()
                .setPrepareObservation(RemoteProto.PrepareObservationStep.newBuilder().setRuleId("observed"))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("an arm step with an unset rule", definition("n").addSteps(RemoteProto.ScenarioStep.newBuilder()
                .setArm(RemoteProto.ArmStep.getDefaultInstance())).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());

        // A ReleaseHold is legal only after an actual hold has been armed (ADR-0012).
        RemoteProto.ScenarioStep releaseR1 = RemoteProto.ScenarioStep.newBuilder()
                .setReleaseHold(RemoteProto.ReleaseHoldStep.newBuilder().setRuleId("r1")).build();
        RemoteProto.ScenarioStep armError = RemoteProto.ScenarioStep.newBuilder()
                .setArm(RemoteProto.ArmStep.newBuilder().setRule(returnsError("r1"))).build();
        RemoteProto.ScenarioStep armHold = RemoteProto.ScenarioStep.newBuilder()
                .setArm(RemoteProto.ArmStep.newBuilder().setRule(holdsRequest("r1"))).build();
        invalid.put("release of an unarmed rule", definition("n").addSteps(startWorkloadStep()).addSteps(releaseR1).addSteps(awaitWorkloadStep()).build());
        invalid.put("release of a non-hold rule", definition("n").addSteps(armError).addSteps(startWorkloadStep()).addSteps(releaseR1).addSteps(awaitWorkloadStep()).build());
        invalid.put("release before arming a hold", definition("n").addSteps(startWorkloadStep()).addSteps(releaseR1).addSteps(armHold).addSteps(awaitWorkloadStep()).build());

        for (Map.Entry<String, RemoteProto.ScenarioDefinition> entry : invalid.entrySet()) {
            assertThat(refusedWith(() -> principal.scenarios.validateScenario(validating(entry.getValue()))))
                    .as("validating: " + entry.getKey()).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
            assertThat(refusedWith(() -> createRun("bad", entry.getValue())))
                    .as("creating: " + entry.getKey()).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        }
        RemoteProto.ScenarioDefinition future = definition("n").setSchemaVersion(2).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build();
        StatusRuntimeException unknownVersion = refusal(() -> principal.scenarios.validateScenario(validating(future)));
        assertThat(RemoteClient.kindOf(unknownVersion)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(RemoteClient.detailOf(unknownVersion).getMissingCapabilityIdsList()).containsExactly("scenario.schema.v2");
        assertThat(refusedWith(() -> createRun("bad", future))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);

        // A valid definition answers what it needs, derived from its steps and assertions.
        RemoteProto.ScenarioDefinition withSteps = definition("c74-steps")
                .addSteps(armError)
                .addSteps(prepare).addSteps(startWorkloadStep()).addSteps(await).addSteps(await)
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder()
                        .setFaultApplied(RemoteProto.FaultAppliedAssertion.newBuilder().setRuleId("r1").setExactly(1))).addSteps(awaitWorkloadStep())
                .build();
        assertThat(principal.scenarios.validateScenario(validating(ok)).getRequiredCapabilityIdsList())
                .contains("observation.events", "observation.event.request-observed");
        assertThat(principal.scenarios.validateScenario(validating(withSteps)).getRequiredCapabilityIdsList())
                .contains("fault.arming", "fault.before-apply.error.api-0.code-10", "fault.observe.api-0", "observation.event.fault-applied");

        // Verify capability derivation for release separately, with an actual hold.
        RemoteProto.ScenarioDefinition withHold = definition("c74-hold").addSteps(armHold).addSteps(startWorkloadStep()).addSteps(releaseR1).addSteps(awaitWorkloadStep()).build();
        assertThat(principal.scenarios.validateScenario(validating(withHold)).getRequiredCapabilityIdsList())
                .contains("fault.arming", "fault.before-apply.hold.api-0.signal", "observation.events",
                        "observation.event.request-observed", "observation.event.fault-applied");

        // Nothing started and nothing was recorded: the one run the cap allows is still available.
        assertThat(backend.sessions).as("no cluster was provisioned").isEmpty();
        String runId = runIdOf(createRun("c74-ok", ok));
        assertThat(runId).isNotBlank();
    }

    private static RemoteProto.ScenarioStep checkpointStep(String name) {
        return RemoteProto.ScenarioStep.newBuilder().setAwaitWorkloadCheckpoint(
                RemoteProto.AwaitWorkloadCheckpointStep.newBuilder().setName(name)).build();
    }

    private static RemoteProto.ScenarioStep resumeStep(String name) {
        return RemoteProto.ScenarioStep.newBuilder().setResumeWorkload(
                RemoteProto.ResumeWorkloadStep.newBuilder().setName(name)).build();
    }

    private RemoteProto.Run checkpointArrival(String id, String name) {
        return signalRun(signalOf(id).setCheckpointArrival(RemoteProto.CheckpointArrival.newBuilder().setName(name))).getRun();
    }

    @Test
    void cooperativeCheckpointArrivalIsNotPermissionToResumeAndLatePreparationTargetsLaterTraffic() {
        // The scripted backend defaults to request observation only. Prepared observations arm a rule.
        backend.faultsAdvertised = true;
        RemoteProto.ScenarioStep prepare = RemoteProto.ScenarioStep.newBuilder().setPrepareObservation(
                RemoteProto.PrepareObservationStep.newBuilder().setRuleId("late").setSelector(produceOfT0())).build();
        RemoteProto.ScenarioStep await = RemoteProto.ScenarioStep.newBuilder().setAwaitObservation(
                RemoteProto.AwaitObservationStep.newBuilder().setRuleId("late")).build();
        var d = definition("checkpoint").addSteps(startWorkloadStep()).addSteps(checkpointStep("first"))
                .addSteps(awaitSignalStep("intervene")).addSteps(prepare).addSteps(resumeStep("first"))
                .addSteps(await).addSteps(checkpointStep("second")).addSteps(resumeStep("second"))
                .addSteps(awaitWorkloadStep()).build();
        var validation = principal.scenarios.validateScenario(validating(d));
        assertThat(validation.getRequiredCapabilityIdsList()).contains("fault.observe.api-0");
        var renamed = d.toBuilder().setSteps(1, checkpointStep("other")).setSteps(4, resumeStep("other")).build();
        assertThat(principal.scenarios.validateScenario(validating(renamed)).getDefinitionDigest()).isNotEqualTo(validation.getDefinitionDigest());
        assertThat(refusedWith(() -> createRun("bad-checkpoint", d.toBuilder().setSteps(4, resumeStep("wrong")).build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(backend.sessions).isEmpty();
        String id = runIdOf(createRun("checkpoint", d));
        var running = awaitPublished(id);
        assertThat(running.getWorkloadCheckpointsList()).containsExactly("first", "second");
        assertThat(refusedWith(() -> checkpointArrival(id, "second"))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> checkpointArrival(id, ""))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> signal(id))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        backend.last().request();
        var arrived = checkpointArrival(id, "first");
        assertThat(arrived.getArrivedWorkloadCheckpointsList()).containsExactly("first");
        assertThat(arrived.getResumedWorkloadCheckpointsList()).isEmpty();
        assertThat(checkpointArrival(id, "first").getArrivedWorkloadCheckpointsList()).containsExactly("first");
        assertThat(backend.last().ruleOf("late")).isNull();
        assertThat(refusedWith(() -> signal(id))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        signalBarrier(id, "intervene");
        var resumed = awaitRun(id, r -> r.getResumedWorkloadCheckpointsList().contains("first") || r.hasOutcome());
        assertThat(resumed.getResumedWorkloadCheckpointsList()).containsExactly("first");
        assertThat(backend.last().ruleOf("late")).isNotNull();
        backend.last().matched("late");
        checkpointArrival(id, "second");
        var both = awaitRun(id, r -> r.getResumedWorkloadCheckpointsList().contains("second") || r.hasOutcome());
        assertThat(both.getResumedWorkloadCheckpointsList()).containsExactly("first", "second");
        signal(id);
        var done = awaitTerminal(id);
        assertThat(RUNS.isRunPass(done)).as(done.toString()).isTrue();
        assertThat(done.getArrivedWorkloadCheckpointsList()).containsExactly("first", "second");
        assertThat(streamAll(id, null).stream().filter(RemoteProto.RunEvent::hasWorkloadCheckpointChanged)
                .map(RemoteProto.RunEvent::getWorkloadCheckpointChanged)
                .map(event -> event.getName() + ":" + event.getResumed()).toList())
                .containsExactly("first:false", "first:true", "second:false", "second:true");
    }

    @Test
    void cancellingAPausedRemoteWorkloadNeverIssuesResumePermission() {
        var d = definition("cancel-checkpoint").addSteps(startWorkloadStep()).addSteps(checkpointStep("pause"))
                .addSteps(awaitSignalStep("never")).addSteps(resumeStep("pause")).addSteps(awaitWorkloadStep()).build();
        String id = runIdOf(createRun("cancel-checkpoint", d));
        awaitPublished(id);
        checkpointArrival(id, "pause");
        var waiting = awaitRun(id, r -> stepStates(r).get("3") == RemoteProto.StepState.STEP_STATE_RUNNING || r.hasOutcome());
        assertThat(stepStates(waiting).get("3")).isEqualTo(RemoteProto.StepState.STEP_STATE_RUNNING);
        cancel(id);
        var done = awaitTerminal(id);
        assertThat(done.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_CANCELLED);
        assertThat(done.getArrivedWorkloadCheckpointsList()).containsExactly("pause");
        assertThat(done.getResumedWorkloadCheckpointsList()).isEmpty();
        assertThat(checkpointArrival(id, "pause")).isEqualTo(done);
    }

    @Test
    void c75_aRunWithAnExternalWorkloadPublishesItsBootstrapServersIsSignalledAndEndsPassedWithItsAssertionsEvaluatedOnTheCompleteTrace() {
        String runId = runIdOf(createRun("run-1", definition("c75").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build()));

        RemoteProto.Run running = awaitPublished(runId);

        assertThat(running.getBootstrapServersList()).containsExactly("127.0.0.1:9092");
        assertThat(running.getWorkloadSignalled()).isFalse();
        assertThat(running.hasOutcome()).as("a running run has no outcome").isFalse();
        // The workload's Produce reaches the cluster the run opened, then the workload says it is done.
        backend.last().request();
        assertThat(signal(runId).getWorkloadSignalled()).isTrue();
        RemoteProto.Run done = awaitTerminal(runId);

        assertThat(RUNS.isRunPass(done)).as(done.toString()).isTrue();
        assertThat(done.getOutcome().getAssertionsList()).extracting(RemoteProto.AssertionOutcome::getName)
                .containsExactly("request-observed:api-0>=1");
        assertThat(done.getBootstrapServersList()).as("the cluster is closed").isEmpty();
        assertThat(backend.closes.get()).isEqualTo(1);
        assertThat(getRun(runId)).as("a terminal run is immutable").isEqualTo(done);
    }

    @Test
    void c76_creatingARunIsIdempotentByKeyAndSemanticDefinitionAndADifferentDefinitionUnderTheKeyIsRefused() throws IOException {
        startWithRunLimits(RunLimits.defaults().withMaxRunsPerPrincipal(2));
        RemoteProto.ScenarioDefinition d = definition("c76").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build();

        RemoteProto.Operation first = createRun("k1", d);
        RemoteProto.Operation retried = createRun("k1", d);

        assertThat(retried).as("the recorded operation, never a second execution").isEqualTo(first);
        assertThat(runIdOf(retried)).isEqualTo(runIdOf(first));
        // An equal definition built another way (map entries in another order, an explicit default) is the same definition.
        // (The scripted backend accepts the option "ok" and refuses an unknown one, so "ok" is present in both.)
        RemoteProto.ExecutionTarget reordered = target("scripted").putBackendOptions("ok", "1").putBackendOptions("z", "2").build();
        RemoteProto.ExecutionTarget sameMeaning = target("scripted").putBackendOptions("z", "2").putBackendOptions("ok", "1").build();
        assertThat(refusedWith(() -> createRun("k1", d, reordered))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
        assertThat(refusedWith(() -> createRun("k1", d.toBuilder().setName("another").build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
        assertThat(runIdOf(createRun("k1", d))).isEqualTo(runIdOf(first));
        // The semantic comparison ignores the order of map entries.
        RemoteProto.Operation other = createRun("k2", d, reordered);
        assertThat(createRun("k2", d, sameMeaning)).isEqualTo(other);
        // Exactly one run per key: two keys spent two of the two slots, the retries spent none.
        assertThat(refusedWith(() -> createRun("k3", d))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_RESOURCE_EXHAUSTED);
        awaitPublished(runIdOf(first));
        awaitPublished(runIdOf(other));
        assertThat(backend.sessions).as("one cluster per run, none for a retry").hasSize(2);
    }

    @Test
    void c77_cancellingAnActiveRunEndsItCancelledAndCancellingATerminalRunReturnsTheRecordedOutcomeUnchanged() {
        String active = runIdOf(createRun("k1", definition("c77").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build()));
        awaitPublished(active);

        RemoteProto.Run cancelled = cancel(active);

        assertThat(cancelled.getState()).isEqualTo(RemoteProto.RunState.RUN_STATE_TERMINAL);
        assertThat(cancelled.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_CANCELLED);
        assertThat(RUNS.isRunPass(cancelled)).isFalse();
        assertThat(cancelled.getBootstrapServersList()).isEmpty();
        assertThat(backend.closes.get()).as("the cluster the run opened was released").isEqualTo(1);
        assertThat(cancel(active)).as("cancelling a cancelled run").isEqualTo(cancelled);
        assertThat(getRun(active)).isEqualTo(cancelled);

        // A run that passed is not turned into a cancellation.
        String finished = runIdOf(createRun("k2", definition("c77b").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build()));
        awaitPublished(finished);
        backend.last().request();
        signal(finished);
        RemoteProto.Run passed = awaitTerminal(finished);
        assertThat(RUNS.isRunPass(passed)).isTrue();
        assertThat(cancel(finished)).as("cancelling a passed run returns the recorded outcome").isEqualTo(passed);
        assertThat(getRun(finished)).isEqualTo(passed);
    }

    @Test
    void c78_aDefinitionNeedingACapabilityTheBackendLacksIsARunThatEndsUnsupportedNamingTheIdsAndNoClusterIsLeftRunning() {
        RemoteProto.ScenarioDefinition needsFaults = definition("c78")
                .addSteps(RemoteProto.ScenarioStep.newBuilder().setArm(RemoteProto.ArmStep.newBuilder().setRule(returnsError("r1")))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep())
                .build();

        String runId = runIdOf(createRun("k1", needsFaults));
        RemoteProto.Run done = awaitTerminal(runId);

        assertThat(done.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSUPPORTED);
        assertThat(done.getOutcome().getMissingCapabilityIdsList()).contains("fault.arming", "fault.before-apply.error.api-0.code-10");
        assertThat(RUNS.isRunPass(done)).isFalse();
        assertThat(done.getBootstrapServersList()).isEmpty();
        assertThat(backend.open()).as("no cluster is left running").isZero();
        assertThat(backend.sessions).as("the preflight refused it before any cluster was provisioned").isEmpty();
    }

    @Test
    void statedCapabilityRequirementsJoinTheDerivedOnesAndAnUnadvertisedOneEndsTheRunUnsupportedBeforeProvisioning() {
        RemoteProto.ScenarioDefinition stated = definition("stated").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep())
                .addStatedCapabilityIds("no.such.capability").addStatedCapabilityIds("no.such.capability").addStatedCapabilityIds("a.capability").build();
        var features = principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList();
        assertThat(features).contains("scenario.stated-requirements.v1");

        var validated = principal.scenarios.validateScenario(RemoteProto.ValidateScenarioRequest.newBuilder()
                .setDefinition(stated).addRequiredFeatures("scenario.workload-contract.v1").addAllRequiredFeatures(features).build());
        assertThat(validated.getRequiredCapabilityIdsList()).contains("a.capability", "no.such.capability").doesNotHaveDuplicates();

        // A caller that does not negotiate the feature is refused: the field is never silently dropped.
        assertThatThrownBy(() -> createRun("k0", stated)).isInstanceOf(io.grpc.StatusRuntimeException.class)
                .hasMessageContaining("scenario.stated-requirements.v1");
        String runId = runIdOf(principal.scenarios.createRun(RemoteProto.CreateRunRequest.newBuilder().setIdempotencyKey("k1")
                .setDefinition(stated).addRequiredFeatures("scenario.workload-contract.v1").setTarget(target("scripted").build()).addRequiredFeatures("scenario.stated-requirements.v1").build()));
        RemoteProto.Run done = awaitTerminal(runId);
        assertThat(done.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSUPPORTED);
        assertThat(done.getOutcome().getMissingCapabilityIdsList()).contains("no.such.capability", "a.capability");
        assertThat(RUNS.isRunPass(done)).isFalse();
        assertThat(backend.sessions).as("refused at preflight, before any cluster was provisioned").isEmpty();
    }

    @Test
    void c79_aConclusivelyFailingAssertionEndsTheRunFailedAndNeverPassed() {
        RemoteProto.ScenarioDefinition fiveProduces = definition("c79").clearAssertions().addAssertions(produceAtLeast(5)).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build();
        String runId = runIdOf(createRun("k1", fiveProduces));
        awaitPublished(runId);
        backend.last().request();

        signal(runId);
        RemoteProto.Run done = awaitTerminal(runId);

        assertThat(done.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED);
        assertThat(done.getOutcome().getAssertionsList()).hasSize(1);
        assertThat(done.getOutcome().getAssertions(0).getName()).isEqualTo("request-observed:api-0>=5");
        assertThat(done.getOutcome().getAssertions(0).getPassed()).isFalse();
        assertThat(RUNS.isRunPass(done)).isFalse();
        assertThat(getRun(runId)).as("the outcome never changes").isEqualTo(done);
    }

    @Test
    void c80_theRunCapsRefuseAtTheLifetimeCapTheConcurrentCapAndTheDefinitionSizeAndNeverEvictOrTruncate() throws IOException {
        // The lifetime cap: a new key is refused with no record, an existing key is still answered.
        startWithRunLimits(RunLimits.defaults().withMaxRunsPerPrincipal(1));
        RemoteProto.Operation first = createRun("k1", definition("c80").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        assertThat(refusedWith(() -> createRun("k2", definition("c80b").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build()))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_RESOURCE_EXHAUSTED);
        assertThat(createRun("k1", definition("c80").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build())).isEqualTo(first);

        // The concurrent cap: refused while one is active, accepted once it ended; a refusal left no record behind.
        startWithRunLimits(RunLimits.defaults().withMaxConcurrentRuns(1));
        String active = runIdOf(createRun("k1", definition("c80").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build()));
        awaitPublished(active);
        RemoteProto.ScenarioDefinition second = definition("c80b").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build();
        StatusRuntimeException busy = refusal(() -> createRun("k2", second));
        assertThat(RemoteClient.kindOf(busy)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_RESOURCE_EXHAUSTED);
        assertThat(RemoteClient.detailOf(busy).getRetryable()).isTrue();
        cancel(active);
        String later = runIdOf(createRun("k2", second));
        assertThat(later).isNotEqualTo(active);
        assertThat(runIdOf(createRun("k1", definition("c80").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build()))).as("the first key is still answered").isEqualTo(active);

        // The size cap: a larger definition is refused whole, never truncated.
        startWithRunLimits(RunLimits.defaults().withMaxDefinitionBytes(1024));
        runIdOf(createRun("small", definition("small").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build()));
        RemoteProto.ScenarioDefinition large = definition("x".repeat(4000)).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build();
        assertThat(large.getSerializedSize()).isGreaterThan(1024);
        assertThat(refusedWith(() -> createRun("large", large))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_RESOURCE_EXHAUSTED);
        assertThat(refusedWith(() -> principal.scenarios.validateScenario(validating(large))))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_RESOURCE_EXHAUSTED);
    }

    @Test
    void c81_theSameScenarioRunDirectlyAndThroughTheRemoteSurfaceEndsWithTheSameOutcomeKindAndAssertionNames() {
        for (int required : new int[] {1, 5}) {
            // Directly, through ExecuteScenario with a workload that makes one Produce.
            BackendRegistry direct = BackendRegistry.of(List.of(backend));
            try {
                studio.goodlabs.kafka.kestrel.domain.scenario.Scenario scenario = new studio.goodlabs.kafka.kestrel.domain.scenario.Scenario(
                        "c81",
                        new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification(
                                1,
                                List.of(new studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec("t", 1, Map.of())),
                                new studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget(
                                        new studio.goodlabs.kafka.kestrel.domain.kafka.KafkaRelease(3, 7), Map.of())),
                        Set.of(),
                        List.of(new studio.goodlabs.kafka.kestrel.domain.scenario.Step.StartWorkload(),
                                new studio.goodlabs.kafka.kestrel.domain.scenario.Step.AwaitWorkload()),
                        List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.RequestObservedAssertion(
                                java.util.Optional.of(studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey.of(0)), required)),
                        java.time.Duration.ofSeconds(60));
                studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome directOutcome =
                        studio.goodlabs.kafka.kestrel.api.spi.KestrelBootstrap.executeScenarioOn(direct, "scripted", Map.of(), endpoints -> {
                            backend.last().request();
                            return new studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations() {};
                        }).execute(scenario);

                // Remotely, the same definition.
                String runId = runIdOf(createRun("k" + required, definition("c81").clearAssertions().addAssertions(produceAtLeast(required)).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build()));
                awaitPublished(runId);
                backend.last().request();
                signal(runId);
                RemoteProto.Run remote = awaitTerminal(runId);

                java.util.List<studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult> directAssertions;
                RemoteProto.RunOutcomeKind directKind;
                if (directOutcome instanceof studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome.Passed passed) {
                    directKind = RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_PASSED;
                    directAssertions = passed.assertions();
                } else if (directOutcome instanceof studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome.Failed failed) {
                    directKind = RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED;
                    directAssertions = failed.assertions();
                } else {
                    throw new AssertionError("the direct run ended " + directOutcome);
                }
                assertThat(remote.getOutcome().getKind()).as("outcome kind for at_least " + required).isEqualTo(directKind);
                assertThat(remote.getOutcome().getAssertionsList()).extracting(RemoteProto.AssertionOutcome::getName)
                        .isEqualTo(directAssertions.stream().map(studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult::assertion).toList());
                assertThat(remote.getOutcome().getAssertionsList()).extracting(RemoteProto.AssertionOutcome::getPassed)
                        .isEqualTo(directAssertions.stream().map(studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult::passed).toList());
            } finally {
                direct.close();
            }
        }
    }

    @Test
    void c82_anUnsetOrUnknownRunStateOrOutcomeKindAndAPassWithNoAssertionsOrAFailedOneAreNeverReadAsTerminalOrAsAPass() {
        RemoteReader reader = new RemoteReader();
        RemoteProto.AssertionOutcome ok = RemoteProto.AssertionOutcome.newBuilder().setName("a").setPassed(true).build();
        RemoteProto.AssertionOutcome bad = RemoteProto.AssertionOutcome.newBuilder().setName("b").setPassed(false).build();
        java.util.function.BiFunction<RemoteProto.RunOutcomeKind, RemoteProto.AssertionOutcome[], RemoteProto.Run> terminal = (kind, assertions) -> {
            RemoteProto.RunOutcome.Builder outcome = RemoteProto.RunOutcome.newBuilder().setKind(kind);
            for (RemoteProto.AssertionOutcome assertion : assertions) {
                outcome.addAssertions(assertion);
            }
            return RemoteProto.Run.newBuilder().setState(RemoteProto.RunState.RUN_STATE_TERMINAL).setOutcome(outcome).build();
        };

        assertThat(reader.run(RemoteProto.Run.getDefaultInstance())).as("unset state").isEqualTo(RemoteReader.RunReading.UNRECOGNISED);
        assertThat(reader.run(RemoteProto.Run.newBuilder().setStateValue(77).build())).as("unknown state").isEqualTo(RemoteReader.RunReading.UNRECOGNISED);
        assertThat(reader.run(RemoteProto.Run.newBuilder().setState(RemoteProto.RunState.RUN_STATE_TERMINAL).build()))
                .as("terminal with no outcome").isEqualTo(RemoteReader.RunReading.UNRECOGNISED);
        assertThat(reader.run(RemoteProto.Run.newBuilder().setState(RemoteProto.RunState.RUN_STATE_TERMINAL)
                .setOutcome(RemoteProto.RunOutcome.getDefaultInstance()).build())).as("unset outcome kind").isEqualTo(RemoteReader.RunReading.UNRECOGNISED);
        assertThat(reader.run(RemoteProto.Run.newBuilder().setState(RemoteProto.RunState.RUN_STATE_TERMINAL)
                .setOutcome(RemoteProto.RunOutcome.newBuilder().setKindValue(77)).build())).as("unknown outcome kind").isEqualTo(RemoteReader.RunReading.UNRECOGNISED);
        assertThat(reader.run(RemoteProto.Run.newBuilder().setState(RemoteProto.RunState.RUN_STATE_CREATED).build())).isEqualTo(RemoteReader.RunReading.CREATED);
        assertThat(reader.run(RemoteProto.Run.newBuilder().setState(RemoteProto.RunState.RUN_STATE_RUNNING).build())).isEqualTo(RemoteReader.RunReading.RUNNING);

        assertThat(reader.isRunPass(RemoteProto.Run.getDefaultInstance())).isFalse();
        assertThat(reader.isRunPass(RemoteProto.Run.newBuilder().setStateValue(77).setOutcome(RemoteProto.RunOutcome.newBuilder()
                .setKind(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_PASSED).addAssertions(ok)).build())).as("a pass in an unknown state").isFalse();
        assertThat(reader.isRunPass(RemoteProto.Run.newBuilder().setState(RemoteProto.RunState.RUN_STATE_RUNNING).setOutcome(RemoteProto.RunOutcome.newBuilder()
                .setKind(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_PASSED).addAssertions(ok)).build())).as("a pass that is not terminal").isFalse();
        assertThat(reader.isRunPass(terminal.apply(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_PASSED, new RemoteProto.AssertionOutcome[0])))
                .as("a pass that evaluated nothing").isFalse();
        assertThat(reader.isRunPass(terminal.apply(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_PASSED, new RemoteProto.AssertionOutcome[] {ok, bad})))
                .as("a pass with a failed assertion").isFalse();
        assertThat(reader.isRunPass(terminal.apply(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED, new RemoteProto.AssertionOutcome[] {ok})))
                .as("every other kind").isFalse();
        for (RemoteProto.RunOutcomeKind kind : RemoteProto.RunOutcomeKind.values()) {
            if (kind != RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_PASSED && kind != RemoteProto.RunOutcomeKind.UNRECOGNIZED) {
                assertThat(reader.isRunPass(terminal.apply(kind, new RemoteProto.AssertionOutcome[] {ok}))).as(kind.toString()).isFalse();
            }
        }
        assertThat(reader.isRunPass(terminal.apply(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_PASSED, new RemoteProto.AssertionOutcome[] {ok}))).isTrue();
    }

    @Test
    void c83_scenarioCallsObeyTheSameAdmissionAsTheOtherServicesAndAHostWithoutScenariosIsExactlyThePreviousSurface() throws IOException {
        RemoteProto.GetCapabilitiesResponse capabilities = principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance());
        assertThat(capabilities.getSupportedFeaturesList()).contains("scenario.v1", "scenario.prepared-observation.v1", "scenario.explicit-workload.v1", "scenario.workload-checkpoint.v1");
        assertThat(capabilities.getLimits().getMaxRunsPerPrincipal()).isEqualTo(RunLimits.defaults().maxRunsPerPrincipal());
        assertThat(capabilities.getLimits().getMaxConcurrentRuns()).isEqualTo(RunLimits.defaults().maxConcurrentRuns());
        assertThat(capabilities.getLimits().getMaxDefinitionBytes()).isEqualTo(RunLimits.defaults().maxDefinitionBytes());

        RemoteProto.ScenarioDefinition d = definition("c83").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build();
        List<java.util.function.Function<RemoteClient, Runnable>> calls = List.of(
                c -> () -> c.scenarios.validateScenario(RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(d).addRequiredFeatures("scenario.workload-contract.v1")
                        .addRequiredFeatures("scenario.v9").setHostInstanceId("").build()),
                c -> () -> c.scenarios.createRun(RemoteProto.CreateRunRequest.newBuilder().setIdempotencyKey("k").setDefinition(d).addRequiredFeatures("scenario.workload-contract.v1")
                        .setTarget(target("scripted")).addRequiredFeatures("scenario.v9").build()),
                c -> () -> c.scenarios.getRun(RemoteProto.GetRunRequest.newBuilder().setRunId("run-x").addRequiredFeatures("scenario.v9").build()),
                c -> () -> c.scenarios.signalRun(RemoteProto.SignalRunRequest.newBuilder().setRunId("run-x").addRequiredFeatures("scenario.v9").build()),
                c -> () -> c.scenarios.cancelRun(RemoteProto.CancelRunRequest.newBuilder().setRunId("run-x").addRequiredFeatures("scenario.v9").build()));
        for (java.util.function.Function<RemoteClient, Runnable> call : calls) {
            StatusRuntimeException refused = refusal(call.apply(principal));
            assertThat(RemoteClient.kindOf(refused)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
            assertThat(RemoteClient.detailOf(refused).getMissingCapabilityIdsList()).containsExactly("scenario.v9");
        }
        // Another host instance, another credential, no credential, an unknown run.
        assertThat(refusedWith(() -> principal.scenarios.getRun(RemoteProto.GetRunRequest.newBuilder().setRunId("run-x")
                .setHostInstanceId("another-instance").build()))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_HOST_RESTARTED);
        assertThat(refusedWith(() -> principal.scenarios.createRun(RemoteProto.CreateRunRequest.newBuilder().setIdempotencyKey("k")
                .setDefinition(d).addRequiredFeatures("scenario.workload-contract.v1").setHostInstanceId("another-instance").build()))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_HOST_RESTARTED);
        RemoteClient stranger = new RemoteClient(channel, OTHER);
        RemoteClient anonymous = new RemoteClient(channel, null);
        for (RemoteClient other : List.of(session, stranger, anonymous)) {
            assertThat(refusedWith(() -> other.scenarios.createRun(RemoteProto.CreateRunRequest.newBuilder().setIdempotencyKey("k").setDefinition(d).addRequiredFeatures("scenario.workload-contract.v1").build())))
                    .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNAUTHENTICATED);
            assertThat(refusedWith(() -> other.scenarios.getRun(RemoteProto.GetRunRequest.newBuilder().setRunId("run-x").build())))
                    .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNAUTHENTICATED);
        }
        for (Runnable unknown : List.<Runnable>of(
                () -> getRun("run-x"), () -> signal("run-x"), () -> cancel("run-x"))) {
            assertThat(refusedWith(unknown)).as("an unknown run").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        }
        assertThat(backend.sessions).as("nothing above provisioned a cluster").isEmpty();

        // A host without scenarios is exactly the earlier surface.
        scenariosServed = false;
        startWith(HostLimits.defaults());
        RemoteProto.GetCapabilitiesResponse without = principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance());
        assertThat(without.getSupportedFeaturesList()).noneMatch(feature -> feature.startsWith("scenario."));
        assertThat(without.getLimits().getMaxRunsPerPrincipal()).isZero();
        assertThat(without.getLimits().getMaxConcurrentRuns()).isZero();
        assertThat(without.getLimits().getMaxDefinitionBytes()).isZero();
        assertThat(without.getSupportedFeaturesList()).as("the faults are a separate switch").contains("fault.v1");
        StatusRuntimeException atHost = refusal(() -> principal.host.getCapabilities(
                RemoteProto.GetCapabilitiesRequest.newBuilder().addRequiredFeatures("scenario.v1").build()));
        StatusRuntimeException atCreate = refusal(() -> principal.sessions.createSession(
                RemoteClient.create("k1", SESSION).addRequiredFeatures("scenario.v1").build()));
        assertThat(RemoteClient.kindOf(atHost)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(RemoteClient.detailOf(atHost).getMissingCapabilityIdsList()).containsExactly("scenario.v1");
        assertThat(RemoteClient.kindOf(atCreate)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(backend.sessions).as("a refused create provisioned nothing").isEmpty();
        // The service is not served: a standard UNIMPLEMENTED, which carries no typed detail and is read as unsupported.
        StatusRuntimeException unserved = refusal(() -> createRun("k2", d));
        assertThat(unserved.getStatus().getCode()).isEqualTo(io.grpc.Status.Code.UNIMPLEMENTED);
        assertThat(RemoteClient.detailOf(unserved)).isNull();
        // Every earlier call is served unchanged.
        String id = open("k3").getSessionId();
        assertThat(stateOf(session.sessions.finishSession(RemoteProto.FinishSessionRequest.newBuilder()
                .setSessionId(id).setIdempotencyKey("f").build()))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
    }

    /** The catalogue as one vocabulary: every registered exact revision from the descriptors, each instantiated with its defaults. */
    private List<RemoteProto.CatalogueScenario> defaultInstances(List<String> features) {
        var descriptors = principal.catalogue.listScenarioDescriptors(RemoteProto.ListScenarioDescriptorsRequest.newBuilder()
                .addRequiredFeatures("scenario.workload-contract.v1").build()).getDescriptorsList();
        var instances = new java.util.ArrayList<RemoteProto.CatalogueScenario>();
        for (var descriptor : descriptors) {
            instances.add(principal.catalogue.instantiateScenario(RemoteProto.InstantiateScenarioRequest.newBuilder().setId(descriptor.getId())
                    .setRevision(descriptor.getRevision()).addAllRequiredFeatures(features).build()));
        }
        return instances;
    }

    @Test
    void c252_theCatalogueIsOneVocabularyOfDescriptorsAndInstantiationAndTheTwoSupersededCallsNoLongerExistSoAnOldShapedCallIsNeverAnsweredByAnotherMeaning() {
        for (var gone : List.of("ListScenarios", "DescribeScenario")) {
            var method = io.grpc.MethodDescriptor.<com.google.protobuf.Empty, com.google.protobuf.Empty>newBuilder()
                    .setType(io.grpc.MethodDescriptor.MethodType.UNARY).setFullMethodName("kestrel.remote.v1.Catalogue/" + gone)
                    .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(com.google.protobuf.Empty.getDefaultInstance()))
                    .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(com.google.protobuf.Empty.getDefaultInstance())).build();
            var call = principal.catalogue.getChannel().newCall(method, principal.catalogue.getCallOptions());
            StatusRuntimeException unimplemented = org.junit.jupiter.api.Assertions.assertThrows(StatusRuntimeException.class,
                    () -> io.grpc.stub.ClientCalls.blockingUnaryCall(call, com.google.protobuf.Empty.getDefaultInstance()));
            assertThat(unimplemented.getStatus().getCode()).as(gone).isEqualTo(io.grpc.Status.Code.UNIMPLEMENTED);
        }
        // The feature of the removed calls is no longer offered, and the surviving two are the whole catalogue: the descriptors name every
        // registered exact revision, and instantiating each with its defaults gives the definition the Java catalogue binds.
        var features = principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList();
        assertThat(features).doesNotContain("scenario.catalogue.v1").contains("scenario.catalogue.descriptors.v1", "scenario.catalogue.instantiate.v1");
        var instances = defaultInstances(features);
        assertThat(instances.stream().map(i -> i.getId() + "@" + i.getRevision()).toList())
                .isEqualTo(studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue.descriptors().stream()
                        .map(d -> d.reference().id() + "@" + d.reference().revision()).toList());
        assertThat(backend.sessions).as("discovery provisioned nothing").isEmpty();
    }

    @Test
    void catalogueDiscoveryReturnsAValidatedImmutableDefinitionWithoutProvisioning() {
        var all = principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList();
        var list = defaultInstances(all);
        assertThat(list).isNotEmpty().allSatisfy(s -> assertThat(studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue.contains(s.getId(), s.getRevision())).isTrue());
        // Revisions that are retired are not listed, and refused by exact request: the phase recipes of the first catalogue (#525, S7c) and the revisions whose Passed did not establish a declared client readback (#455).
        for (var retired : List.of(Map.entry("produce.after-apply-response-loss-retry", "1"), Map.entry("produce.after-apply-response-loss-retry", "2"),
                Map.entry("transaction.commit-abort-record-visibility", "1"), Map.entry("produce.after-apply-response-loss-retry", "7"),
                Map.entry("produce.after-apply-response-loss-retry", "8"), Map.entry("transaction.commit-abort-record-visibility", "4"),
                Map.entry("consumer.offset-commit-after-apply-timeout", "2"), Map.entry("consumer.partial-offset-commit", "2"),
                Map.entry("produce.after-apply-response-loss-retry", "9"), Map.entry("produce.held-head-pipeline", "2"))) {
            assertThat(list).noneMatch(s -> s.getId().equals(retired.getKey()) && s.getRevision().equals(retired.getValue()));
            assertThat(refusedWith(() -> principal.catalogue.instantiateScenario(RemoteProto.InstantiateScenarioRequest.newBuilder().addRequiredFeatures("scenario.workload-contract.v1")
                    .setId(retired.getKey()).setRevision(retired.getValue()).build()))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        }
        for (var recipe : list) {
            var validatedRecipe = principal.scenarios.validateScenario(RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(recipe.getDefinition()).addAllRequiredFeatures(all).build());
            assertThat(validatedRecipe.getDefinitionDigest()).isEqualTo(recipe.getDefinitionDigest());
            assertThat(validatedRecipe.getRequiredCapabilityIdsList()).containsExactlyElementsOf(recipe.getRequiredCapabilityIdsList());
        }
        var entry = list.get(0);
        var request = RemoteProto.InstantiateScenarioRequest.newBuilder().addRequiredFeatures("scenario.workload-contract.v1").addAllRequiredFeatures(all).setId(entry.getId()).setRevision(entry.getRevision());
        assertThat(principal.catalogue.instantiateScenario(request.build())).isEqualTo(entry);
        var validated = principal.scenarios.validateScenario(RemoteProto.ValidateScenarioRequest.newBuilder()
                .setDefinition(entry.getDefinition()).addRequiredFeatures("scenario.workload-contract.v1").addAllRequiredFeatures(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList()).build());
        assertThat(entry.getDefinitionDigest()).isEqualTo(validated.getDefinitionDigest());
        assertThat(entry.getRequiredCapabilityIdsList()).containsExactlyElementsOf(validated.getRequiredCapabilityIdsList());
        assertThat(entry.getDefinition().getRevision()).isEqualTo(entry.getRevision());
        assertThat(refusedWith(() -> principal.catalogue.instantiateScenario(request.clone().setRevision("unknown").build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        assertThat(refusedWith(() -> principal.catalogue.instantiateScenario(request.clone().setHostInstanceId("old-instance").build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_HOST_RESTARTED);
        assertThat(refusedWith(() -> principal.catalogue.instantiateScenario(request.clone().addRequiredFeatures("scenario.catalogue.v99").build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(refusedWith(() -> session.catalogue.instantiateScenario(request.build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNAUTHENTICATED);
        assertThat(backend.sessions).isEmpty();
    }

    @Test
    void catalogueDescriptorsAreCompleteUnboundMetadataThatAgreeWithTheJavaCatalogue() {
        var features = principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList();
        assertThat(features).contains("scenario.catalogue.descriptors.v1");
        var listed = principal.catalogue.listScenarioDescriptors(RemoteProto.ListScenarioDescriptorsRequest.newBuilder().addRequiredFeatures("scenario.workload-contract.v1")
                .addRequiredFeatures("scenario.catalogue.descriptors.v1").build());
        var java = studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue.descriptors();
        assertThat(listed.getDescriptorsList()).as("every registered revision, none filtered or truncated").hasSize(java.size());
        for (int i = 0; i < java.size(); i++) {
            var wire = listed.getDescriptors(i);
            var expected = java.get(i);
            assertThat(wire.getId()).isEqualTo(expected.reference().id());
            assertThat(wire.getRevision()).isEqualTo(expected.reference().revision());
            assertThat(wire.getDescription()).isEqualTo(expected.description());
            assertThat(wire.getWorkloadForm().name()).isEqualTo("CATALOGUE_WORKLOAD_FORM_" + expected.workloadForm().name());
            assertThat(wire.getParametersList().stream().map(RemoteProto.ParameterDecl::getName).toList())
                    .isEqualTo(expected.parameters().stream().map(p -> p.name()).toList());
            // The same metadata as the instantiated definition declares, from the single registration.
            var instance = principal.catalogue.instantiateScenario(RemoteProto.InstantiateScenarioRequest.newBuilder().addRequiredFeatures("scenario.workload-contract.v1")
                    .setId(wire.getId()).setRevision(wire.getRevision()).addAllRequiredFeatures(features).build());
            assertThat(instance.getDefinition().getParametersList()).isEqualTo(wire.getParametersList());
            assertThat(principal.catalogue.describeScenarioDescriptor(RemoteProto.DescribeScenarioRequest.newBuilder().addRequiredFeatures("scenario.workload-contract.v1")
                    .setId(wire.getId()).setRevision(wire.getRevision()).build())).isEqualTo(wire);
        }
        var request = RemoteProto.DescribeScenarioRequest.newBuilder().addRequiredFeatures("scenario.workload-contract.v1").setId(java.get(0).reference().id()).setRevision("latest");
        assertThat(refusedWith(() -> principal.catalogue.describeScenarioDescriptor(request.build())))
                .as("an unknown exact revision is not found, never a latest").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        assertThat(refusedWith(() -> principal.catalogue.describeScenarioDescriptor(request.clone().setRevision("").build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        assertThat(refusedWith(() -> principal.catalogue.listScenarioDescriptors(RemoteProto.ListScenarioDescriptorsRequest.newBuilder().addRequiredFeatures("scenario.workload-contract.v1")
                .setHostInstanceId("old-instance").build()))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_HOST_RESTARTED);
        assertThat(refusedWith(() -> principal.catalogue.listScenarioDescriptors(RemoteProto.ListScenarioDescriptorsRequest.newBuilder().addRequiredFeatures("scenario.workload-contract.v1")
                .addRequiredFeatures("scenario.catalogue.descriptors.v99").build()))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(refusedWith(() -> session.catalogue.listScenarioDescriptors(RemoteProto.ListScenarioDescriptorsRequest.getDefaultInstance())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNAUTHENTICATED);
        assertThat(backend.sessions).as("metadata discovery provisioned nothing").isEmpty();
    }

    @Test
    void remoteValidationReportsTheRequirementsJavaInspectionReports() {
        var features = principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList();
        for (var entry : studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue.list()) {
            var inspected = studio.goodlabs.kafka.kestrel.application.service.ScenarioValidation.inspect(entry.definition());
            var wire = principal.catalogue.instantiateScenario(RemoteProto.InstantiateScenarioRequest.newBuilder().addRequiredFeatures("scenario.workload-contract.v1")
                    .setId(entry.id()).setRevision(entry.revision()).addAllRequiredFeatures(features).build());
            var validated = principal.scenarios.validateScenario(RemoteProto.ValidateScenarioRequest.newBuilder()
                    .setDefinition(wire.getDefinition()).addRequiredFeatures("scenario.workload-contract.v1").addAllRequiredFeatures(features).build());
            // Author-stated requirements travel as stated_capability_ids and join the derived ones, so the two agree exactly.
            assertThat(validated.getRequiredCapabilityIdsList()).as(entry.id()).isEqualTo(inspected.union().stream()
                    .map(r -> r.id().value()).sorted().toList());
            assertThat(validated.getVariantsList()).as(entry.id()).hasSameSizeAs(inspected.variants());
        }
    }

    @Test
    void catalogueManifestAgreesWithValidationAndRefusesUndeclaredFeaturesBeforeProvisioning() {
        var features = principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList();
        assertThat(features).contains("scenario.definition-features.v1");
        var listed = defaultInstances(features);
        assertThat(listed).hasSize(studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue.list().size());
        for (var entry : listed) {
            var request = RemoteProto.InstantiateScenarioRequest.newBuilder().setId(entry.getId()).setRevision(entry.getRevision());
            var instance = principal.catalogue.instantiateScenario(request.clone().addAllRequiredFeatures(features).build());
            var validation = RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(instance.getDefinition());
            assertThat(instance.getRequiredFeatureIdsList()).containsExactlyElementsOf(entry.getRequiredFeatureIdsList());
            assertThat(principal.scenarios.validateScenario(validation.clone().addAllRequiredFeatures(features).build()).getRequiredFeatureIdsList())
                    .containsExactlyElementsOf(instance.getRequiredFeatureIdsList());
            if (!entry.getRequiredFeatureIdsList().isEmpty()) {
                var omitted = entry.getRequiredFeatureIds(0);
                var reduced = features.stream().filter(f -> !f.equals(omitted)).toList();
                assertThat(refusedWith(() -> principal.catalogue.instantiateScenario(request.clone().addAllRequiredFeatures(reduced).build())))
                        .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
                var refused = refusal(() -> principal.scenarios.validateScenario(validation.clone().addAllRequiredFeatures(reduced).build()));
                assertThat(RemoteClient.detailOf(refused).getMissingCapabilityIdsList()).containsExactly(omitted);
                assertThat(refusedWith(() -> principal.scenarios.createRun(RemoteProto.CreateRunRequest.newBuilder()
                        .setIdempotencyKey("undeclared-" + entry.getId()).setDefinition(instance.getDefinition())
                        .setTarget(target("scripted")).addAllRequiredFeatures(reduced).build())))
                        .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
            }
        }
        var reduced = features.stream().filter(f -> !f.equals("scenario.actor-workload.v1")).toList();
        for (var entry : listed) {
            if (!entry.getDefinition().getWorkload().hasActorPlan()) continue;
            assertThat(refusedWith(() -> principal.catalogue.instantiateScenario(RemoteProto.InstantiateScenarioRequest.newBuilder().setId(entry.getId())
                    .setRevision(entry.getRevision()).addAllRequiredFeatures(reduced).build())))
                    .as("a typed plan is never instantiated for a client that did not ask for the plan feature: " + entry.getId()).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        }
        assertThat(backend.sessions).isEmpty();
    }

    @Test
    void transactionActorDefinitionsRequireExplicitFeatureNegotiation() {
        var request=RemoteProto.InstantiateScenarioRequest.newBuilder().addRequiredFeatures("scenario.workload-contract.v1").setId("transaction.end-abort-response-loss").setRevision("5")
                .addRequiredFeatures("scenario.actor-workload.v1").addRequiredFeatures("scenario.action-ids.v1").addRequiredFeatures(ACTOR_REPORT_FEATURE).addRequiredFeatures("scenario.client-operation-receipts.v1").addRequiredFeatures("scenario.transaction-receipts.v1").addRequiredFeatures("scenario.actor-read.v1");
        assertThat(refusedWith(()->principal.catalogue.instantiateScenario(request.build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        var entry=principal.catalogue.instantiateScenario(request.addRequiredFeatures("scenario.transaction-actors.v1").build());
        var validate=RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(entry.getDefinition()).addRequiredFeatures("scenario.workload-contract.v1").addRequiredFeatures("scenario.actor-workload.v1").addRequiredFeatures("scenario.action-ids.v1").addRequiredFeatures(ACTOR_REPORT_FEATURE).addRequiredFeatures("scenario.client-operation-receipts.v1").addRequiredFeatures("scenario.transaction-receipts.v1").addRequiredFeatures("scenario.actor-read.v1");
        assertThat(refusedWith(()->principal.scenarios.validateScenario(validate.build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        var result=principal.scenarios.validateScenario(validate.addRequiredFeatures("scenario.transaction-actors.v1").build());
        assertThat(result.getDefinitionDigest()).isEqualTo(entry.getDefinitionDigest());
        assertThat(backend.sessions).isEmpty();
    }

    @Test
    void nativeSubscriptionDefinitionsRequireExplicitFeatureNegotiation() {
        var request=RemoteProto.InstantiateScenarioRequest.newBuilder().addRequiredFeatures("scenario.workload-contract.v1").setId("consumer.subscription-all-partitions").setRevision("3")
                .addRequiredFeatures("scenario.action-answers.v1").addRequiredFeatures("scenario.actor-workload.v1").addRequiredFeatures("scenario.action-ids.v1").addRequiredFeatures(ACTOR_REPORT_FEATURE).addRequiredFeatures("scenario.client-operation-receipts.v1").addRequiredFeatures("scenario.direct-consumer.v1").addRequiredFeatures("scenario.protocol-actors.v1")
                .addRequiredFeatures("scenario.assert.count-window.v1");
        assertThat(refusedWith(()->principal.catalogue.instantiateScenario(request.build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        var entry=principal.catalogue.instantiateScenario(request.addRequiredFeatures("scenario.native-consumer.v1").build());
        var validate=RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(entry.getDefinition()).addRequiredFeatures("scenario.action-answers.v1").addRequiredFeatures("scenario.workload-contract.v1").addRequiredFeatures("scenario.actor-workload.v1").addRequiredFeatures("scenario.action-ids.v1").addRequiredFeatures(ACTOR_REPORT_FEATURE).addRequiredFeatures("scenario.client-operation-receipts.v1")
                .addRequiredFeatures("scenario.direct-consumer.v1").addRequiredFeatures("scenario.protocol-actors.v1").addRequiredFeatures("scenario.assert.count-window.v1");
        assertThat(refusedWith(()->principal.scenarios.validateScenario(validate.build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        var result=principal.scenarios.validateScenario(validate.addRequiredFeatures("scenario.native-consumer.v1").build());
        assertThat(result.getDefinitionDigest()).isEqualTo(entry.getDefinitionDigest());
        assertThat(backend.sessions).isEmpty();
    }

    @Test
    void nativeProducerDefinitionsRequireExplicitFeatureNegotiation() {
        var request=RemoteProto.InstantiateScenarioRequest.newBuilder().addRequiredFeatures("scenario.workload-contract.v1").setId("produce.delivery-timeout-outage").setRevision("4")
                .addRequiredFeatures("scenario.actor-workload.v1").addRequiredFeatures("scenario.action-ids.v1").addRequiredFeatures(ACTOR_REPORT_FEATURE).addRequiredFeatures("scenario.producer-outcomes.v1").addRequiredFeatures("scenario.actor-read.v1").addRequiredFeatures("scenario.action-answers.v1");
        assertThat(refusedWith(()->principal.catalogue.instantiateScenario(request.build()))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        var entry=principal.catalogue.instantiateScenario(request.addRequiredFeatures("scenario.native-producer.v1").build());
        var validate=RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(entry.getDefinition()).addRequiredFeatures("scenario.workload-contract.v1")
                .addRequiredFeatures("scenario.actor-workload.v1").addRequiredFeatures("scenario.action-ids.v1").addRequiredFeatures(ACTOR_REPORT_FEATURE).addRequiredFeatures("scenario.producer-outcomes.v1").addRequiredFeatures("scenario.actor-read.v1").addRequiredFeatures("scenario.action-answers.v1");
        assertThat(refusedWith(()->principal.scenarios.validateScenario(validate.build()))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(principal.scenarios.validateScenario(validate.addRequiredFeatures("scenario.native-producer.v1").build()).getDefinitionDigest()).isEqualTo(entry.getDefinitionDigest());
        assertThat(backend.sessions).isEmpty();
    }

    // The host runs a scripted backend; the client completion report remains a claim, independent of observed Produce.
    private static final String ACTOR_REPORT_FEATURE = "scenario.actor-report.v1";

    private static RemoteProto.CreateRunRequest.Builder actorRun(String key, boolean intervene) {
        var actor=RemoteProto.WorkloadActor.newBuilder().setId("writer")
                .setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_PRODUCER).setMaxInflight(1);
        var workload=RemoteProto.ActorWorkload.newBuilder().setTopic("t").addActors(actor)
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setOpen(RemoteProto.ActorRef.newBuilder().setActor("writer")));
        var d=definition("retained-actor-report").addSteps(startWorkloadStep());
        var binding=RemoteProto.ActorBinding.newBuilder().setClientProfile("scripted-native");
        if(intervene) {
            workload.addActions(RemoteProto.ActorAction.newBuilder().setId("#2").setCheckpoint(RemoteProto.AwaitWorkloadCheckpointStep.newBuilder().setName("cut")))
                    .addInterventionCheckpoints("cut");
            d.addSteps(checkpointStep("cut")).addSteps(resumeStep("cut"));
            binding.addInterventions(RemoteProto.InterventionBinding.newBuilder().setCheckpoint("cut")
                    .setMode(RemoteProto.InterventionMode.INTERVENTION_MODE_EXTERNAL).setActionId("restart-proxy"));
        }
        workload.addActions(RemoteProto.ActorAction.newBuilder().setId("#" + (workload.getActionsCount() + 1)).setClose(RemoteProto.ActorRef.newBuilder().setActor("writer")));
        d.addSteps(awaitWorkloadStep()).setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(workload));
        var request=RemoteProto.CreateRunRequest.newBuilder().setIdempotencyKey(key).setDefinition(d).addRequiredFeatures("scenario.workload-contract.v1").setTarget(target("scripted"))
                .addRequiredFeatures("scenario.actor-workload.v1").addRequiredFeatures("scenario.action-ids.v1").addRequiredFeatures(ACTOR_REPORT_FEATURE).setActorBinding(binding);
        if(intervene) request.addRequiredFeatures("scenario.external-intervention.v1");
        return request;
    }

    private static RemoteProto.ActorCompletionReport clientReport(boolean intervene) {
        var report=RemoteProto.ActorCompletionReport.newBuilder().addCompleted(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).addCompleted(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#2"))
                .addActors(RemoteProto.ActorObservation.newBuilder().setActor("writer"));
        if(intervene) report.addCompleted(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#3"));
        return report.build();
    }

    private RemoteProto.Run reportActorCompletion(String run,RemoteProto.ActorCompletionReport report) {
        return signalRun(signalOf(run).addRequiredFeatures(ACTOR_REPORT_FEATURE)
                .setActorCompletion(RemoteProto.ActorCompletion.newBuilder().setReport(report))).getRun();
    }

    @Test void actorBindingAdmissionAndRetentionAreImmutableAndBackwardCompatible() {
        var request=actorRun("bound",false);
        assertThat(refusedWith(()->principal.scenarios.createRun(request.clone().clearActorBinding().build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(()->principal.scenarios.createRun(request.clone().clearRequiredFeatures().addRequiredFeatures("scenario.workload-contract.v1").addRequiredFeatures("scenario.actor-workload.v1").addRequiredFeatures("scenario.action-ids.v1").build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(refusedWith(()->principal.scenarios.createRun(request.clone().setActorBinding(request.getActorBinding().toBuilder().setClientProfile("invalid profile")).build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(backend.sessions).isEmpty();
        String id=runIdOf(principal.scenarios.createRun(request.build()));
        assertThat(runIdOf(principal.scenarios.createRun(request.build()))).isEqualTo(id);
        assertThat(refusedWith(()->principal.scenarios.createRun(request.clone().setActorBinding(request.getActorBinding().toBuilder().setClientProfile("other")).build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
        awaitPublished(id); backend.last().request();
        var report=clientReport(false);
        assertThat(refusedWith(()->signal(id))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(()->reportActorCompletion(id,report.toBuilder().clearCompleted().build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        var unknown=UnknownFieldSet.newBuilder().addField(999,UnknownFieldSet.Field.newBuilder().addVarint(1).build()).build();
        assertThat(refusedWith(()->reportActorCompletion(id,report.toBuilder().setActors(0,report.getActors(0).toBuilder().setUnknownFields(unknown)).build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        reportActorCompletion(id,report);
        var done=awaitTerminal(id);
        assertThat(RUNS.isRunPass(done)).as(done.toString()).isTrue();
        assertThat(done.getActorReport()).isEqualTo(report);
        assertThat(done.getActorBinding()).isEqualTo(request.getActorBinding());
        assertThat(done.getBindingDigest()).isNotBlank();
        assertThat(reportActorCompletion(id,report)).isEqualTo(done);
        var changed=report.toBuilder().setActors(0,report.getActors(0).toBuilder().addValues("different")).build();
        assertThat(refusedWith(()->reportActorCompletion(id,changed))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_ALREADY_EXISTS);
        assertThat(getRun(id)).isEqualTo(done);
        assertThat(export(id).getActorReport()).isEqualTo(report);
        assertThat(export(id).getActorBinding()).isEqualTo(done.getActorBinding());
        assertThat(export(id).getBindingDigest()).isEqualTo(done.getBindingDigest());
        assertThat(export(id)).isEqualTo(export(id));
        String old=runIdOf(principal.scenarios.createRun(actorRun("old-client",false).clearActorBinding().clearRequiredFeatures().addRequiredFeatures("scenario.workload-contract.v1").addRequiredFeatures("scenario.actor-workload.v1").addRequiredFeatures("scenario.action-ids.v1").build()));
        awaitPublished(old); backend.last().request();
        assertThat(refusedWith(()->reportActorCompletion(old,report))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        signal(old);
        var legacy=awaitTerminal(old);
        assertThat(RUNS.isRunPass(legacy)).isTrue();
        assertThat(legacy.hasActorReport()).isFalse();
    }

    @Test void boundInterventionReceiptsAndCancelledReportsCannotChangeRetainedEvidence() {
        var request=actorRun("intervene",true);
        var slot=request.getActorBinding().getInterventions(0);
        assertThat(refusedWith(()->principal.scenarios.createRun(request.clone().setActorBinding(request.getActorBinding().toBuilder().clearInterventions()).build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(backend.sessions).isEmpty();
        String id=runIdOf(principal.scenarios.createRun(request.build()));
        awaitPublished(id); backend.last().request();
        var arrival=signalOf(id).addRequiredFeatures(ACTOR_REPORT_FEATURE);
        var bare=RemoteProto.CheckpointArrival.newBuilder().setName("cut");
        assertThat(refusedWith(()->principal.scenarios.signalRun(arrival.clone().setCheckpointArrival(bare).build()))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        var receipt=RemoteProto.InterventionReceipt.newBuilder().setBinding(slot).build();
        assertThat(refusedWith(()->principal.scenarios.signalRun(arrival.clone().setCheckpointArrival(bare.clone().setReceipt(receipt.toBuilder().setBinding(slot.toBuilder().setActionId("other")))).build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        var admitted=principal.scenarios.signalRun(arrival.clone().setCheckpointArrival(bare.clone().setReceipt(receipt)).build());
        assertThat(admitted.getDisposition()).isEqualTo(RemoteProto.SignalDisposition.SIGNAL_DISPOSITION_ADMITTED);
        awaitRun(id,r->r.getResumedWorkloadCheckpointsList().contains("cut"));
        principal.scenarios.signalRun(arrival.clone().setCheckpointArrival(bare.clone().setReceipt(receipt)).build());
        reportActorCompletion(id,clientReport(true));
        var done=awaitTerminal(id);
        assertThat(RUNS.isRunPass(done)).isTrue();
        assertThat(done.getInterventionReceiptsList()).containsExactly(receipt);
        assertThat(export(id).getInterventionReceiptsList()).containsExactly(receipt);
        String cancelled=runIdOf(principal.scenarios.createRun(actorRun("cancel-actor",false).build()));
        awaitPublished(cancelled); cancel(cancelled); var terminal=awaitTerminal(cancelled);
        assertThat(terminal.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_CANCELLED);
        assertThat(refusedWith(()->reportActorCompletion(cancelled,clientReport(false)))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(getRun(cancelled)).isEqualTo(terminal);
        assertThat(export(cancelled).hasActorReport()).isFalse();
    }

    @Test
    void catalogueInstantiationBindsTopologyAndWorkloadAndRejectsBadArguments() {
        var request = RemoteProto.InstantiateScenarioRequest.newBuilder().addRequiredFeatures("scenario.workload-contract.v1")
                .setId("produce.after-apply-response-loss-retry").setRevision("11")
                .addAllRequiredFeatures(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList()).addRequiredFeatures("scenario.catalogue.instantiate.v1").putArguments("topic", "orders").putArguments("prefix", "x-");
        var entry = principal.catalogue.instantiateScenario(request.build());
        assertThat(entry.getDefinition().getWorkload().getActorPlan().getTopic()).isEqualTo("orders");
        assertThat(entry.getDefinition().getWorkload().getActorPlan().getActionsList().stream().filter(a -> a.hasProduce()).toList().get(1).getProduce().getRecords(0).getValue()).isEqualTo("x-ambiguous");
        assertThat(entry.getDefinition().getCluster().getTopics(0).getName()).isEqualTo("orders");
        var validation = principal.scenarios.validateScenario(RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(entry.getDefinition()).addRequiredFeatures("scenario.workload-contract.v1").addAllRequiredFeatures(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList()).build());
        assertThat(validation.getDefinitionDigest()).isEqualTo(entry.getDefinitionDigest());
        assertThat(refusedWith(() -> principal.catalogue.instantiateScenario(request.clone().putArguments("topic", "bad topic").build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> principal.catalogue.instantiateScenario(request.clone().putArguments("unknown", "x").build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> session.catalogue.instantiateScenario(request.build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNAUTHENTICATED);
        assertThat(backend.sessions).isEmpty();
    }

    @Test
    void topologyCatalogueMapsMutationsAndTheScopedOracleWithoutProvisioning() {
        for (var spec : List.of(Map.entry("produce.leader-move-retry", "5"),
                Map.entry("consumer.offset-commit-after-apply-timeout", "10"))) {
            var request = RemoteProto.InstantiateScenarioRequest.newBuilder().addRequiredFeatures("scenario.workload-contract.v1").setId(spec.getKey()).setRevision(spec.getValue())
                    .addAllRequiredFeatures(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList()).addRequiredFeatures("scenario.assert.topology-recovery.v1").putArguments("topic", "moving-topic");
            var entry = principal.catalogue.instantiateScenario(request.build());
            var definition = entry.getDefinition();
            assertThat(definition.getCluster().getBrokers()).isEqualTo(2);
            var assertion = definition.getAssertionsList().stream().filter(RemoteProto.ScenarioAssertion::hasTopologyRecovery)
                    .findFirst().orElseThrow();
            var recovery = assertion.getTopologyRecovery();
            assertThat(recovery.getPartition().getTopic()).isEqualTo("moving-topic");
            assertThat(recovery.hasGroup()).isEqualTo(spec.getKey().startsWith("consumer."));
            var validation = principal.scenarios.validateScenario(RemoteProto.ValidateScenarioRequest.newBuilder()
                    .setDefinition(definition).addRequiredFeatures("scenario.workload-contract.v1").addAllRequiredFeatures(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList()).build());
            assertThat(validation.getDefinitionDigest()).isEqualTo(entry.getDefinitionDigest());
            assertThat(validation.getRequiredCapabilityIdsList()).contains("state.read.topology", "state.guarantee.at-least-frontier");
            var broken = assertion.toBuilder().setTopologyRecovery(recovery.toBuilder().setAfterWitness(recovery.getBeforeWitness()));
            var invalid = definition.toBuilder().setAssertions(definition.getAssertionsList().indexOf(assertion), broken);
            assertThat(refusedWith(() -> principal.scenarios.validateScenario(RemoteProto.ValidateScenarioRequest.newBuilder()
                    .setDefinition(invalid).addRequiredFeatures("scenario.workload-contract.v1").addAllRequiredFeatures(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList()).build()))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        }
        assertThat(backend.sessions).isEmpty();
    }

    @Test
    void aCatalogueTypedPlanDeclaresPhysicalReadbackAndNullKeyPresence() {
        var request = RemoteProto.InstantiateScenarioRequest.newBuilder().addRequiredFeatures("scenario.workload-contract.v1")
                .setId("produce.after-apply-response-loss-retry").setRevision("11")
                .addAllRequiredFeatures(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList()).putArguments("topic", "migration-topic");
        var entry = principal.catalogue.instantiateScenario(request.build());
        assertThat(entry.getDefinition().getCluster().getBrokers()).isEqualTo(2);
        var actions = entry.getDefinition().getWorkload().getActorPlan().getActionsList();
        var produce = actions.stream().filter(a -> a.hasProduce()).toList().get(1).getProduce();
        assertThat(produce.getRecords(0).hasKey()).isFalse();
        var readback = actions.stream().filter(a -> a.hasReadback()).toList().get(0).getReadback();
        assertThat(readback.getIsolation()).isEqualTo(RemoteProto.ReadIsolation.READ_ISOLATION_READ_UNCOMMITTED);
        // the readback asks for two records of partition 0 and holds none of what they must be (the definition's read assertion states it)
        assertThat(readback.getExtentCount()).isEqualTo(1);
        assertThat(readback.getExtent(0).getPartition()).isZero();
        assertThat(readback.getExtent(0).getRecords()).isEqualTo(2);
        var features = principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList();
        var validated = principal.scenarios.validateScenario(RemoteProto.ValidateScenarioRequest.newBuilder()
                .setDefinition(entry.getDefinition()).addAllRequiredFeatures(features).build());
        assertThat(validated.getDefinitionDigest()).isEqualTo(entry.getDefinitionDigest());
        assertThat(backend.sessions).isEmpty();
    }

    /** A declared multi-partition offset request is a verdict-bearing obligation: any authored definition that declares it must carry the assertion that judges it. */
    @Test
    void aDefinitionThatDeclaresAPartitionedOffsetRequestMustJudgeItAndStateItsAnswers() {
        var features = principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList();
        var entry = principal.catalogue.instantiateScenario(RemoteProto.InstantiateScenarioRequest.newBuilder().addRequiredFeatures("scenario.workload-contract.v1")
                .setId("consumer.partial-offset-commit").setRevision("4").addAllRequiredFeatures(features).build());
        var definition = entry.getDefinition();
        assertThat(validate(definition, features).getDefinitionDigest()).isEqualTo(entry.getDefinitionDigest());
        assertThat(entry.getRequiredFeatureIdsList()).contains("scenario.partitioned-offsets.v1");

        // omitted: no assertion judges the request
        var omitted = definition.toBuilder().clearAssertions();
        definition.getAssertionsList().stream().filter(a -> !a.hasPartitionedOffset()).forEach(omitted::addAssertions);
        assertThat(refusedWith(() -> validate(omitted.build(), features))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);

        // one of the two requests judged
        var half = definition.toBuilder().clearAssertions();
        boolean skipped = false;
        for (var a : definition.getAssertionsList()) {
            if (a.hasPartitionedOffset() && !skipped) { skipped = true; continue; }
            half.addAssertions(a);
        }
        assertThat(refusedWith(() -> validate(half.build(), features))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);

        // an assertion that states other answers than the request declares
        var mismatched = definition.toBuilder();
        for (int i = 0; i < mismatched.getAssertionsCount(); i++) {
            var a = mismatched.getAssertions(i);
            if (!a.hasPartitionedOffset()) continue;
            var changed = a.getPartitionedOffset().toBuilder();
            changed.setExpected(0, changed.getExpected(0).toBuilder().setOffset(999));
            mismatched.setAssertions(i, a.toBuilder().setPartitionedOffset(changed));
            break;
        }
        assertThat(refusedWith(() -> validate(mismatched.build(), features))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(backend.sessions).isEmpty();
    }

    @Test
    void optedInRunEvidenceIsTerminalReadOnlyAndReplaysTheJudgedTrace() {
        var definition = definition("retained-evidence").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build();
        var creation = RemoteProto.CreateRunRequest.newBuilder().setIdempotencyKey("retain").setDefinition(definition).addRequiredFeatures("scenario.workload-contract.v1")
                .setTarget(target("scripted")).setEvidencePolicy(RemoteProto.RunEvidencePolicy.RUN_EVIDENCE_POLICY_RETAIN_TERMINAL);
        String id = runIdOf(principal.scenarios.createRun(creation.build()));
        var request = RemoteProto.ReadRunEvidenceRequest.newBuilder().setRunId(id).addRequiredFeatures("scenario.evidence.v1");
        awaitPublished(id);
        assertThat(refusedWith(() -> principal.scenarios.readRunEvidence(request.build()))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_BUSY);
        assertThat(refusedWith(() -> principal.scenarios.createRun(creation.clone().clearEvidencePolicy().build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
        backend.last().request();
        signal(id);
        var done = awaitTerminal(id);
        var page = principal.scenarios.readRunEvidence(request.build());
        assertThat(page.getStatus()).isEqualTo(RemoteProto.RunEvidenceStatus.RUN_EVIDENCE_STATUS_COMPLETE);
        assertThat(page.getOutcome()).isEqualTo(done.getOutcome());
        assertThat(page.getReference()).isEqualTo(done.getEvidence());
        assertThat(page.getProvenance()).isEqualTo(done.getProvenance());
        assertThat(page.getItemsCount()).isGreaterThan(0);
        assertThat(page.getItemsList()).allMatch(RemoteProto.RunEvidenceItem::hasObservation);
        assertThat(page.getEnd()).isTrue();
        assertThat(principal.scenarios.readRunEvidence(request.build())).isEqualTo(page);
        assertThat(refusedWith(() -> principal.scenarios.readRunEvidence(request.clone().setSnapshotId("wrong").build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> session.scenarios.readRunEvidence(request.build()))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNAUTHENTICATED);
    }

    /** Not a catalogue row: the steps of a definition reach the engine, and the fault assertion judges the complete trace. */
    @Test
    void aRunThatArmsAFaultJudgesTheFaultAppliedAssertionOnTheCompleteTraceAndNeverPassesAWrongCount() {
        backend.faultsAdvertised = true;
        for (int exactly : new int[] {1, 2}) {
            RemoteProto.ScenarioDefinition d = definition("fault-" + exactly)
                    .addSteps(RemoteProto.ScenarioStep.newBuilder().setArm(RemoteProto.ArmStep.newBuilder().setRule(returnsError("r1"))))
                    .addAssertions(RemoteProto.ScenarioAssertion.newBuilder()
                            .setFaultApplied(RemoteProto.FaultAppliedAssertion.newBuilder().setRuleId("r1").setExactly(exactly))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep())
                    .build();
            String runId = runIdOf(createRun("k" + exactly, d));
            awaitPublished(runId);
            // The rule the run armed is the one the backend holds, and the workload's Produce meets it.
            assertThat(backend.last().armedRules()).extracting(studio.goodlabs.kafka.kestrel.domain.fault.RuleId::value).containsExactly("r1");
            backend.last().matchedAndApplied("r1", studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_APPLY, "return-error");
            signal(runId);
            RemoteProto.Run done = awaitTerminal(runId);

            assertThat(done.getOutcome().getAssertionsList()).extracting(RemoteProto.AssertionOutcome::getName)
                    .containsExactly("request-observed:api-0>=1", "fault-applied:r1=" + exactly);
            if (exactly == 1) {
                assertThat(RUNS.isRunPass(done)).as(done.toString()).isTrue();
            } else {
                assertThat(done.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED);
                assertThat(RUNS.isRunPass(done)).isFalse();
            }
            assertThat(backend.last().armedRules()).as("the run restored what it armed").isEmpty();
        }
    }

    // ---- C124 .. C131: the execution target and the reconciliation of a run creation (#205) -----------------------------

    private RemoteProto.Operation getRunCreation(String key) {
        return principal.operations.get(RemoteProto.GetOperationRequest.newBuilder()
                .setRunCreationScope(com.google.protobuf.Empty.getDefaultInstance()).setIdempotencyKey(key).build());
    }

    private RemoteProto.ScenarioDefinition armingDefinition(String name) {
        return definition(name)
                .addSteps(RemoteProto.ScenarioStep.newBuilder().setArm(RemoteProto.ArmStep.newBuilder().setRule(returnsError("r1")))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep())
                .build();
    }

    @Test
    void c124_aDefinitionIsValidatedWithNoBackendAndItsDigestIsTheSameOnEveryBackendAndForEveryTarget() {
        RemoteProto.ScenarioDefinition d = definition("c124").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build();

        RemoteProto.ValidateScenarioResponse validated = principal.scenarios.validateScenario(validating(d));

        assertThat(validated.getDefinitionDigest()).startsWith("sha-256:");
        assertThat(backend.sessions).as("validating provisioned nothing").isEmpty();
        assertThat(capable.sessions).isEmpty();
        RemoteProto.ExecutionTarget protectedTarget = target("scripted").putBackendOptions("ok", "1")
                .setEndpoints(RemoteProto.EndpointSpec.newBuilder().setBindHost("127.0.0.1").setBasePort(19092))
                .setSecurity(secured(PASSWORD_SECRET)).build();
        Map<String, RemoteProto.ExecutionTarget> targets = new java.util.LinkedHashMap<>();
        targets.put("k1", target("scripted").build());
        targets.put("k2", target("scripted-capable").build());
        targets.put("k3", protectedTarget);
        for (Map.Entry<String, RemoteProto.ExecutionTarget> entry : targets.entrySet()) {
            String runId = runIdOf(createRun(entry.getKey(), d, entry.getValue()));
            RemoteProto.Run run = getRun(runId);
            assertThat(run.getProvenance().getDigest()).as("the digest of " + entry.getKey()).isEqualTo(validated.getDefinitionDigest());
            assertThat(run.getExecution().getBackend()).isEqualTo(entry.getValue().getBackend());
            assertThat(run.getExecution().hasImplementationVersion()).as("a version nobody reported is not invented").isFalse();
            cancel(runId);
        }
        assertThat(principal.scenarios.validateScenario(validating(d.toBuilder().setName("another").build())).getDefinitionDigest())
                .as("a difference of meaning is a different digest").isNotEqualTo(validated.getDefinitionDigest());
    }

    @Test
    void theDigestOfEveryListedCatalogueRecipeIsTheOneTheJavaEngineComputes() {
        var list = defaultInstances(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList());
        assertThat(list).isNotEmpty();
        for (var recipe : list) {
            var entry = studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue.instantiate(recipe.getId(), recipe.getRevision(), Map.of());
            assertThat(studio.goodlabs.kafka.kestrel.definition.DefinitionDigest.of(entry))
                    .as(recipe.getId() + "@" + recipe.getRevision()).hasValue(recipe.getDefinitionDigest());
        }
    }

    @Test
    void provenanceNamesTheImplementationVersionTheBackendReportsOnceTheRunHasCreatedItAndNeverInventsOne() {
        RemoteProto.ScenarioDefinition d = definition("provenance-version").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build();
        capable.implementationVersion = java.util.Optional.of("scripted-9.9");

        String reported = runIdOf(createRun("v1", d, target("scripted-capable").build()));
        assertThat(awaitPublished(reported).getExecution().getImplementationVersion()).isEqualTo("scripted-9.9");
        assertThat(getRun(reported).getExecution().hasImplementationVersion()).isTrue();
        cancel(reported);

        String unknown = runIdOf(createRun("v2", d, target("scripted").build()));
        assertThat(awaitPublished(unknown).getExecution().hasImplementationVersion()).as("a backend that does not know its version").isFalse();
        cancel(unknown);
    }

    @Test
    void c125_theSameDefinitionRunsOnABackendThatCanAndIsUnsupportedOnOneThatCannotAndRunsUnmodifiedOnceTheBackendAdvertisesAndImplementsIt() {
        RemoteProto.ScenarioDefinition d = armingDefinition("c125");
        capable.faultsAdvertised = true;

        RemoteProto.Run lacking = awaitTerminal(runIdOf(createRun("k1", d, target("scripted").build())));
        assertThat(lacking.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSUPPORTED);
        assertThat(lacking.getOutcome().getMissingCapabilityIdsList()).contains("fault.arming");
        // Given a terminal unsupported run, awaiting publication must diagnose that outcome, not time out.
        assertThatThrownBy(() -> awaitPublished(lacking.getRunId())).isInstanceOf(AssertionError.class)
                .hasMessageContaining("became terminal before reaching the awaited state")
                .hasMessageContaining("RUN_OUTCOME_KIND_UNSUPPORTED");
        assertThat(backend.sessions).as("refused at preflight, never provisioned").isEmpty();

        String capableRun = runIdOf(createRun("k2", d, target("scripted-capable").build()));
        assertThat(awaitPublished(capableRun).getBootstrapServersCount()).isPositive();
        cancel(capableRun);

        backend.faultsAdvertised = true;
        String upgraded = runIdOf(createRun("k3", d, target("scripted").build()));
        assertThat(awaitPublished(upgraded).getProvenance().getDigest())
                .as("the same definition, unmodified").isEqualTo(getRun(capableRun).getProvenance().getDigest());
        cancel(upgraded);
    }

    @Test
    void c126_theRunCreationIdentityIsTheDefinitionAndTheTargetTogetherAChangedTargetUnderTheSameKeyIsRefusedAndAnEquivalentRetryReturnsTheOperation() {
        RemoteProto.ScenarioDefinition d = definition("c126").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build();
        RemoteProto.ExecutionTarget one = target("scripted").putBackendOptions("ok", "1").build();
        RemoteProto.Operation first = createRun("k1", d, one);

        assertThat(createRun("k1", d, target("scripted").putBackendOptions("ok", "1").build())).as("an equivalent retry").isEqualTo(first);
        Map<String, RemoteProto.ExecutionTarget> changed = new java.util.LinkedHashMap<>();
        changed.put("the backend", target("scripted-capable").putBackendOptions("ok", "1").build());
        changed.put("an option", target("scripted").putBackendOptions("ok", "2").build());
        changed.put("the endpoints", one.toBuilder().setEndpoints(RemoteProto.EndpointSpec.newBuilder().setBasePort(19092)).build());
        changed.put("a security password", one.toBuilder().setSecurity(secured(PASSWORD_SECRET)).build());
        for (Map.Entry<String, RemoteProto.ExecutionTarget> entry : changed.entrySet()) {
            StatusRuntimeException refused = refusal(() -> createRun("k1", d, entry.getValue()));
            assertThat(RemoteClient.kindOf(refused)).as(entry.getKey())
                    .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
            assertThat(String.valueOf(refused.getMessage()) + RemoteClient.detailOf(refused)).doesNotContain(PASSWORD_SECRET);
        }
        // Two secrets that differ only in the secret are two requests; the same secret is the same request.
        RemoteProto.Operation withSecret = createRun("k2", d, one.toBuilder().setSecurity(secured(PASSWORD_SECRET)).build());
        assertThat(createRun("k2", d, one.toBuilder().setSecurity(secured(PASSWORD_SECRET)).build())).isEqualTo(withSecret);
        assertThat(refusedWith(() -> createRun("k2", d, one.toBuilder().setSecurity(secured("another-" + PASSWORD_SECRET)).build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
        assertThat(getRunCreation("k1")).isEqualTo(first);
        // The identity is of the EFFECTIVE target: omitted endpoints, an empty message and the explicit defaults are one request;
        // an effective difference (a bind host that is not loopback, an advertised host) is another.
        RemoteProto.Operation defaults = createRun("k3", d, target("scripted").build());
        RemoteProto.EndpointSpec.Builder explicit = RemoteProto.EndpointSpec.newBuilder();
        assertThat(createRun("k3", d, target("scripted").setEndpoints(explicit).build())).as("an empty endpoints message").isEqualTo(defaults);
        assertThat(createRun("k3", d, target("scripted").setEndpoints(explicit.setBindHost("127.0.0.1")).build()))
                .as("the explicit default bind host").isEqualTo(defaults);
        assertThat(createRun("k3", d, target("scripted").setEndpoints(explicit.setAdvertisedHost("127.0.0.1")).build()))
                .as("the explicit default advertised host").isEqualTo(defaults);
        assertThat(createRun("k3", d, target("scripted").setSecurity(RemoteProto.SecuritySpec.getDefaultInstance()).build()))
                .as("an empty security message").isEqualTo(defaults);
        assertThat(refusedWith(() -> createRun("k3", d, target("scripted").setEndpoints(explicit.setAdvertisedHost("localhost")).build())))
                .as("a different effective advertised host").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
        assertThat(refusedWith(() -> createRun("k3", d, target("scripted").setEndpoints(
                RemoteProto.EndpointSpec.newBuilder().setBindHost("0.0.0.0")).build())))
                .as("a different effective bind host").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
    }

    @Test
    void c127_anInvalidTargetIsRefusedBeforeAnyRunRecordOrBackendSessionAndSpendsNothingOfTheCap() throws IOException {
        startWithRunLimits(RunLimits.defaults().withMaxRunsPerPrincipal(1));
        RemoteProto.ScenarioDefinition d = definition("c127").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build();
        Map<String, RemoteProto.CreateRunRequest> invalid = new java.util.LinkedHashMap<>();
        RemoteProto.CreateRunRequest.Builder base = RemoteProto.CreateRunRequest.newBuilder().setDefinition(d).addRequiredFeatures("scenario.workload-contract.v1");
        invalid.put("no target", base.clone().setIdempotencyKey("a").build());
        invalid.put("no backend", base.clone().setIdempotencyKey("b").setTarget(RemoteProto.ExecutionTarget.getDefaultInstance()).build());
        invalid.put("an unknown backend", base.clone().setIdempotencyKey("c").setTarget(target("nope")).build());
        invalid.put("an invalid security", base.clone().setIdempotencyKey("d").setTarget(target("scripted")
                .setSecurity(RemoteProto.SecuritySpec.newBuilder().setSasl(RemoteProto.SaslSpec.getDefaultInstance()))).build());
        for (Map.Entry<String, RemoteProto.CreateRunRequest> entry : invalid.entrySet()) {
            assertThat(refusedWith(() -> principal.scenarios.createRun(entry.getValue()))).as(entry.getKey())
                    .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
            assertThat(refusedWith(() -> getRunCreation(entry.getValue().getIdempotencyKey()))).as("no record: " + entry.getKey())
                    .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        }
        // A target valid alone but not with the definition's cluster: two brokers from base port 65535 leave the port range.
        RemoteProto.ScenarioDefinition two = d.toBuilder().setCluster(d.getCluster().toBuilder().setBrokers(2)).build();
        RemoteProto.CreateRunRequest overflow = base.clone().setDefinition(two).setIdempotencyKey("e").setTarget(target("scripted")
                .setEndpoints(RemoteProto.EndpointSpec.newBuilder().setBasePort(65535))).build();
        assertThat(refusedWith(() -> principal.scenarios.createRun(overflow))).as("a port range overflowing with the broker count")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> getRunCreation("e"))).as("no record: the combination").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        assertThat(backend.sessions).isEmpty();
        assertThat(capable.sessions).isEmpty();
        runIdOf(createRun("valid", d));
    }

    @Test
    void c128_theSecurityOfATargetReachesTheBackendAndIsNeverReturnedInARunAnOperationAnErrorOrTheExport() {
        backend.securityAdvertised = true;
        RemoteProto.ScenarioDefinition d = definition("c128").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build();
        RemoteProto.ExecutionTarget protectedTarget = target("scripted").setSecurity(secured(PASSWORD_SECRET)).build();

        RemoteProto.Operation created = createRun("k1", d, protectedTarget);
        String runId = runIdOf(created);
        RemoteProto.Run running = awaitPublished(runId);
        assertThat(backend.specifications).hasSize(1);
        var received = backend.specifications.get(0).security();
        assertThat(received.tls()).isPresent();
        assertThat(received.sasl().get().users()).extracting(u -> u.name()).containsExactly("alice", "root");
        backend.last().request();
        signal(runId);
        RemoteProto.Run done = awaitTerminal(runId);
        StringBuilder everything = new StringBuilder().append(created).append(getRunCreation("k1")).append(running).append(done)
                .append(getRun(runId)).append(new String(export(runId).getDocument().toByteArray(), java.nio.charset.StandardCharsets.UTF_8));
        StatusRuntimeException reused = refusal(() -> createRun("k1", d, target("scripted").setSecurity(secured("another-" + PASSWORD_SECRET)).build()));
        everything.append(reused.getMessage()).append(RemoteClient.detailOf(reused));
        assertThat(everything.toString()).doesNotContain(PASSWORD_SECRET).doesNotContain(PRIVATE_KEY_SECRET).doesNotContain("alice")
                .doesNotContain("another-" + PASSWORD_SECRET);
        assertThat(done.getProvenance().getDigest()).as("the digest is the definition alone")
                .isEqualTo(principal.scenarios.validateScenario(validating(d)).getDefinitionDigest());
    }

    @Test
    void c129_aRunCreationLostAcknowledgmentIsReconciledByItsKeyWithTheRetainedOperationAndNeverCreatesOrReruns() {
        RemoteProto.ScenarioDefinition d = definition("c129").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build();
        RemoteProto.Operation created = createRun("k1", d);
        String runId = runIdOf(created);
        awaitPublished(runId);

        RemoteProto.Operation reconciled = getRunCreation("k1");
        assertThat(reconciled).as("the exact retained operation").isEqualTo(created);
        assertThat(createRun("k1", d)).as("the retry is the same operation").isEqualTo(created);
        assertThat(refusedWith(() -> createRun("k1", d.toBuilder().setName("different").build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
        assertThat(refusedWith(() -> getRunCreation("never-used"))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);

        assertThat(backend.sessions).as("one run, one cluster: the reads and the retries started nothing").hasSize(1);
        assertThat(getRun(runId).getState()).as("the run is still there after the reconciliation").isEqualTo(RemoteProto.RunState.RUN_STATE_RUNNING);
    }

    @Test
    void c130_aRunCreationKeyIsASeparateNamespaceFromSessionCreationKeysAndOnlyThePrincipalReadsIt() {
        runIdOf(createRun("run-key", definition("c130").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build()));
        open("session-key");

        // Each key answers only through its own scope.
        assertThat(refusedWith(() -> principal.operations.get(RemoteProto.GetOperationRequest.newBuilder()
                .setCreationScope("principal").setIdempotencyKey("run-key").build()))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        assertThat(refusedWith(() -> getRunCreation("session-key"))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        assertThat(principal.operations.get(RemoteProto.GetOperationRequest.newBuilder()
                .setCreationScope("principal").setIdempotencyKey("session-key").build()).getResultCase())
                .isEqualTo(RemoteProto.Operation.ResultCase.CREATE_SESSION);

        // A caller that is not the principal learns the same whether the key exists or not, and never the operation.
        for (RemoteClient other : List.of(session, new RemoteClient(channel, OTHER), new RemoteClient(channel, null))) {
            RemoteProto.ErrorKind ofExisting = refusedWith(() -> other.operations.get(RemoteProto.GetOperationRequest.newBuilder()
                    .setRunCreationScope(com.google.protobuf.Empty.getDefaultInstance()).setIdempotencyKey("run-key").build()));
            RemoteProto.ErrorKind ofUnknown = refusedWith(() -> other.operations.get(RemoteProto.GetOperationRequest.newBuilder()
                    .setRunCreationScope(com.google.protobuf.Empty.getDefaultInstance()).setIdempotencyKey("never-used").build()));
            assertThat(ofExisting).isEqualTo(ofUnknown).isNotEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSPECIFIED);
        }
        // The host's own admission applies as for the other scopes.
        assertThat(refusedWith(() -> principal.operations.get(RemoteProto.GetOperationRequest.newBuilder()
                .setRunCreationScope(com.google.protobuf.Empty.getDefaultInstance()).setIdempotencyKey("run-key")
                .setHostInstanceId("another-instance").build()))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_HOST_RESTARTED);
        assertThat(refusedWith(() -> principal.operations.get(RemoteProto.GetOperationRequest.newBuilder()
                .setRunCreationScope(com.google.protobuf.Empty.getDefaultInstance()).setIdempotencyKey("run-key")
                .addRequiredFeatures("scenario.v9").build()))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
    }

    @Test
    void c131_theCreationOperationStaysSucceededWhateverTheRunLaterEndsAs() {
        RemoteProto.ScenarioDefinition fiveProduces = definition("c131").clearAssertions().addAssertions(produceAtLeast(5)).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build();
        String runId = runIdOf(createRun("k1", fiveProduces));
        awaitPublished(runId);
        backend.last().request();
        signal(runId);
        RemoteProto.Run done = awaitTerminal(runId);
        assertThat(done.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED);

        RemoteProto.Operation creation = getRunCreation("k1");

        assertThat(creation.getState()).as("the creation succeeded; the verdict is the run's").isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(creation.getCreateRun().getRunId()).isEqualTo(runId);
        assertThat(getRun(runId)).isEqualTo(done);
    }

    // ---- C132 .. C134: the recovery credential (#205) ----------------------------------------------------------------

    private static final String RECOVERY = "recovery-secret-for-tests-0123456789";

    private RemoteProto.Opened openRecoverable(String key) {
        RemoteProto.Operation operation = principal.sessions.createSession(RemoteClient.create(key, SESSION)
                .setRecoveryVerifier(RemoteClient.verifierOf(RECOVERY)).build());
        assertThat(operation.getState()).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        return operation.getCreateSession().getOpened();
    }

    private RemoteProto.Operation readAs(RemoteClient who, String sessionId, String key) {
        return who.operations.get(RemoteProto.GetOperationRequest.newBuilder().setSessionId(sessionId).setIdempotencyKey(key).build());
    }

    private static RemoteProto.ErrorDetail detailOfRefusal(Runnable call) {
        try {
            call.run();
        } catch (StatusRuntimeException e) {
            return RemoteClient.detailOf(e);
        }
        throw new AssertionError("the call was not refused");
    }

    @Test
    void c132_aRecoveryCredentialReadsTheRetainedTerminalCloseOrFinishOperationOfItsSessionAndNothingBeforeTheSessionEnded() {
        RemoteClient recovery = new RemoteClient(channel, RECOVERY);
        String closed = openRecoverable("k1").getSessionId();
        String finished = openRecoverable("k2").getSessionId();
        assertThat(refusedWith(() -> readAs(recovery, closed, "c1")))
                .as("before the session ended there is no terminal operation to read").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);

        RemoteProto.Operation closeAck = session.sessions.closeSession(
                RemoteProto.CloseSessionRequest.newBuilder().setSessionId(closed).setIdempotencyKey("c1").build());
        RemoteProto.Operation finishAck = session.sessions.finishSession(
                RemoteProto.FinishSessionRequest.newBuilder().setSessionId(finished).setIdempotencyKey("f1").build());

        // The acknowledgments are discarded: the credential alone reconciles both, exactly as retained.
        assertThat(readAs(recovery, closed, "c1")).isEqualTo(closeAck);
        assertThat(readAs(recovery, finished, "f1")).isEqualTo(finishAck);
        assertThat(readAs(recovery, finished, "f1").getResultCase()).isEqualTo(RemoteProto.Operation.ResultCase.FINISH_SESSION);
        // The session credential keeps reading what it always read.
        assertThat(readAs(session, closed, "c1")).isEqualTo(closeAck);
        // The recovery credential of one session reads no key of another.
        assertThat(refusedWith(() -> readAs(recovery, finished, "c1"))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        assertThat(refusedWith(() -> readAs(recovery, closed, "f1"))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
    }

    @Test
    void c133_aRecoveryCredentialAuthorisesNothingButThatReadAndWrongOrAbsentCredentialsCannotTellASessionFromNone() {
        backend.faultsAdvertised = true;
        RemoteClient recovery = new RemoteClient(channel, RECOVERY);
        String id = openRecoverable("k1").getSessionId();
        arm(id, "a1", returnsError("r1"));
        String plain = open("k2").getSessionId();
        session.sessions.closeSession(RemoteProto.CloseSessionRequest.newBuilder().setSessionId(plain).setIdempotencyKey("c1").build());

        // Not a mutation, an inspection, a fault control or an unrelated operation, while the session is open or after it ended.
        for (int phase = 0; phase < 2; phase++) {
            String stage = phase == 0 ? "while the session is open" : "after the session ended";
            assertThat(refusedWith(() -> readAs(recovery, id, "a1"))).as("an unrelated fault mutation, " + stage)
                    .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
            assertThat(refusedWith(() -> recovery.sessions.closeSession(RemoteProto.CloseSessionRequest.newBuilder()
                    .setSessionId(id).setIdempotencyKey("rc").build()))).as("a close, " + stage).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
            assertThat(refusedWith(() -> recovery.sessions.finishSession(RemoteProto.FinishSessionRequest.newBuilder()
                    .setSessionId(id).setIdempotencyKey("rf").build()))).as("a finish, " + stage).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
            assertThat(refusedWith(() -> recovery.faults.armFault(RemoteProto.ArmFaultRequest.newBuilder()
                    .setSessionId(id).setIdempotencyKey("ra").setRule(returnsError("r2")).build()))).as("an arm, " + stage)
                    .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
            assertThat(refusedWith(() -> recovery.faults.disarmFault(RemoteProto.DisarmFaultRequest.newBuilder()
                    .setSessionId(id).setIdempotencyKey("rd").setRuleId("r1").build()))).as("a disarm, " + stage)
                    .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
            assertThat(refusedWith(() -> recovery.faults.getFault(RemoteProto.GetFaultRequest.newBuilder()
                    .setSessionId(id).setRuleId("r1").build()))).as("a fault status, " + stage).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
            assertThat(refusedWith(() -> recovery.events.await(RemoteProto.AwaitRequest.newBuilder().setSessionId(id).build())))
                    .as("an await, " + stage).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
            assertThat(backend.sessions.get(0).isClosed()).as("the refused close released nothing, " + stage).isEqualTo(phase == 1);
            if (phase == 0) {
                session.sessions.closeSession(RemoteProto.CloseSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("c1").build());
            }
        }
        assertThat(readAs(recovery, id, "c1").getResultCase()).as("the terminal close is the one thing it reads")
                .isEqualTo(RemoteProto.Operation.ResultCase.CLOSE_SESSION);

        // No recovery credential registered: no access with any secret; wrong credentials and no session answer the same.
        RemoteProto.ErrorDetail ofWrongSecret = detailOfRefusal(() -> readAs(new RemoteClient(channel, OTHER), id, "c1"));
        RemoteProto.ErrorDetail ofUnregistered = detailOfRefusal(() -> readAs(recovery, plain, "c1"));
        RemoteProto.ErrorDetail ofUnknown = detailOfRefusal(() -> readAs(recovery, "no-such-session", "c1"));
        assertThat(ofWrongSecret.getKind()).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        assertThat(ofUnregistered).isEqualTo(ofWrongSecret);
        assertThat(ofUnknown).isEqualTo(ofWrongSecret);
        assertThat(readAs(session, plain, "c1").getResultCase()).as("the session credential still reads its own session")
                .isEqualTo(RemoteProto.Operation.ResultCase.CLOSE_SESSION);
    }

    @Test
    void c134_oneVerifierCannotBeBothTheSessionCredentialAndTheRecoveryCredentialAndNoVerifierIsEverReturned() {
        RemoteProto.CreateSessionRequest same = RemoteClient.create("k1", SESSION)
                .setRecoveryVerifier(RemoteClient.verifierOf(SESSION)).build();

        assertThat(refusedWith(() -> principal.sessions.createSession(same))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(backend.sessions).as("nothing was opened").isEmpty();

        RemoteProto.Operation created = principal.sessions.createSession(RemoteClient.create("k2", SESSION)
                .setRecoveryVerifier(RemoteClient.verifierOf(RECOVERY)).build());
        String id = created.getCreateSession().getOpened().getSessionId();
        RemoteProto.Operation closed = session.sessions.closeSession(
                RemoteProto.CloseSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("c1").build());
        RemoteProto.Operation read = readAs(new RemoteClient(channel, RECOVERY), id, "c1");
        java.nio.charset.Charset raw = java.nio.charset.StandardCharsets.ISO_8859_1;
        for (RemoteProto.Operation operation : List.of(created, closed, read)) {
            String text = new String(operation.toByteArray(), raw);
            assertThat(text)
                    .doesNotContain(new String(RemoteClient.verifierOf(RECOVERY).getDigest().toByteArray(), raw))
                    .doesNotContain(new String(RemoteClient.verifierOf(SESSION).getDigest().toByteArray(), raw))
                    .doesNotContain(RECOVERY);
        }
        // The same request retried is the same operation, and a different recovery verifier under the key is a different request.
        assertThat(principal.sessions.createSession(RemoteClient.create("k2", SESSION)
                .setRecoveryVerifier(RemoteClient.verifierOf(RECOVERY)).build())).isEqualTo(created);
        assertThat(refusedWith(() -> principal.sessions.createSession(RemoteClient.create("k2", SESSION)
                .setRecoveryVerifier(RemoteClient.verifierOf(OTHER)).build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
    }

    // ---- C135, C136: verdict assertions and diagnostic assertions (#205) -----------------------------------------------

    @Test
    void c135_aRunOutcomeCarriesItsVerdictAssertionsOnlyForAPassOrAFailureAndWhatWasDecidedBeforeACancellationOrAnInfrastructureErrorOnlyAsDiagnostics() {
        scriptPartitionEnd(1);
        RemoteProto.ScenarioDefinition passing = definition("c135").addSteps(witnessAfter("ends", "t", 0))
                .addAssertions(stateInvariant("end of t-0", endOffset("ends", "t", 0, STATE_EXACTLY, 1L))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build();
        RemoteProto.Run passed = runToEnd("k1", passing);
        RemoteProto.Run failed = runToEnd("k2", definition("c135b").addAssertions(count(0, REQUESTS, EXACTLY, 5L)).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        String waiting = runIdOf(createRun("k3", definition("c135c").addSteps(startWorkloadStep()).addSteps(awaitSignalStep("go")).addSteps(awaitWorkloadStep()).build()));
        awaitPublished(waiting);
        RemoteProto.Run cancelledBefore = cancel(waiting);

        assertThat(passed.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_PASSED);
        assertThat(passed.getOutcome().getAssertionsList()).as("a pass is its verdict").isNotEmpty();
        assertThat(passed.getOutcome().getDiagnosticAssertionsList()).isEmpty();
        assertThat(failed.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED);
        assertThat(failed.getOutcome().getAssertionsList()).as("a conclusive failure is its verdict").anyMatch(a -> !a.getPassed());
        assertThat(failed.getOutcome().getDiagnosticAssertionsList()).isEmpty();
        assertThat(cancelledBefore.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_CANCELLED);
        assertThat(cancelledBefore.getOutcome().getAssertionsList()).as("nothing was decided, so nothing is invented").isEmpty();
        assertThat(cancelledBefore.getOutcome().getDiagnosticAssertionsList()).isEmpty();

        // The terminal event of the stream says the same as the run.
        List<RemoteProto.RunEvent> events = streamAll(runIdOf(createRun("k2", definition("c135b").addAssertions(count(0, REQUESTS, EXACTLY, 5L)).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build())), null);
        assertThat(events.get(events.size() - 1).getTerminal().getOutcome()).isEqualTo(failed.getOutcome());
    }

    @Test
    void c136_aConsumerNeverReadsADiagnosticAssertionAsAVerdictNorAnOutcomeThatCarriesOnlyDiagnosticsAsAPass() {
        RemoteReader reader = new RemoteReader();
        RemoteProto.AssertionOutcome ok = RemoteProto.AssertionOutcome.newBuilder().setName("a").setPassed(true).build();
        java.util.function.Function<RemoteProto.RunOutcomeKind, RemoteProto.Run> onlyDiagnostics = kind -> RemoteProto.Run.newBuilder()
                .setState(RemoteProto.RunState.RUN_STATE_TERMINAL)
                .setOutcome(RemoteProto.RunOutcome.newBuilder().setKind(kind).addDiagnosticAssertions(ok)).build();

        assertThat(reader.isRunPass(onlyDiagnostics.apply(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_PASSED)))
                .as("a pass whose only assertions are diagnostics decided nothing").isFalse();
        for (RemoteProto.RunOutcomeKind kind : RemoteProto.RunOutcomeKind.values()) {
            if (kind != RemoteProto.RunOutcomeKind.UNRECOGNIZED) {
                assertThat(reader.isRunPass(onlyDiagnostics.apply(kind))).as(kind.toString()).isFalse();
            }
        }
        assertThat(reader.isRunPass(RemoteProto.Run.newBuilder().setState(RemoteProto.RunState.RUN_STATE_TERMINAL)
                .setOutcome(RemoteProto.RunOutcome.newBuilder().setKind(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_PASSED)
                        .addAssertions(ok).addDiagnosticAssertions(RemoteProto.AssertionOutcome.newBuilder().setName("d").setPassed(false)))
                .build())).as("a diagnostic is not a verdict either way").isTrue();
        assertThat(reader.run(onlyDiagnostics.apply(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_CANCELLED))).isEqualTo(RemoteReader.RunReading.TERMINAL);
        assertThat(reader.run(RemoteProto.Run.newBuilder().setState(RemoteProto.RunState.RUN_STATE_TERMINAL)
                .setOutcome(RemoteProto.RunOutcome.newBuilder().setKindValue(77).addDiagnosticAssertions(ok)).build()))
                .as("an unknown kind stays unrecognised whatever it carries").isEqualTo(RemoteReader.RunReading.UNRECOGNISED);
    }

    // ---- the catalogue ------------------------------------------------------------------------------------------------

    @Test
    void c138_aProduceAcksIsATypedFieldReportedAsSentNeverDefaultedAndAReaderTreatsUnsetAsNotObserved() throws Exception {
        String id = open("k1").getSessionId();
        backend.last().request();
        backend.last().requestWithAcks((short) -1);
        backend.last().requestWithAcks((short) 0);
        backend.last().requestWithAcks((short) 1);
        RemoteClient.Stream stream = new RemoteClient.Stream();

        session.eventsAsync.subscribe(
                RemoteProto.SubscribeRequest.newBuilder().setSessionId(id).setFromStart(true).build(), stream.observer());

        assertThat(stream.next(5000).getMessageCase()).isEqualTo(RemoteProto.SubscribeResponse.MessageCase.SUBSCRIBED);
        RemoteProto.ObservedEvent none = stream.next(5000).getEvent();
        RemoteProto.ObservedEvent all = stream.next(5000).getEvent();
        RemoteProto.ObservedEvent zero = stream.next(5000).getEvent();
        RemoteProto.ObservedEvent leader = stream.next(5000).getEvent();
        assertThat(none.getRequestObserved().hasProduceAcks()).as("not reported: unset, never 0").isFalse();
        assertThat(all.getRequestObserved().hasProduceAcks()).isTrue();
        assertThat(all.getRequestObserved().getProduceAcks()).as("-1 is all in-sync replicas").isEqualTo(-1);
        assertThat(zero.getRequestObserved().hasProduceAcks()).as("0 is a value, not the absence of one").isTrue();
        assertThat(zero.getRequestObserved().getProduceAcks()).isZero();
        assertThat(leader.getRequestObserved().getProduceAcks()).isEqualTo(1);

        // The reader rule: an event of an older host has no such field, and that is NOT observed, never acks=0.
        RemoteProto.ObservedEvent.RequestObserved older = none.getRequestObserved().toBuilder().build();
        assertThat(older.hasProduceAcks() ? older.getProduceAcks() : null).isNull();
    }

    @Test
    void everyContractRowHasATestAndEveryTestARow() throws IOException {
        Set<String> rows = new TreeSet<>();
        for (String line : Files.readAllLines(Path.of(System.getProperty("kestrel.contractCatalogue")))) {
            if (!line.isBlank() && !line.startsWith("#")) {
                rows.add(line.split("\t")[0]);
            }
        }
        Set<String> tests = new TreeSet<>();
        Pattern named = Pattern.compile("^c(\\d{2,3})_");
        for (java.lang.reflect.Method method : HostContractTest.class.getDeclaredMethods()) {
            Matcher m = named.matcher(method.getName());
            if (m.find() && method.isAnnotationPresent(Test.class)) {
                tests.add("C" + m.group(1));
            }
        }

        assertThat(rows).as("the catalogue").isNotEmpty();
        assertThat(tests).as("the shared contract: a row without a Java test, or a Java test without a row").isEqualTo(rows);
    }

    // ---- C84 .. C89: scenario composition (S9b, D9 and D8) -------------------------------------------------------------

    private static RemoteProto.ScenarioStep witnessStep(String name, String topic, int partition) {
        return RemoteProto.ScenarioStep.newBuilder().setWitness(RemoteProto.WitnessStep.newBuilder().setName(name)
                .addPartitions(RemoteProto.TopicPartitionRef.newBuilder().setTopic(topic).setPartition(partition))
                .setTiming(RemoteProto.WitnessTiming.WITNESS_TIMING_WHEN_REACHED)).build();
    }

    private static RemoteProto.ScenarioStep awaitSignalStep(String name) {
        return RemoteProto.ScenarioStep.newBuilder().setAwaitSignal(RemoteProto.AwaitSignalStep.newBuilder().setName(name)).build();
    }

    private static RemoteProto.ScenarioStep barrierStep(String name) {
        return RemoteProto.ScenarioStep.newBuilder().setBarrier(RemoteProto.BarrierStep.newBuilder().setName(name)).build();
    }

    private static RemoteProto.BranchSpec branch(String name, RemoteProto.ScenarioStep... steps) {
        return RemoteProto.BranchSpec.newBuilder().setName(name).addAllSteps(List.of(steps)).build();
    }

    private static RemoteProto.ScenarioStep parallelStep(String name, RemoteProto.JoinPolicy join, RemoteProto.BranchSpec... branches) {
        return RemoteProto.ScenarioStep.newBuilder().setParallel(RemoteProto.ParallelStep.newBuilder().setName(name).setJoin(join)
                .addAllBranches(List.of(branches))).build();
    }

    private static RemoteProto.ScenarioCondition endAtLeast(String witness, String topic, int partition, long offset) {
        return RemoteProto.ScenarioCondition.newBuilder().setPartitionEndAtLeast(RemoteProto.PartitionEndAtLeastCondition.newBuilder()
                .setWitness(witness).setPartition(RemoteProto.TopicPartitionRef.newBuilder().setTopic(topic).setPartition(partition))
                .setOffset(offset)).build();
    }

    private static RemoteProto.ScenarioStep conditionalStep(
            String name, RemoteProto.ScenarioCondition condition, List<RemoteProto.ScenarioStep> then, List<RemoteProto.ScenarioStep> otherwise) {
        return RemoteProto.ScenarioStep.newBuilder().setConditional(RemoteProto.ConditionalStep.newBuilder().setName(name)
                .setCondition(condition).addAllThen(then).addAllOtherwise(otherwise)).build();
    }

    private static RemoteProto.ScenarioStep repeatStep(String name, int max, RemoteProto.ScenarioStep... body) {
        return RemoteProto.ScenarioStep.newBuilder().setRepeat(RemoteProto.RepeatStep.newBuilder().setName(name).setMaxIterations(max)
                .addAllBody(List.of(body))).build();
    }

    private static RemoteProto.ScenarioStep invoke(String fragment, Map<String, String> arguments) {
        return RemoteProto.ScenarioStep.newBuilder().setInvoke(RemoteProto.InvokeFragmentStep.newBuilder().setFragment(fragment)
                .putAllArguments(arguments)).build();
    }

    private static RemoteProto.ParameterDecl stringParameter(String name, String pattern, String defaultValue) {
        RemoteProto.ParameterDecl.Builder parameter = RemoteProto.ParameterDecl.newBuilder()
                .setName(name).setType(RemoteProto.ParameterType.PARAMETER_TYPE_STRING).setPattern(pattern);
        if (defaultValue != null) {
            parameter.setDefaultValue(defaultValue);
        }
        return parameter.build();
    }

    private static RemoteProto.ParameterDecl integerParameter(String name, long min, long max) {
        return RemoteProto.ParameterDecl.newBuilder()
                .setName(name).setType(RemoteProto.ParameterType.PARAMETER_TYPE_INTEGER).setMin(min).setMax(max).build();
    }

    private static Map<String, RemoteProto.StepState> stepStates(RemoteProto.Run run) {
        Map<String, RemoteProto.StepState> states = new java.util.LinkedHashMap<>();
        run.getStepsList().forEach(step -> states.put(step.getPath(), step.getState()));
        return states;
    }

    private RemoteProto.Run signalBarrier(String runId, String barrier) {
        return signalRun(signalOf(runId).setBarrier(RemoteProto.BarrierSignal.newBuilder().setName(barrier))).getRun();
    }

    private void scriptPartitionEnd(long highWatermark) {
        backend.statesAdvertised = true;
        backend.stateScript = request -> snapshot(
                request.query(),
                new StateValue.PartitionOffsetsValue(Map.of(T0, new StateValue.PartitionOffset(0, highWatermark, OptionalLong.empty()))),
                OptionalLong.empty(),
                ConsistencyGuarantee.UNORDERED);
    }

    @Test
    void c84_aCompositionThatCannotMeanOneThingIsRefusedBeforeAnyRunRecordOrClusterAndAValidOneAnswersWhatItNeeds() {
        RemoteProto.ScenarioStep w = witnessStep("w", "t", 0);
        Map<String, RemoteProto.ScenarioDefinition> invalid = new java.util.LinkedHashMap<>();
        invalid.put("a parallel step with one branch", definition("n").addSteps(parallelStep("p", RemoteProto.JoinPolicy.JOIN_POLICY_WAIT_ALL, branch("a", w))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("a parallel step with no join policy",
                definition("n").addSteps(parallelStep("p", RemoteProto.JoinPolicy.JOIN_POLICY_UNSPECIFIED, branch("a", w), branch("b", witnessStep("x", "t", 0)))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        var legacy = parallelStep("p", RemoteProto.JoinPolicy.JOIN_POLICY_WAIT_ALL, branch("a", w), branch("b", witnessStep("x", "t", 0)));
        invalid.put("removed fail-fast wire value", definition("n").addSteps(legacy.toBuilder()
                .setParallel(legacy.getParallel().toBuilder().setJoinValue(1))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        var quiet = createTopic("new-topic", 1);
        var active = RemoteProto.ScenarioStep.newBuilder().setMutateDuringWorkload(quiet.getMutate()).build();
        invalid.put("implicit mutation during active workload", definition("n").addSteps(startWorkloadStep()).addSteps(quiet).addSteps(awaitWorkloadStep()).build());
        invalid.put("explicit active mutation before workload", definition("n").addSteps(active).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("expanded repetition exceeds budget", definition("n").addSteps(repeatStep("outer", 100, repeatStep("middle", 100,
                repeatStep("inner", 100, w)))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        assertThat(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList())
                .contains("scenario.mutate-during-workload.v1");
        var activeDefinition = definition("active-mutation").addSteps(startWorkloadStep()).addSteps(active).addSteps(awaitWorkloadStep()).build();
        var quietDefinition = definition("quiet-mutation").addSteps(quiet).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build();
        assertThat(principal.scenarios.validateScenario(validating(activeDefinition)).getRequiredCapabilityIdsList())
                .containsExactlyInAnyOrderElementsOf(principal.scenarios.validateScenario(validating(quietDefinition)).getRequiredCapabilityIdsList());
        invalid.put("a barrier outside a parallel step", definition("n").addSteps(barrierStep("go")).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("a barrier reached by one branch", definition("n").addSteps(parallelStep("p", RemoteProto.JoinPolicy.JOIN_POLICY_WAIT_ALL,
                branch("a", barrierStep("go")), branch("b", w))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("a condition reading a witness no step took", definition("n").addSteps(conditionalStep("c", endAtLeast("nobody", "t", 0, 1), List.of(), List.of())).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("a condition whose offset is not set", definition("n").addSteps(w).addSteps(conditionalStep("c",
                RemoteProto.ScenarioCondition.newBuilder().setPartitionEndAtLeast(RemoteProto.PartitionEndAtLeastCondition.newBuilder()
                        .setWitness("w").setPartition(RemoteProto.TopicPartitionRef.newBuilder().setTopic("t"))).build(), List.of(), List.of())).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("an unset condition", definition("n").addSteps(w).addSteps(conditionalStep("c", RemoteProto.ScenarioCondition.getDefaultInstance(), List.of(), List.of())).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("a repetition of zero", definition("n").addSteps(repeatStep("r", 0, w)).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("a repetition of more than the bound", definition("n").addSteps(repeatStep("r", 101, w)).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("a repetition that arms a rule", definition("n").addSteps(repeatStep("r", 2,
                RemoteProto.ScenarioStep.newBuilder().setArm(RemoteProto.ArmStep.newBuilder().setRule(returnsError("r1"))).build())).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("an external signal with no external workload", definition("n").setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setNone(com.google.protobuf.Empty.getDefaultInstance())).addSteps(awaitSignalStep("go")).build());
        invalid.put("an invocation of a fragment nobody declared", definition("n").addSteps(invoke("ghost", Map.of())).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("a witness naming no partition", definition("n").addSteps(RemoteProto.ScenarioStep.newBuilder().setWitness(
                RemoteProto.WitnessStep.newBuilder().setName("w").setTiming(RemoteProto.WitnessTiming.WITNESS_TIMING_WHEN_REACHED)).build()).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("a witness stating no timing", definition("n").addSteps(RemoteProto.ScenarioStep.newBuilder().setWitness(
                RemoteProto.WitnessStep.newBuilder().setName("w").addPartitions(RemoteProto.TopicPartitionRef.newBuilder().setTopic("t"))).build()).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("two steps taking one witness name", definition("n").addSteps(w).addSteps(w).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("a rule armed twice", definition("n")
                .addSteps(RemoteProto.ScenarioStep.newBuilder().setArm(RemoteProto.ArmStep.newBuilder().setRule(returnsError("r1"))).build())
                .addSteps(RemoteProto.ScenarioStep.newBuilder().setArm(RemoteProto.ArmStep.newBuilder().setRule(returnsError("r1"))).build()).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("a nest deeper than the bound", definition("n").addSteps(deeplyNested(10)).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());

        for (Map.Entry<String, RemoteProto.ScenarioDefinition> entry : invalid.entrySet()) {
            assertThat(refusedWith(() -> principal.scenarios.validateScenario(validating(entry.getValue()))))
                    .as("validating: " + entry.getKey()).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
            assertThat(refusedWith(() -> createRun("bad", entry.getValue())))
                    .as("creating: " + entry.getKey()).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        }

        RemoteProto.ScenarioDefinition valid = definition("c84")
                .addSteps(w)
                .addSteps(parallelStep("p", RemoteProto.JoinPolicy.JOIN_POLICY_WAIT_ALL,
                        branch("a", witnessStep("wa", "t", 0), barrierStep("go")), branch("b", barrierStep("go"), witnessStep("wb", "t", 0))))
                .addSteps(conditionalStep("c", endAtLeast("w", "t", 0, 1), List.of(witnessStep("yes", "t", 0)), List.of()))
                .addSteps(repeatStep("r", 3, witnessStep("again", "t", 0))).addSteps(startWorkloadStep())
                .addSteps(awaitSignalStep("ready")).addSteps(awaitWorkloadStep())
                .build();
        assertThat(principal.scenarios.validateScenario(validating(valid)).getRequiredCapabilityIdsList())
                .as("composition adds nothing a backend must provide: exactly what its witness steps need")
                .contains("state.inspection", "state.read.partition-offsets", "observation.events");
        assertThat(backend.sessions).as("no cluster was provisioned for any of them").isEmpty();
    }

    private static RemoteProto.ScenarioStep deeplyNested(int levels) {
        RemoteProto.ScenarioStep step = witnessStep("deep", "t", 0);
        for (int i = 0; i < levels; i++) {
            step = repeatStep("r" + i, 1, step);
        }
        return step;
    }

    @Test
    void c85_aComposedRunTakesTheArmItsWitnessDecidesWaitsForAnExternalSignalAndReportsEveryStep() {
        scriptPartitionEnd(1);
        RemoteProto.ScenarioDefinition d = definition("c85").addSteps(startWorkloadStep())
                .addSteps(awaitSignalStep("produced"))
                .addSteps(witnessStep("end", "t", 0))
                .addSteps(conditionalStep("by-offset", endAtLeast("end", "t", 0, 1),
                        List.of(witnessStep("yes", "t", 0)), List.of(witnessStep("no", "t", 0))))
                .addSteps(parallelStep("both", RemoteProto.JoinPolicy.JOIN_POLICY_WAIT_ALL,
                        branch("a", witnessStep("wa", "t", 0)), branch("b", witnessStep("wb", "t", 0)))).addSteps(awaitWorkloadStep())
                .build();
        String runId = runIdOf(createRun("k1", d));

        RemoteProto.Run waiting = awaitRun(runId, r -> r.getBootstrapServersCount() > 0 && stepStates(r).get("2") == RemoteProto.StepState.STEP_STATE_RUNNING);
        assertThat(stepStates(waiting).get("2")).as("the run waits at the external barrier").isEqualTo(RemoteProto.StepState.STEP_STATE_RUNNING);
        backend.last().request();
        assertThat(signalBarrier(runId, "produced").getSignalledBarriersList()).containsExactly("produced");
        awaitRun(runId, r -> RUNS.run(r) == RemoteReader.RunReading.RUNNING && stepStates(r).get("5") == RemoteProto.StepState.STEP_STATE_COMPLETED);
        signal(runId);
        RemoteProto.Run done = awaitTerminal(runId);

        assertThat(RUNS.isRunPass(done)).as(done.toString()).isTrue();
        assertThat(stepStates(done)).containsEntry("1", RemoteProto.StepState.STEP_STATE_COMPLETED)
                .containsEntry("2", RemoteProto.StepState.STEP_STATE_COMPLETED)
                .containsEntry("3", RemoteProto.StepState.STEP_STATE_COMPLETED)
                .containsEntry("4.then.1", RemoteProto.StepState.STEP_STATE_COMPLETED)
                .containsEntry("4.else.1", RemoteProto.StepState.STEP_STATE_SKIPPED)
                .containsEntry("4", RemoteProto.StepState.STEP_STATE_COMPLETED)
                .containsEntry("5.a.1", RemoteProto.StepState.STEP_STATE_COMPLETED)
                .containsEntry("5.b.1", RemoteProto.StepState.STEP_STATE_COMPLETED)
                .containsEntry("5", RemoteProto.StepState.STEP_STATE_COMPLETED)
                .containsEntry("6", RemoteProto.StepState.STEP_STATE_COMPLETED);
        assertThat(backend.stateReads.get()).as("end, yes, wa and wb were read; no was not").isEqualTo(4);
        assertThat(getRun(runId)).as("a terminal run, its steps included, is immutable").isEqualTo(done);
    }

    @Test
    void c86_parametersAndFragmentsAreTypedAndExpandedWhenTheDefinitionIsDecodedAndTheDefinitionIsIdempotentBySemanticContent() throws IOException {
        startWithRunLimits(RunLimits.defaults().withMaxRunsPerPrincipal(3));
        scriptPartitionEnd(1);
        RemoteProto.FragmentDecl observe = RemoteProto.FragmentDecl.newBuilder().setName("observe")
                .addParameters(stringParameter("tag", "[a-z0-9]+", null))
                .addSteps(witnessStep("seen-${tag}", "t", 0)).build();
        RemoteProto.FragmentDecl unused = RemoteProto.FragmentDecl.newBuilder().setName("unused")
                .addSteps(witnessStep("never", "t", 0)).build();
        RemoteProto.ScenarioDefinition.Builder d = definition("c86")
                .addParameters(stringParameter("topic", "[a-z]+", "t"))
                .addFragments(observe).addFragments(unused)
                .addSteps(witnessStep("top-${topic}", "${topic}", 0))
                .addSteps(invoke("observe", Map.of("tag", "a")))
                .addSteps(invoke("observe", Map.of("tag", "${topic}"))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep());

        assertThat(principal.scenarios.validateScenario(validating(d.build())).getRequiredCapabilityIdsList())
                .contains("state.inspection", "state.read.partition-offsets");
        String runId = runIdOf(createRun("k1", d.build()));
        awaitPublished(runId);
        backend.last().request();
        signal(runId);
        RemoteProto.Run done = awaitTerminal(runId);
        assertThat(RUNS.isRunPass(done)).as(done.toString()).isTrue();
        assertThat(stepStates(done).keySet()).as("the invocations are expanded in place: three plain steps and two lifecycle steps").containsExactly("1", "2", "3", "4", "5");
        assertThat(backend.stateReads.get()).isEqualTo(3);

        // The same meaning written another way (fragments declared in another order, arguments given explicitly) is the same run.
        RemoteProto.ScenarioDefinition sameMeaning = d.clone().clearFragments().addFragments(unused).addFragments(observe).putArguments("topic", "t").build();
        assertThat(refusedWith(() -> createRun("k1", sameMeaning)))
                .as("an explicit argument equal to the default is still a different request, never silently the same")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
        RemoteProto.ScenarioDefinition reordered = d.clone().clearFragments().addFragments(unused).addFragments(observe).build();
        assertThat(runIdOf(createRun("k1", reordered))).as("fragments are a set by name").isEqualTo(runId);
        assertThat(refusedWith(() -> createRun("k1", d.clone().putArguments("topic", "u").build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);

        // What cannot be bound is refused, never defaulted.
        Map<String, RemoteProto.ScenarioDefinition> invalid = new java.util.LinkedHashMap<>();
        invalid.put("a required argument that is missing", definition("n").addFragments(observe).addSteps(invoke("observe", Map.of())).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("an argument that breaks its pattern", definition("n").addFragments(observe).addSteps(invoke("observe", Map.of("tag", "UPPER"))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("an argument that is not a parameter", definition("n").addFragments(observe).addSteps(invoke("observe", Map.of("tag", "a", "nope", "1"))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("a scenario argument that is not a parameter", definition("n").putArguments("nope", "1").addSteps(witnessStep("w", "t", 0)).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("an integer argument out of its range", definition("n").addParameters(integerParameter("n", 1, 5)).putArguments("n", "6")
                .addSteps(witnessStep("w-${n}", "t", 0)).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("a reference to a parameter nobody declared", definition("n").addSteps(witnessStep("w-${ghost}", "t", 0)).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("a fragment referring to a parameter it did not declare", definition("n").addFragments(
                RemoteProto.FragmentDecl.newBuilder().setName("f").addSteps(witnessStep("w-${ghost}", "t", 0))).addSteps(invoke("f", Map.of())).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("a fragment invoking a fragment", definition("n").addFragments(
                RemoteProto.FragmentDecl.newBuilder().setName("f").addSteps(invoke("f", Map.of()))).addSteps(invoke("f", Map.of())).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("a fragment declared twice", definition("n").addFragments(observe).addFragments(observe).addSteps(invoke("observe", Map.of("tag", "a"))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        for (Map.Entry<String, RemoteProto.ScenarioDefinition> entry : invalid.entrySet()) {
            assertThat(refusedWith(() -> principal.scenarios.validateScenario(validating(entry.getValue()))))
                    .as("validating: " + entry.getKey()).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        }
    }

    @Test
    void c87_anExternalBarrierIsGivenOnceStaysGivenIsRefusedForANameTheDefinitionDoesNotAwaitAndAnUngivenOneIsADeadlineFailure() {
        RemoteProto.ScenarioDefinition d = definition("c87").addSteps(startWorkloadStep()).addSteps(awaitSignalStep("go")).addSteps(awaitWorkloadStep()).build();
        String runId = runIdOf(createRun("k1", d));
        awaitPublished(runId);

        assertThat(refusedWith(() -> signalBarrier(runId, "nope"))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(signalBarrier(runId, "go").getSignalledBarriersList()).containsExactly("go");
        assertThat(signalBarrier(runId, "go").getSignalledBarriersList()).as("idempotent: given once, stays given").containsExactly("go");
        backend.last().request();
        signal(runId);
        assertThat(RUNS.isRunPass(awaitTerminal(runId))).isTrue();

        // A barrier nobody gives is the run's deadline, and it is never a pass.
        RemoteProto.ScenarioDefinition never = definition("c87b").setDeadlineMillis(600).addSteps(startWorkloadStep()).addSteps(awaitSignalStep("never")).addSteps(awaitWorkloadStep()).build();
        String waiting = runIdOf(createRun("k2", never));
        RemoteProto.Run done = awaitTerminal(waiting);
        assertThat(done.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED);
        assertThat(RUNS.isRunPass(done)).isFalse();
        assertThat(stepStates(done)).containsEntry("2", RemoteProto.StepState.STEP_STATE_FAILED);
    }

    @Test
    void c88_aRunReportsWhereEachStepStandsWhileItGoesAndCancellingItEndsTheRunningStepCancelledAndTheRestNotReached() {
        RemoteProto.ScenarioDefinition d = definition("c88").addSteps(startWorkloadStep())
                .addSteps(awaitSignalStep("go")).addSteps(witnessStep("a", "t", 0)).addSteps(witnessStep("b", "t", 0)).addSteps(awaitWorkloadStep()).build();
        scriptPartitionEnd(1);
        String runId = runIdOf(createRun("k1", d));

        RemoteProto.Run running = awaitRun(runId, r -> r.getBootstrapServersCount() > 0 && stepStates(r).get("2") == RemoteProto.StepState.STEP_STATE_RUNNING);
        assertThat(stepStates(running)).containsExactly(
                Map.entry("1", RemoteProto.StepState.STEP_STATE_COMPLETED),
                Map.entry("2", RemoteProto.StepState.STEP_STATE_RUNNING),
                Map.entry("3", RemoteProto.StepState.STEP_STATE_PENDING),
                Map.entry("4", RemoteProto.StepState.STEP_STATE_PENDING),
                Map.entry("5", RemoteProto.StepState.STEP_STATE_PENDING));
        assertThat(running.getStepsList()).extracting(RemoteProto.StepStatus::getKind).containsExactly("start-workload", "await-signal", "witness", "witness", "await-workload");

        RemoteProto.Run cancelled = cancel(runId);

        assertThat(cancelled.getState()).isEqualTo(RemoteProto.RunState.RUN_STATE_TERMINAL);
        assertThat(cancelled.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_CANCELLED);
        assertThat(stepStates(cancelled)).containsExactly(
                Map.entry("1", RemoteProto.StepState.STEP_STATE_COMPLETED),
                Map.entry("2", RemoteProto.StepState.STEP_STATE_CANCELLED),
                Map.entry("3", RemoteProto.StepState.STEP_STATE_NOT_REACHED),
                Map.entry("4", RemoteProto.StepState.STEP_STATE_NOT_REACHED),
                Map.entry("5", RemoteProto.StepState.STEP_STATE_NOT_REACHED));
        assertThat(getRun(runId)).as("what became of each step is as final as the outcome").isEqualTo(cancelled);
        assertThat(cancel(runId)).isEqualTo(cancelled);
    }

    @Test
    void c89_aConsumerNeverReadsAnUnknownStepStateAsCompletedAndNeverReadsATerminalRunWithAStepStillGoingAsFinished() {
        RemoteReader reader = new RemoteReader();
        for (RemoteProto.StepState state : RemoteProto.StepState.values()) {
            if (state == RemoteProto.StepState.UNRECOGNIZED || state == RemoteProto.StepState.STEP_STATE_UNSPECIFIED) {
                continue;
            }
            assertThat(reader.step(RemoteProto.StepStatus.newBuilder().setState(state).build()))
                    .as(state.name()).isNotEqualTo(RemoteReader.StepReading.UNRECOGNISED);
        }
        assertThat(reader.step(RemoteProto.StepStatus.getDefaultInstance())).as("an unset state").isEqualTo(RemoteReader.StepReading.UNRECOGNISED);
        assertThat(reader.step(RemoteProto.StepStatus.newBuilder().setStateValue(99).build())).as("a state of a newer schema")
                .isEqualTo(RemoteReader.StepReading.UNRECOGNISED);

        RemoteProto.AssertionOutcome ok = RemoteProto.AssertionOutcome.newBuilder().setName("a").setPassed(true).build();
        RemoteProto.Run.Builder passed = RemoteProto.Run.newBuilder().setState(RemoteProto.RunState.RUN_STATE_TERMINAL)
                .setOutcome(RemoteProto.RunOutcome.newBuilder().setKind(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_PASSED).addAssertions(ok));
        assertThat(reader.isRunPass(passed.build())).isTrue();
        assertThat(reader.isRunPass(passed.clone().addSteps(RemoteProto.StepStatus.newBuilder().setPath("1").setState(RemoteProto.StepState.STEP_STATE_COMPLETED)).build()))
                .isTrue();
        assertThat(reader.isRunPass(passed.clone().addSteps(RemoteProto.StepStatus.newBuilder().setPath("1").setStateValue(99)).build()))
                .as("a step of an unknown state makes the run unrecognised, never a pass").isFalse();
        assertThat(reader.isRunPass(passed.clone().addSteps(RemoteProto.StepStatus.newBuilder().setPath("1").setState(RemoteProto.StepState.STEP_STATE_RUNNING)).build()))
                .as("a terminal run with a step still running is a contradiction").isFalse();
        assertThat(reader.isRunPass(passed.clone().addSteps(RemoteProto.StepStatus.newBuilder().setPath("1").setState(RemoteProto.StepState.STEP_STATE_PENDING)).build())).isFalse();
        assertThat(reader.run(RemoteProto.Run.newBuilder().setState(RemoteProto.RunState.RUN_STATE_RUNNING)
                .addSteps(RemoteProto.StepStatus.newBuilder().setPath("1").setState(RemoteProto.StepState.STEP_STATE_RUNNING)).build()))
                .as("a step that is going in a run that is going is read as itself").isEqualTo(RemoteReader.RunReading.RUNNING);
    }

    // ---- C90 .. C94: the run's evidence reference and its event stream (D9-08, D9-09, D9-10, D9-18) ----------------------

    private List<RemoteProto.RunEvent> streamAll(String runId, Long after) {
        RemoteProto.StreamRunEventsRequest.Builder request = RemoteProto.StreamRunEventsRequest.newBuilder().setRunId(runId);
        if (after != null) {
            request.setAfterSequence(after);
        }
        List<RemoteProto.RunEvent> events = new java.util.ArrayList<>();
        principal.scenarios.streamRunEvents(request.build()).forEachRemaining(events::add);
        return events;
    }

    private Map<String, Integer> described(List<RemoteProto.RunEvent> events) {
        Map<String, Integer> kinds = new java.util.TreeMap<>();
        events.forEach(e -> kinds.merge(e.getBodyCase().name(), 1, Integer::sum));
        return kinds;
    }

    @Test
    void c90_aRunThatJudgedACompleteTraceReferencesItsEvidenceWithProvenanceAndOneThatDidNotReferencesNone() {
        scriptPartitionEnd(1);
        String runId = runIdOf(createRun("k1", definition("c90").addSteps(witnessStep("end", "t", 0)).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build()));
        awaitPublished(runId);
        backend.last().request();
        signal(runId);
        RemoteProto.Run done = awaitTerminal(runId);

        assertThat(RUNS.isRunPass(done)).as(done.toString()).isTrue();
        assertThat(done.hasEvidence()).isTrue();
        assertThat(done.getEvidence().getTrace().getComplete()).as("the backend completed the trace it was judged on").isTrue();
        assertThat(done.getEvidence().getTrace().getEvents()).isGreaterThanOrEqualTo(1);
        assertThat(done.getEvidence().getTrace().getFirstSequence()).isEqualTo(1);
        assertThat(done.getEvidence().getTrace().getEventsByTypeMap()).containsKey("RequestObserved");
        assertThat(done.getEvidence().getWitnessesList()).singleElement().satisfies(w -> {
            assertThat(w.getName()).isEqualTo("end");
            assertThat(w.getKind()).isEqualTo("partition-offsets");
            assertThat(w.getAnswer()).isEqualTo(RemoteProto.WitnessAnswerKind.WITNESS_ANSWER_KIND_PRESENT);
            assertThat(w.getGuarantee()).isEqualTo(RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED);
            assertThat(w.hasFrontier()).as("not stated is not 0").isFalse();
            assertThat(w.getProvenance()).isEqualTo("scripted-simulator-state");
        });
        assertThat(getRun(runId)).as("the reference is as immutable as the outcome").isEqualTo(done);

        // A run that never established a complete trace claims none: cancelled while it waited.
        String cancelledId = runIdOf(createRun("k2", definition("c90b").addSteps(startWorkloadStep()).addSteps(awaitSignalStep("go")).addSteps(awaitWorkloadStep()).build()));
        awaitPublished(cancelledId);
        RemoteProto.Run cancelled = cancel(cancelledId);
        assertThat(cancelled.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_CANCELLED);
        assertThat(cancelled.hasEvidence()).as("no complete trace, so no reference: absence is not 'no events'").isFalse();
    }

    @Test
    void c91_aRunStreamsItsOwnEventsInOrderWithGapFreeSequencesFromTheStartThroughTheTerminalOneAndThenEnds() throws Exception {
        scriptPartitionEnd(1);
        RemoteProto.ScenarioDefinition d = definition("c91").addSteps(startWorkloadStep()).addSteps(awaitSignalStep("go")).addSteps(witnessStep("end", "t", 0)).addSteps(awaitWorkloadStep()).build();
        String runId = runIdOf(createRun("k1", d));
        awaitPublished(runId);
        java.util.concurrent.CompletableFuture<List<RemoteProto.RunEvent>> live = java.util.concurrent.CompletableFuture.supplyAsync(() -> streamAll(runId, null));

        signalBarrier(runId, "go");
        backend.last().request();
        signal(runId);
        List<RemoteProto.RunEvent> events = live.get(60, TimeUnit.SECONDS);

        for (int i = 0; i < events.size(); i++) {
            assertThat(events.get(i).getSequence()).as("gap free from 1").isEqualTo(i + 1L);
        }
        assertThat(events.get(0).getStateChanged().getState()).as("the story starts at creation").isEqualTo(RemoteProto.RunState.RUN_STATE_CREATED);
        assertThat(events.stream().filter(e -> e.hasStateChanged()).map(e -> e.getStateChanged().getState()).toList())
                .contains(RemoteProto.RunState.RUN_STATE_RUNNING);
        assertThat(events.stream().filter(e -> e.hasBarrierSignalled()).map(e -> e.getBarrierSignalled().getName()).toList()).containsExactly("go");
        List<String> stepOne = events.stream().filter(e -> e.hasStepChanged() && e.getStepChanged().getPath().equals("2"))
                .map(e -> e.getStepChanged().getState().name()).toList();
        assertThat(stepOne).as("the await-signal step is seen going and then done, in that order").containsSubsequence("STEP_STATE_RUNNING", "STEP_STATE_COMPLETED");
        RemoteProto.RunEvent last = events.get(events.size() - 1);
        assertThat(last.hasTerminal()).as("the stream ends with the terminal event").isTrue();
        assertThat(events.stream().filter(RemoteProto.RunEvent::hasTerminal).count()).isEqualTo(1);
        assertThat(last.getTerminal().getOutcome()).isEqualTo(awaitTerminal(runId).getOutcome());
        assertThat(last.getTerminal().hasEvidence()).isTrue();
    }

    @Test
    void c92_aReaderThatReconnectsGetsExactlyTheEventsAfterItsCursorFromARetainedWindowAndALostOrFutureCursorIsNeverASilentSkip() throws IOException {
        startWithRunLimits(RunLimits.defaults().withMaxRunEvents(6));
        scriptPartitionEnd(1);
        String runId = runIdOf(createRun("k1", definition("c92").addSteps(witnessStep("a", "t", 0)).addSteps(witnessStep("b", "t", 0))
                .addSteps(witnessStep("c", "t", 0)).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build()));
        awaitPublished(runId);
        backend.last().request();
        signal(runId);
        awaitTerminal(runId);

        // The window holds the last six events; the start is gone, so a stream from the start says so.
        StatusRuntimeException lost = refusal(() -> streamAll(runId, null));
        assertThat(RemoteClient.kindOf(lost)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_OBSERVATION_LOST);
        long oldest = java.nio.ByteBuffer.wrap(RemoteClient.detailOf(lost).getOldestRetainedCursor().toByteArray()).getLong();
        assertThat(oldest).as("the oldest retained sequence").isGreaterThan(1);
        assertThat(java.nio.ByteBuffer.wrap(RemoteClient.detailOf(lost).getRequestedCursor().toByteArray()).getLong()).isLessThan(oldest);

        List<RemoteProto.RunEvent> window = streamAll(runId, oldest - 1);
        assertThat(window).hasSize(6).first().satisfies(e -> assertThat(e.getSequence()).isEqualTo(oldest));
        assertThat(window.get(window.size() - 1).hasTerminal()).isTrue();
        long cursor = window.get(2).getSequence();
        assertThat(streamAll(runId, cursor)).as("exactly what follows the cursor").isEqualTo(window.subList(3, window.size()));
        assertThat(streamAll(runId, window.get(window.size() - 1).getSequence())).as("nothing follows the terminal event").isEmpty();
        assertThat(refusedWith(() -> streamAll(runId, window.get(window.size() - 1).getSequence() + 1)))
                .as("a cursor beyond the last event was never issued").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> streamAll("run-nobody", null))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
    }

    @Test
    void c93_theHostBoundsTheStreamsOpenOnARunAndAdvertisesItsEventLimitsAndAFreedStreamIsAvailableAgain() throws Exception {
        startWithRunLimits(RunLimits.defaults().withMaxStreamsPerRun(1).withMaxRunEvents(50));
        RemoteProto.Limits limits = principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getLimits();
        assertThat(limits.getMaxRunEvents()).isEqualTo(50);
        assertThat(limits.getMaxStreamsPerRun()).isEqualTo(1);
        String runId = runIdOf(createRun("k1", definition("c93").addSteps(startWorkloadStep()).addSteps(awaitSignalStep("go")).addSteps(awaitWorkloadStep()).build()));
        awaitPublished(runId);

        java.util.Iterator<RemoteProto.RunEvent> held = principal.scenarios.streamRunEvents(
                RemoteProto.StreamRunEventsRequest.newBuilder().setRunId(runId).build());
        assertThat(held.next().getSequence()).isEqualTo(1);

        StatusRuntimeException over = refusal(() -> streamAll(runId, null));
        assertThat(RemoteClient.kindOf(over)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_RESOURCE_EXHAUSTED);
        assertThat(RemoteClient.detailOf(over).getRetryable()).as("retryable once a stream is released").isTrue();

        cancel(runId);
        // The held stream ends when the run does; only then is the slot free for another.
        while (held.hasNext()) {
            held.next();
        }
        assertThat(streamAll(runId, null)).isNotEmpty();
    }

    @Test
    void c94_aConsumerOfTheRunStreamFailsClosedOnAGapAnUnreadableTerminalEventAndAStreamThatEndedWithoutOneAndCountsWhatItDoesNotKnow() {
        RemoteReader reader = new RemoteReader();
        RemoteProto.RunOutcome passed = RemoteProto.RunOutcome.newBuilder().setKind(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_PASSED)
                .addAssertions(RemoteProto.AssertionOutcome.newBuilder().setName("a").setPassed(true)).build();
        RemoteProto.RunEvent created = RemoteProto.RunEvent.newBuilder().setSequence(1)
                .setStateChanged(RemoteProto.RunStateChanged.newBuilder().setState(RemoteProto.RunState.RUN_STATE_CREATED)).build();
        RemoteProto.RunEvent terminal = RemoteProto.RunEvent.newBuilder().setSequence(2)
                .setTerminal(RemoteProto.RunTerminal.newBuilder().setOutcome(passed)).build();

        RemoteReader.RunStreamReading ok = reader.runStream(List.of(created, terminal));
        assertThat(ok.result()).isEqualTo(RemoteReader.RunStreamResult.TERMINAL);
        assertThat(ok.outcome()).isEqualTo(passed);

        assertThat(reader.runStream(List.of(created)).result()).as("a stream that ended with no terminal event is no result")
                .isEqualTo(RemoteReader.RunStreamResult.INCOMPLETE);
        assertThat(reader.runStream(List.of(created, terminal.toBuilder().setSequence(3).build())).result()).as("a skipped sequence is lost evidence")
                .isEqualTo(RemoteReader.RunStreamResult.GAP);
        assertThat(reader.runStream(List.of(created, created)).result()).as("a repeated sequence").isEqualTo(RemoteReader.RunStreamResult.GAP);
        assertThat(reader.runStream(List.of(created, RemoteProto.RunEvent.newBuilder().setSequence(2)
                .setTerminal(RemoteProto.RunTerminal.getDefaultInstance()).build())).result())
                .as("a terminal event with no readable outcome fails closed").isEqualTo(RemoteReader.RunStreamResult.UNREADABLE_TERMINAL);

        RemoteProto.RunEvent future = RemoteProto.RunEvent.newBuilder().setSequence(2).build();
        RemoteProto.RunEvent terminal3 = terminal.toBuilder().setSequence(3).build();
        RemoteReader.RunStreamReading counted = reader.runStream(List.of(created, future, terminal3));
        assertThat(counted.result()).as("a body of a newer schema is ignored").isEqualTo(RemoteReader.RunStreamResult.TERMINAL);
        assertThat(counted.ignored()).as("but counted").isEqualTo(1);
        assertThat(reader.runStream(List.of(created, terminal, RemoteProto.RunEvent.newBuilder().setSequence(3).setStateChanged(
                RemoteProto.RunStateChanged.newBuilder().setState(RemoteProto.RunState.RUN_STATE_RUNNING)).build())).result())
                .as("nothing follows a terminal event").isEqualTo(RemoteReader.RunStreamResult.GAP);

        // The evidence reference: an unset or unknown answer is never read as a state.
        assertThat(reader.witnessAnswer(RemoteProto.WitnessReference.getDefaultInstance())).isEqualTo(RemoteReader.WitnessReading.UNRECOGNISED);
        assertThat(reader.witnessAnswer(RemoteProto.WitnessReference.newBuilder().setAnswerValue(99).build())).isEqualTo(RemoteReader.WitnessReading.UNRECOGNISED);
        assertThat(reader.witnessAnswer(RemoteProto.WitnessReference.newBuilder().setAnswer(RemoteProto.WitnessAnswerKind.WITNESS_ANSWER_KIND_PRESENT).build()))
                .isEqualTo(RemoteReader.WitnessReading.PRESENT);
        assertThat(reader.witnessAnswer(RemoteProto.WitnessReference.newBuilder().setAnswer(RemoteProto.WitnessAnswerKind.WITNESS_ANSWER_KIND_UNAVAILABLE).build()))
                .isEqualTo(RemoteReader.WitnessReading.UNAVAILABLE);
    }

    // ---- C95 .. C98: variants and definition provenance (D8-15, D8-19) -----------------------------------------------------

    private static RemoteProto.CompatibilityRequirementSpec clientMode(String mode) {
        return RemoteProto.CompatibilityRequirementSpec.newBuilder().setClientMode(RemoteProto.ClientModeRequirement.newBuilder().setMode(mode)).build();
    }

    private static RemoteProto.CompatibilityRequirementSpec apiVersions(Integer api, Integer min, Integer max) {
        RemoteProto.ApiVersionsRequirement.Builder b = RemoteProto.ApiVersionsRequirement.newBuilder();
        if (api != null) {
            b.setApiKey(api);
        }
        if (min != null) {
            b.setMin(min);
        }
        if (max != null) {
            b.setMax(max);
        }
        return RemoteProto.CompatibilityRequirementSpec.newBuilder().setApiVersions(b).build();
    }

    private static RemoteProto.CompatibilityRequirementSpec feature(String name, RemoteProto.FeatureRequirementState state) {
        return RemoteProto.CompatibilityRequirementSpec.newBuilder()
                .setFeature(RemoteProto.FeatureRequirement.newBuilder().setFeature(name).setState(state)).build();
    }

    private static RemoteProto.PremiseSpec observedVersion(int api, int min, int max) {
        return RemoteProto.PremiseSpec.newBuilder().setApiVersionObserved(
                RemoteProto.ApiVersionObservedPremise.newBuilder().setApiKey(api).setMin(min).setMax(max)).build();
    }

    private static RemoteProto.VariantSpec variant(String name, List<RemoteProto.CompatibilityRequirementSpec> applicability,
            RemoteProto.ScenarioStep... steps) {
        return RemoteProto.VariantSpec.newBuilder().setName(name).addAllApplicability(applicability).addAllSteps(List.of(steps)).build();
    }

    /** A complete variant whose preparation steps run before activating an external workload. */
    private static RemoteProto.VariantSpec workloadVariant(String name, List<RemoteProto.CompatibilityRequirementSpec> applicability,
            RemoteProto.ScenarioStep... preparation) {
        return variant(name, applicability, preparation).toBuilder()
                .addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build();
    }

    private static RemoteProto.ClientProfileSpec clientProfile(String... modes) {
        return RemoteProto.ClientProfileSpec.newBuilder().setLibrary("test").addAllModes(List.of(modes)).build();
    }

    /** A definition whose variant is chosen by the declared client mode: "classic" takes one witness step, "consumer" two. */
    private static RemoteProto.ScenarioDefinition.Builder byClientMode(String name, String declared) {
        RemoteProto.ScenarioDefinition.Builder d = definition(name)
                .addVariants(workloadVariant("classic", List.of(clientMode("classic")), witnessStep("c", "t", 0)))
                .addVariants(workloadVariant("consumer", List.of(clientMode("consumer")), witnessStep("g", "t", 0), witnessStep("g2", "t", 0)));
        return declared == null ? d : d.setClient(clientProfile(declared));
    }

    @Test
    void c95_aDefinitionWithVariantsThatCannotMeanOneThingIsRefusedBeforeAnyRunRecordOrClusterAndAValidOneAnswersWhatEachVariantNeeds() {
        scriptPartitionEnd(1);
        RemoteProto.ScenarioStep w = witnessStep("w", "t", 0);
        RemoteProto.VariantSpec classic = workloadVariant("classic", List.of(clientMode("classic")), w);
        Map<String, RemoteProto.ScenarioDefinition> invalid = new java.util.LinkedHashMap<>();
        invalid.put("shared steps next to variants", definition("n").addSteps(w).addVariants(classic).build());
        invalid.put("a repeated variant name", definition("n").addVariants(classic).addVariants(classic).build());
        invalid.put("an unnamed variant", definition("n").addVariants(workloadVariant("", List.of(clientMode("classic")), w)).build());
        invalid.put("an unset requirement", definition("n").addVariants(workloadVariant("v", List.of(RemoteProto.CompatibilityRequirementSpec.getDefaultInstance()), w)).build());
        invalid.put("an unset shared requirement", definition("n").addRequirements(RemoteProto.CompatibilityRequirementSpec.getDefaultInstance()).addVariants(classic).build());
        invalid.put("an API range with no key (0 is Produce)", definition("n").addVariants(workloadVariant("v", List.of(apiVersions(null, 1, 2)), w)).build());
        invalid.put("an API range with no lower bound", definition("n").addVariants(workloadVariant("v", List.of(apiVersions(0, null, 2)), w)).build());
        invalid.put("an inverted API range", definition("n").addVariants(workloadVariant("v", List.of(apiVersions(0, 5, 2)), w)).build());
        invalid.put("an unspecified feature state", definition("n").addVariants(workloadVariant("v",
                List.of(feature("f", RemoteProto.FeatureRequirementState.FEATURE_REQUIREMENT_STATE_UNSPECIFIED)), w)).build());
        invalid.put("a feature required both enabled and disabled", definition("n").addVariants(workloadVariant("v", List.of(
                feature("f", RemoteProto.FeatureRequirementState.FEATURE_REQUIREMENT_STATE_ENABLED),
                feature("f", RemoteProto.FeatureRequirementState.FEATURE_REQUIREMENT_STATE_DISABLED)), w)).build());
        invalid.put("a variant contradicting the shared requirements", definition("n")
                .addRequirements(feature("f", RemoteProto.FeatureRequirementState.FEATURE_REQUIREMENT_STATE_ENABLED))
                .addVariants(workloadVariant("v", List.of(feature("f", RemoteProto.FeatureRequirementState.FEATURE_REQUIREMENT_STATE_DISABLED)), w)).build());
        invalid.put("an unset premise", definition("n").addVariants(
                classic.toBuilder().addPremises(RemoteProto.PremiseSpec.getDefaultInstance())).build());
        invalid.put("a premise with an inverted range", definition("n").addVariants(classic.toBuilder().addPremises(observedVersion(0, 9, 3))).build());
        invalid.put("a variant step the engine refuses", definition("n").addVariants(workloadVariant("v", List.of(clientMode("classic")), barrierStep("go"))).build());
        invalid.put("a client profile with a blank mode", definition("n").setClient(clientProfile("")).addVariants(classic).build());
        RemoteProto.ScenarioDefinition noWorkloadClient = definition("n").setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setNone(com.google.protobuf.Empty.getDefaultInstance()))
                .setClient(clientProfile("classic")).addVariants(variant("classic", List.of(clientMode("classic")), w)).build();
        invalid.put("a client profile with no external workload to be the client of", noWorkloadClient);
        RemoteProto.ScenarioDefinition missingLifecycle = definition("n").setClient(clientProfile("classic"))
                .addVariants(classic).addVariants(variant("consumer", List.of(clientMode("consumer")), w)).build();
        invalid.put("even an unselected variant must declare its lifecycle", missingLifecycle);
        for (Map.Entry<String, RemoteProto.ScenarioDefinition> entry : invalid.entrySet()) {
            assertThat(refusedWith(() -> principal.scenarios.validateScenario(validating(entry.getValue()))))
                    .as("validating: " + entry.getKey()).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
            assertThat(refusedWith(() -> createRun("bad", entry.getValue())))
                    .as("creating: " + entry.getKey()).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        }

        assertThat(refusal(() -> principal.scenarios.validateScenario(validating(noWorkloadClient))).getMessage())
                .contains("a client profile describes the external workload's client");
        assertThat(refusal(() -> principal.scenarios.validateScenario(validating(missingLifecycle))).getMessage())
                .contains("variant 'consumer'", "requires explicit StartWorkload and AwaitWorkload");

        RemoteProto.ScenarioDefinition valid = byClientMode("c95", "classic")
                .addVariants(workloadVariant("plain", List.of(clientMode("plain"))))
                .build();
        RemoteProto.ValidateScenarioResponse answer = principal.scenarios.validateScenario(validating(valid));
        assertThat(answer.getVariantsList()).extracting(RemoteProto.VariantCapabilities::getVariant).containsExactly("classic", "consumer", "plain");
        assertThat(answer.getVariants(0).getRequiredCapabilityIdsList()).contains("state.inspection", "state.read.partition-offsets");
        assertThat(answer.getVariants(2).getRequiredCapabilityIdsList()).as("a lifecycle-only variant needs only what the assertions need")
                .doesNotContain("state.read.partition-offsets");
        assertThat(answer.getRequiredCapabilityIdsList()).as("the union over every variant").contains("state.read.partition-offsets", "observation.events");
        assertThat(backend.sessions).as("no cluster was provisioned for any of them").isEmpty();
    }

    @Test
    void c96_aRunOfADefinitionWithVariantsRunsExactlyTheVariantTheCompatibilityEstablishesAndRecordsTheSelection() throws Exception {
        backend.compatibilityPresented = true;
        scriptPartitionEnd(1);
        String runId = runIdOf(createRun("k1", byClientMode("c96", "classic").build()));
        awaitPublished(runId);
        java.util.concurrent.CompletableFuture<List<RemoteProto.RunEvent>> live = java.util.concurrent.CompletableFuture.supplyAsync(() -> streamAll(runId, null));
        backend.last().request();
        signal(runId);
        RemoteProto.Run done = awaitTerminal(runId);

        assertThat(RUNS.isRunPass(done)).as(done.toString()).isTrue();
        assertThat(stepStates(done).keySet()).as("only the selected variant's steps are the run's steps").containsExactly("1", "2", "3");
        assertThat(backend.stateReads.get()).as("the other variant's two witnesses were never read").isEqualTo(1);
        assertThat(done.getSelection().getVariant()).isEqualTo("classic");
        assertThat(done.getSelection().getEvidenceList()).anyMatch(line -> line.contains("client mode classic"));
        assertThat(done.getSelection().getRequiredCapabilityIdsList()).contains("state.read.partition-offsets");
        assertThat(getRun(runId).getSelection()).as("as immutable as the outcome").isEqualTo(done.getSelection());
        List<RemoteProto.RunEvent> events = live.get(60, TimeUnit.SECONDS);
        assertThat(events.get(events.size() - 1).getTerminal().getSelection()).as("on the terminal event as well").isEqualTo(done.getSelection());

        // The other mode takes the other variant.
        String other = runIdOf(createRun("k2", byClientMode("c96b", "consumer").build()));
        awaitPublished(other);
        backend.last().request();
        signal(other);
        RemoteProto.Run consumer = awaitTerminal(other);
        assertThat(consumer.getSelection().getVariant()).isEqualTo("consumer");
        assertThat(stepStates(consumer).keySet()).containsExactly("1", "2", "3", "4");

        // No variant applying, two applying and an undecided selection are runs that end so, never a run of some variant.
        RemoteProto.Run none = awaitTerminal(runIdOf(createRun("k3", byClientMode("c96c", "streams").build())));
        RemoteProto.Run two = awaitTerminal(runIdOf(createRun("k4", definition("c96d")
                .addVariants(workloadVariant("a", List.of())).addVariants(workloadVariant("b", List.of())).build())));
        RemoteProto.Run undecided = awaitTerminal(runIdOf(createRun("k5", byClientMode("c96e", null).build())));
        assertThat(none.getOutcome().getKind()).as("none applies").isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INAPPLICABLE);
        assertThat(two.getOutcome().getKind()).as("two apply").isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
        assertThat(undecided.getOutcome().getKind()).as("undecided").isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSUPPORTED);
        for (RemoteProto.Run run : List.of(none, two, undecided)) {
            assertThat(run.hasSelection()).as("selected nothing: " + run.getOutcome().getDetail()).isFalse();
        }
    }

    @Test
    void c97_aVariantsRuntimePremiseIsJudgedOnTheCompleteTraceAndAViolatedOneEndsTheRunInvalid() {
        backend.compatibilityPresented = true;
        RemoteProto.ScenarioDefinition holds = definition("c97").addVariants(
                workloadVariant("v", List.of()).toBuilder().addPremises(observedVersion(0, 9, 9))).build();
        String ok = runIdOf(createRun("k1", holds));
        awaitPublished(ok);
        backend.last().request();
        signal(ok);
        assertThat(RUNS.isRunPass(awaitTerminal(ok))).as("the traffic satisfies the premise").isTrue();

        RemoteProto.ScenarioDefinition broken = definition("c97b").addVariants(
                workloadVariant("v", List.of()).toBuilder().addPremises(observedVersion(0, 100, 100))).build();
        String bad = runIdOf(createRun("k2", broken));
        awaitPublished(bad);
        backend.last().request();
        signal(bad);
        RemoteProto.Run done = awaitTerminal(bad);
        assertThat(done.getOutcome().getKind()).as(done.toString()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
        assertThat(RUNS.isRunPass(done)).isFalse();
        assertThat(done.getSelection().getVariant()).as("the selection is still recorded: the variant ran").isEqualTo("v");
    }

    @Test
    void c98_everyRunStatesWhatItIsARunOfAndTheRevisionIsPartOfTheIdentityForIdempotency() {
        scriptPartitionEnd(1);
        RemoteProto.FragmentDecl observe = RemoteProto.FragmentDecl.newBuilder().setName("observe")
                .addParameters(stringParameter("tag", "[a-z0-9]+", null)).addSteps(witnessStep("seen-${tag}", "t", 0)).build();
        RemoteProto.FragmentDecl unused = RemoteProto.FragmentDecl.newBuilder().setName("unused").addSteps(witnessStep("never", "t", 0)).build();
        RemoteProto.ScenarioDefinition.Builder d = definition("c98").setRevision("rev-7")
                .addParameters(stringParameter("topic", "[a-z]+", "t")).addParameters(integerParameter("n", 1, 9))
                .putArguments("n", "4")
                .addFragments(observe).addFragments(unused)
                .addSteps(witnessStep("top-${topic}", "${topic}", 0)).addSteps(invoke("observe", Map.of("tag", "a${n}"))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep());
        String runId = runIdOf(createRun("k1", d.build()));
        RemoteProto.DefinitionProvenance created = getRun(runId).getProvenance();

        assertThat(created.getDigest()).matches("sha-256:[0-9a-f]{64}");
        assertThat(created.getSchemaVersion()).isEqualTo(1);
        assertThat(created.getName()).isEqualTo("c98");
        assertThat(created.getRevision()).isEqualTo("rev-7");
        assertThat(created.getParametersMap()).as("what every parameter was bound to, defaults included").containsExactlyInAnyOrderEntriesOf(Map.of("topic", "t", "n", "4"));
        assertThat(created.getRequiredCapabilityIdsList()).contains("state.read.partition-offsets", "observation.events");

        awaitPublished(runId);
        backend.last().request();
        signal(runId);
        assertThat(awaitTerminal(runId).getProvenance()).as("fixed when the run is created, as immutable as its id").isEqualTo(created);

        RemoteProto.ScenarioDefinition reordered = d.clone().clearFragments().addFragments(unused).addFragments(observe).build();
        String same = runIdOf(createRun("k1", reordered));
        assertThat(same).as("the same meaning is the same run").isEqualTo(runId);
        String again = runIdOf(createRun("k2", reordered));
        assertThat(getRun(again).getProvenance().getDigest()).as("equal meanings have equal digests").isEqualTo(created.getDigest());
        String different = runIdOf(createRun("k3", d.clone().clearAssertions().addAssertions(produceAtLeast(2)).build()));
        assertThat(getRun(different).getProvenance().getDigest()).as("a different meaning has a different one").isNotEqualTo(created.getDigest());
        assertThat(refusedWith(() -> createRun("k1", d.clone().setRevision("rev-8").build())))
                .as("the revision is part of the identity").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
        String revised = runIdOf(createRun("k4", d.clone().setRevision("rev-8").build()));
        assertThat(getRun(revised).getProvenance().getDigest()).as("and of the digest").isNotEqualTo(created.getDigest());
    }

    // ---- C99 .. C102: mutation and witness steps and evidence assertions (D8-11, D8-12, D7-10 to D7-14) ---------------------------------

    private static RemoteProto.ScenarioStep mutation(RemoteProto.MutateStep.Builder mutation) {
        return RemoteProto.ScenarioStep.newBuilder().setMutate(mutation).build();
    }

    private static RemoteProto.ScenarioStep createTopic(String topic, int partitions) {
        return mutation(RemoteProto.MutateStep.newBuilder().setCreateTopic(RemoteProto.CreateTopicMutation.newBuilder()
                .setTopic(RemoteProto.TopicSpec.newBuilder().setName(topic).setPartitions(partitions))));
    }

    private static RemoteProto.TopicPartitionRef tp(String topic, int partition) {
        return RemoteProto.TopicPartitionRef.newBuilder().setTopic(topic).setPartition(partition).build();
    }

    private static RemoteProto.ScenarioStep witnessAfter(String name, String topic, int partition) {
        return witnessStep(name, topic, partition).toBuilder().setWitness(
                witnessStep(name, topic, partition).getWitness().toBuilder().setTiming(RemoteProto.WitnessTiming.WITNESS_TIMING_AFTER_WORKLOAD)).build();
    }

    private static RemoteProto.ScenarioStep witnessQuery(String name, RemoteProto.StateQuery query, RemoteProto.StateGuarantee minimum) {
        return RemoteProto.ScenarioStep.newBuilder().setWitness(RemoteProto.WitnessStep.newBuilder().setName(name).setQuery(query)
                .setMinimum(minimum).setTiming(RemoteProto.WitnessTiming.WITNESS_TIMING_AFTER_WORKLOAD)).build();
    }

    private static RemoteProto.StateQuery logQuery(String topic, int partition) {
        return RemoteProto.StateQuery.newBuilder().setLog(RemoteProto.LogReadQuery.newBuilder().setPartition(tp(topic, partition)).setMaxRecords(10)
                .setIsolation(RemoteProto.ReadIsolation.READ_ISOLATION_READ_COMMITTED)).build();
    }

    private static RemoteProto.ScenarioAssertion count(Integer api, RemoteProto.CountTarget target, RemoteProto.CountComparison comparison, Long expected) {
        RemoteProto.CountAssertion.Builder b = RemoteProto.CountAssertion.newBuilder().setTarget(target).setComparison(comparison);
        if (api != null) {
            b.setApiKey(api);
        }
        if (expected != null) {
            b.setExpected(expected);
        }
        return RemoteProto.ScenarioAssertion.newBuilder().setCount(b).build();
    }

    /** Absence (#525, S19b): a count of exactly zero, of the requests of the API or, with an error code, of the responses that report it. */
    private static RemoteProto.ScenarioAssertion neverObserved(Integer api, Integer error) {
        RemoteProto.CountAssertion.Builder b = RemoteProto.CountAssertion.newBuilder().setComparison(RemoteProto.CountComparison.COUNT_COMPARISON_EXACTLY).setExpected(0)
                .setTarget(error == null ? RemoteProto.CountTarget.COUNT_TARGET_REQUESTS : RemoteProto.CountTarget.COUNT_TARGET_RESPONSES);
        if (api != null) {
            b.setApiKey(api);
        }
        if (error != null) {
            b.setErrorCode(error);
        }
        return RemoteProto.ScenarioAssertion.newBuilder().setCount(b).build();
    }

    private static RemoteProto.ScenarioAssertion observedOrder(int... apis) {
        RemoteProto.ObservedOrderAssertion.Builder b = RemoteProto.ObservedOrderAssertion.newBuilder();
        for (int api : apis) {
            b.addApiKeys(api);
        }
        return RemoteProto.ScenarioAssertion.newBuilder().setObservedOrder(b).build();
    }

    private static RemoteProto.StateInvariantSpec endOffset(String witness, String topic, int partition, RemoteProto.StateComparison comparison, Long value) {
        RemoteProto.EndOffsetInvariant.Builder b = RemoteProto.EndOffsetInvariant.newBuilder().setWitness(witness).setPartition(tp(topic, partition)).setComparison(comparison);
        if (value != null) {
            b.setValue(value);
        }
        return RemoteProto.StateInvariantSpec.newBuilder().setEndOffset(b).build();
    }

    private static RemoteProto.ScenarioAssertion stateInvariant(String name, RemoteProto.StateInvariantSpec... invariants) {
        return RemoteProto.ScenarioAssertion.newBuilder().setStateInvariant(
                RemoteProto.StateInvariantAssertion.newBuilder().setName(name).addAllInvariants(List.of(invariants))).build();
    }

    private static RemoteProto.WorkloadReport report(String identity, int sends) {
        return RemoteProto.WorkloadReport.newBuilder().setSemantics(RemoteProto.DeliverySemantics.DELIVERY_SEMANTICS_AT_LEAST_ONCE)
                .addRecords(RemoteProto.ReportedRecord.newBuilder().setIdentity(identity).setPartition(tp("t", 0)).setSends(sends).setAcknowledged(true)).build();
    }

    private RemoteProto.Run signalWith(String runId, RemoteProto.WorkloadReport report) {
        return signalRun(signalOf(runId).setUntypedCompletion(RemoteProto.UntypedCompletion.newBuilder().setReport(report))).getRun();
    }

    private RemoteProto.Run runToEnd(String key, RemoteProto.ScenarioDefinition definition) {
        String runId = runIdOf(createRun(key, definition));
        awaitPublished(runId);
        backend.last().request();
        signal(runId);
        return awaitTerminal(runId);
    }

    private static final RemoteProto.CountTarget REQUESTS = RemoteProto.CountTarget.COUNT_TARGET_REQUESTS;
    private static final RemoteProto.CountComparison AT_LEAST = RemoteProto.CountComparison.COUNT_COMPARISON_AT_LEAST;
    private static final RemoteProto.CountComparison EXACTLY = RemoteProto.CountComparison.COUNT_COMPARISON_EXACTLY;
    private static final RemoteProto.StateComparison STATE_EXACTLY = RemoteProto.StateComparison.STATE_COMPARISON_EXACTLY;

    @Test
    void c99_mutationAndWitnessStepsAndEvidenceAssertionsThatCannotMeanOneThingAreRefusedBeforeAnyRunRecordOrClusterAndAValidDefinitionAnswersWhatItNeeds() {
        backend.mutationsAdvertised = true;
        scriptPartitionEnd(1);
        RemoteProto.ScenarioStep w = witnessAfter("w", "t", 0);
        RemoteProto.StateQuery offsets = RemoteProto.StateQuery.newBuilder().setPartitionOffsets(
                RemoteProto.PartitionOffsetsQuery.newBuilder().addPartitions(tp("t", 0))).build();
        Map<String, RemoteProto.ScenarioDefinition> invalid = new java.util.LinkedHashMap<>();
        invalid.put("an unset mutation kind", definition("n").addSteps(mutation(RemoteProto.MutateStep.newBuilder())).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("a topic expanded to one partition", definition("n").addSteps(mutation(RemoteProto.MutateStep.newBuilder().setExpandPartitions(
                RemoteProto.ExpandPartitionsMutation.newBuilder().setTopic("t").setPartitions(1)))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("an expansion with no partition count", definition("n").addSteps(mutation(RemoteProto.MutateStep.newBuilder().setExpandPartitions(
                RemoteProto.ExpandPartitionsMutation.newBuilder().setTopic("t")))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("a broker removal naming no broker", definition("n").addSteps(mutation(RemoteProto.MutateStep.newBuilder().setRemoveBroker(
                RemoteProto.RemoveBrokerMutation.newBuilder()))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("a leader move to no broker", definition("n").addSteps(mutation(RemoteProto.MutateStep.newBuilder().setMoveLeader(
                RemoteProto.MoveLeaderMutation.newBuilder().setPartition(tp("t", 0))))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("a topic created with no name", definition("n").addSteps(createTopic("", 1)).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("a witness with partitions and a query", definition("n").addSteps(RemoteProto.ScenarioStep.newBuilder().setWitness(
                RemoteProto.WitnessStep.newBuilder().setName("w").addPartitions(tp("t", 0)).setQuery(offsets)
                        .setMinimum(RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED).setTiming(RemoteProto.WitnessTiming.WITNESS_TIMING_AFTER_WORKLOAD)).build()).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("a witness with a query and no stated minimum", definition("n").addSteps(RemoteProto.ScenarioStep.newBuilder().setWitness(
                RemoteProto.WitnessStep.newBuilder().setName("w").setQuery(offsets).setTiming(RemoteProto.WitnessTiming.WITNESS_TIMING_AFTER_WORKLOAD)).build()).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("an unset assertion kind", definition("n").addAssertions(RemoteProto.ScenarioAssertion.getDefaultInstance()).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("a count with no target", definition("n").addAssertions(count(0, RemoteProto.CountTarget.COUNT_TARGET_UNSPECIFIED, AT_LEAST, 1L)).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("a count with no comparison", definition("n").addAssertions(count(0, REQUESTS, RemoteProto.CountComparison.COUNT_COMPARISON_UNSPECIFIED, 1L)).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("a count with no expected value (0 is a claim)", definition("n").addAssertions(count(0, REQUESTS, AT_LEAST, null)).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("a count with no API (0 is Produce)", definition("n").addAssertions(count(null, REQUESTS, AT_LEAST, 1L)).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("a never-observed with no API", definition("n").addAssertions(neverObserved(null, null)).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("an empty observed order", definition("n").addAssertions(observedOrder()).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("a recovery with no bound", definition("n").addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setRecovery(
                RemoteProto.RecoveryAssertion.newBuilder().setRuleId("r1").setApiKey(0)).build()).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("a state invariant with no invariants", definition("n").addAssertions(stateInvariant("empty")).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("an unset state invariant", definition("n").addAssertions(stateInvariant("unset", RemoteProto.StateInvariantSpec.getDefaultInstance())).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("an end offset with no value (0 is a claim)", definition("n").addSteps(w).addAssertions(stateInvariant("no value", endOffset("w", "t", 0, STATE_EXACTLY, null))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("an end offset with no comparison", definition("n").addSteps(w).addAssertions(stateInvariant("no comparison",
                endOffset("w", "t", 0, RemoteProto.StateComparison.STATE_COMPARISON_UNSPECIFIED, 1L))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        invalid.put("an assertion reading the workload report with no external workload", definition("n").setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setNone(com.google.protobuf.Empty.getDefaultInstance())).clearAssertions()
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setFaultEffectiveness(RemoteProto.FaultEffectivenessAssertion.newBuilder().addRules("r1"))).build());
        invalid.put("a no-loss assertion naming no log witness", definition("n").addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setNoLoss(
                RemoteProto.NoLossAssertion.getDefaultInstance())).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        for (Map.Entry<String, RemoteProto.ScenarioDefinition> entry : invalid.entrySet()) {
            assertThat(refusedWith(() -> principal.scenarios.validateScenario(validating(entry.getValue()))))
                    .as("validating: " + entry.getKey()).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
            assertThat(refusedWith(() -> createRun("bad", entry.getValue())))
                    .as("creating: " + entry.getKey()).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        }

        RemoteProto.ScenarioDefinition valid = definition("c99").addSteps(createTopic("u", 1)).addSteps(w)
                .addSteps(witnessQuery("log", logQuery("t", 0), RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER))
                .addAssertions(count(0, REQUESTS, AT_LEAST, 1L))
                .addAssertions(stateInvariant("end", endOffset("w", "t", 0, STATE_EXACTLY, 1L))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build();
        assertThat(principal.scenarios.validateScenario(validating(valid)).getRequiredCapabilityIdsList())
                .contains("cluster.mutation", "cluster.mutation.create-topic", "state.read.partition-offsets", "state.read.log",
                        "state.guarantee.at-least-frontier", "observation.events");
        assertThat(backend.sessions).as("no cluster was provisioned for any of them").isEmpty();
        assertThat(backend.mutationsApplied).isEmpty();
    }

    @Test
    void c100_aRunThatMutatesTheClusterTakesAWitnessAndJudgesCountsOrderAbsenceAndStateInvariantsPassesFailsConclusivelyAndIsInvalidForAWitnessNoStepTook() {
        backend.mutationsAdvertised = true;
        scriptPartitionEnd(1);
        RemoteProto.ScenarioDefinition.Builder base = definition("c100").addSteps(createTopic("u", 1)).addSteps(witnessAfter("ends", "t", 0)).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep());
        RemoteProto.ScenarioDefinition passing = base.clone()
                .addAssertions(count(0, REQUESTS, AT_LEAST, 1L))
                .addAssertions(neverObserved(1, null))
                .addAssertions(observedOrder(0))
                .addAssertions(stateInvariant("end of t-0", endOffset("ends", "t", 0, STATE_EXACTLY, 1L))).build();
        RemoteProto.Run done = runToEnd("k1", passing);

        assertThat(RUNS.isRunPass(done)).as(done.toString()).isTrue();
        assertThat(done.getOutcome().getAssertionsList()).hasSize(5).allMatch(RemoteProto.AssertionOutcome::getPassed);
        assertThat(done.getOutcome().getAssertionsList()).extracting(RemoteProto.AssertionOutcome::getName).contains("end of t-0");
        assertThat(backend.mutationsApplied).as("the mutation was applied exactly once").hasSize(1);
        assertThat(done.getEvidence().getWitnessesList()).extracting(RemoteProto.WitnessReference::getName).containsExactly("ends");

        Map<String, RemoteProto.ScenarioDefinition> falsified = new java.util.LinkedHashMap<>();
        falsified.put("a count that is not exact", base.clone().addAssertions(count(0, REQUESTS, EXACTLY, 5L)).build());
        falsified.put("an absence that is false", base.clone().addAssertions(neverObserved(0, null)).build());
        falsified.put("an end offset that is not the state", base.clone().addAssertions(stateInvariant("end", endOffset("ends", "t", 0, STATE_EXACTLY, 7L))).build());
        int key = 2;
        for (Map.Entry<String, RemoteProto.ScenarioDefinition> entry : falsified.entrySet()) {
            RemoteProto.Run failed = runToEnd("k" + key++, entry.getValue());
            assertThat(failed.getOutcome().getKind()).as(entry.getKey() + ": " + failed).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED);
            assertThat(failed.getOutcome().getAssertionsList()).as(entry.getKey()).anyMatch(a -> !a.getPassed());
            assertThat(RUNS.isRunPass(failed)).isFalse();
        }

        RemoteProto.Run ghost = runToEnd("k9", base.clone().addAssertions(
                stateInvariant("ghost", endOffset("ghost", "t", 0, STATE_EXACTLY, 1L))).build());
        assertThat(ghost.getOutcome().getKind()).as("a witness no step took: " + ghost).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
        assertThat(RUNS.isRunPass(ghost)).isFalse();
    }

    // ---- S18: generic coordinator, transaction-state and group-state invariants ----

    /** What the scripted backend shows: the placement of the group and the transaction at each topology read, the transaction's state and the group's members. */
    private static final class ScriptedStateWorld {
        final java.util.concurrent.atomic.AtomicInteger topologyReads = new java.util.concurrent.atomic.AtomicInteger();
        volatile int[][] placements = {{1, 0}, {1, 1}};
        volatile boolean transactionOpen;
        volatile List<String> members = List.of("m1");
    }

    private void scriptStateWorld(ScriptedStateWorld world) {
        backend.statesAdvertised = true;
        backend.stateScript = request -> {
            if (request.query() instanceof StateQuery.Topology query) {
                int read = world.topologyReads.incrementAndGet();
                int[] shown = world.placements[Math.min(read, world.placements.length) - 1];
                return snapshot(query, new StateValue.TopologyValue(List.of(0, 1), List.of(), List.of(new StateValue.GroupCoordinator("g", shown[0])),
                        List.of(new StateValue.TransactionCoordinator("txn", shown[1]))), OptionalLong.of(read), ConsistencyGuarantee.AT_LEAST_FRONTIER);
            }
            if (request.query() instanceof StateQuery.TransactionState query) {
                var value = world.transactionOpen
                        ? new StateValue.TransactionStateValue("txn", true, "Ongoing", 7, 0, 60_000, OptionalLong.of(5), List.of(T0))
                        : new StateValue.TransactionStateValue("txn", true, "CompleteAbort", 7, 1, 60_000, OptionalLong.empty(), List.of());
                return snapshot(query, value, OptionalLong.empty(), ConsistencyGuarantee.UNORDERED);
            }
            StateQuery.GroupState query = (StateQuery.GroupState) request.query();
            return snapshot(query, new StateValue.GroupStateValue("g", true, "Stable", 1,
                    world.members.stream().map(m -> new StateValue.GroupMemberState(m, java.util.Optional.empty(), Map.of())).toList(), java.util.Optional.empty()),
                    OptionalLong.of(10), ConsistencyGuarantee.AT_LEAST_FRONTIER);
        };
    }

    private static RemoteProto.ScenarioStep topologyWitness(String name) {
        return witnessQuery(name, RemoteProto.StateQuery.newBuilder().setTopology(RemoteProto.TopologyQuery.newBuilder().addGroups("g").addTransactionalIds("txn")).build(),
                RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER);
    }

    /** The witnesses the facts are read from: the topology at three frontiers, the transaction's state and the group's members. */
    private RemoteProto.ScenarioDefinition.Builder stateWorldDefinition(String name) {
        return definition(name).clearAssertions().addSteps(topologyWitness("before")).addSteps(topologyWitness("after")).addSteps(topologyWitness("after2"))
                .addSteps(witnessQuery("closed", RemoteProto.StateQuery.newBuilder().setTransactionState(RemoteProto.TransactionStateQuery.newBuilder().setTransactionalId("txn")).build(),
                        RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED))
                .addSteps(witnessQuery("now", RemoteProto.StateQuery.newBuilder().setGroupState(RemoteProto.GroupStateQuery.newBuilder().setGroup("g")).build(),
                        RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER))
                .addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep());
    }

    private static RemoteProto.ScenarioAssertion genericInvariant(String name, RemoteProto.StateInvariantSpec.Builder spec) {
        return stateInvariant(name, spec.build());
    }

    private static RemoteProto.StateInvariantSpec.Builder coordinatorIs(RemoteProto.CoordinatorKind kind, String key, int broker, String... witnesses) {
        return RemoteProto.StateInvariantSpec.newBuilder().setCoordinatorIs(RemoteProto.CoordinatorIsInvariant.newBuilder().setKind(kind).setKey(key).setBroker(broker).addAllWitnesses(List.of(witnesses)));
    }

    /** One assertion for each fact, in the generic form. */
    private static List<RemoteProto.ScenarioAssertion> genericFacts() {
        return List.of(
                genericInvariant("group placement", coordinatorIs(RemoteProto.CoordinatorKind.COORDINATOR_KIND_GROUP, "g", 1, "before", "after")),
                genericInvariant("transaction placement", coordinatorIs(RemoteProto.CoordinatorKind.COORDINATOR_KIND_TRANSACTION, "txn", 1, "after", "after2")),
                genericInvariant("coordinator moved", RemoteProto.StateInvariantSpec.newBuilder().setCoordinatorChanged(RemoteProto.CoordinatorChangedInvariant.newBuilder()
                        .setKind(RemoteProto.CoordinatorKind.COORDINATOR_KIND_TRANSACTION).setKey("txn").setBefore("before").setAfter("after"))),
                genericInvariant("transaction closed", RemoteProto.StateInvariantSpec.newBuilder().setTransactionResolved(RemoteProto.TransactionResolvedInvariant.newBuilder()
                        .setWitness("closed").setTransactionalId("txn").setResolution(RemoteProto.TransactionResolution.TRANSACTION_RESOLUTION_ABORTED))),
                genericInvariant("members", RemoteProto.StateInvariantSpec.newBuilder().setGroupMembers(RemoteProto.GroupMembersInvariant.newBuilder().setGroup("g").setWitness("now")
                        .setCount(1).setRelation(RemoteProto.MembershipRelation.MEMBERSHIP_RELATION_ANY))));
    }

    private RemoteProto.CreateRunRequest.Builder stateWorldRun(String key, RemoteProto.ScenarioDefinition definition) {
        return RemoteProto.CreateRunRequest.newBuilder().setIdempotencyKey(key).setDefinition(definition).addAllRequiredFeatures(hostFeatures()).setTarget(target("scripted").build());
    }

    private RemoteProto.Run runStateWorld(String key, RemoteProto.ScenarioDefinition definition) {
        String runId = runIdOf(principal.scenarios.createRun(stateWorldRun(key, definition).build()));
        awaitPublished(runId);
        backend.last().request();
        signal(runId);
        return awaitTerminal(runId);
    }

    private static final Map<String, java.util.function.Consumer<ScriptedStateWorld>> FALSIFIED_STATES = new java.util.LinkedHashMap<>();
    static {
        FALSIFIED_STATES.put("group placement", w -> w.placements = new int[][] {{1, 0}, {0, 1}});
        FALSIFIED_STATES.put("coordinator moved", w -> w.placements = new int[][] {{1, 1}, {1, 1}});
        FALSIFIED_STATES.put("transaction closed", w -> w.transactionOpen = true);
        FALSIFIED_STATES.put("members", w -> w.members = List.of("m1", "m2"));
    }

    @Test
    void c263_theCoordinatorTransactionAndGroupFactsAreGenericInvariantsJudgedPassedFailedOrInvalidFromTheWitnessesAndTheFeatureIsNegotiated() {
        assertThat(hostFeatures()).contains("scenario.state-invariants.v1");
        scriptStateWorld(new ScriptedStateWorld());
        // the facts hold: the group stays on broker 1, the transaction coordinator moved from 0 to 1, the transaction is closed, one member is stable
        var base = stateWorldDefinition("c263");
        genericFacts().forEach(base::addAssertions);
        var passed = runStateWorld("k1", base.build());
        assertThat(RUNS.isRunPass(passed)).as(passed.toString()).isTrue();
        assertThat(passed.getOutcome().getAssertionsList()).hasSize(5).allMatch(RemoteProto.AssertionOutcome::getPassed);

        // each fact is falsified by the state, and each falsification is a failure of that assertion alone
        int key = 2;
        for (var entry : FALSIFIED_STATES.entrySet()) {
            var changed = new ScriptedStateWorld();
            entry.getValue().accept(changed);
            scriptStateWorld(changed);
            var failed = runStateWorld("k" + key++, base.build().toBuilder().setName("c263-" + entry.getKey().replace(' ', '-')).build());
            assertThat(failed.getOutcome().getKind()).as(entry.getKey() + ": " + failed).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED);
            assertThat(RUNS.isRunPass(failed)).isFalse();
            assertThat(failed.getOutcome().getAssertionsList()).filteredOn(a -> !a.getPassed()).extracting(RemoteProto.AssertionOutcome::getName).contains(entry.getKey());
        }

        // a witness no step took is evidence that is not there: INVALID, never a pass
        scriptStateWorld(new ScriptedStateWorld());
        var ghost = runStateWorld("k9", stateWorldDefinition("c263-ghost")
                .addAssertions(genericInvariant("ghost", coordinatorIs(RemoteProto.CoordinatorKind.COORDINATOR_KIND_GROUP, "g", 1, "ghost"))).build());
        assertThat(ghost.getOutcome().getKind()).as(ghost.toString()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
        // witnesses read the wrong way round are no placement across a window: INVALID
        scriptStateWorld(new ScriptedStateWorld());
        var reversed = runStateWorld("k10", stateWorldDefinition("c263-reversed")
                .addAssertions(genericInvariant("reversed", coordinatorIs(RemoteProto.CoordinatorKind.COORDINATOR_KIND_GROUP, "g", 1, "after", "before"))).build());
        assertThat(reversed.getOutcome().getKind()).as(reversed.toString()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);

        // a client that does not list the feature cannot create the run: a host without it could not read the invariant
        var without = stateWorldRun("k11", base.build().toBuilder().setName("c263-nofeature").build()).clearRequiredFeatures()
                .addAllRequiredFeatures(hostFeatures().stream().filter(f -> !f.equals("scenario.state-invariants.v1")).toList()).build();
        assertThat(refusedWith(() -> principal.scenarios.createRun(without))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        // a claim that leaves out what it states is refused, never read as zero
        var noBroker = stateWorldDefinition("c263-nobroker").addAssertions(genericInvariant("no broker", RemoteProto.StateInvariantSpec.newBuilder()
                .setCoordinatorIs(RemoteProto.CoordinatorIsInvariant.newBuilder().setKind(RemoteProto.CoordinatorKind.COORDINATOR_KIND_GROUP).setKey("g").addWitnesses("before")))).build();
        assertThat(refusedWith(() -> principal.scenarios.createRun(stateWorldRun("k12", noBroker).build()))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
    }

    @Test
    void c264_theFiveFactsTheRetiredSpecialisedOraclesStatedAreJudgedOverTheWireAsThoseOraclesJudgedThemAndNoRetiredKindIsAccepted() {
        // the verdicts the specialised oracles gave, state by state, are the expectations: the run ends the way it did and exactly the assertion of the
        // falsified fact fails, with the other four passing (names in the order the definition states them)
        var names = List.of("group placement", "transaction placement", "coordinator moved", "transaction closed", "members");
        java.util.Map<String, java.util.function.Consumer<ScriptedStateWorld>> states = new java.util.LinkedHashMap<>();
        states.put("holds", w -> { });
        states.putAll(FALSIFIED_STATES);
        int key = 1;
        for (var state : states.entrySet()) {
            var world = new ScriptedStateWorld();
            state.getValue().accept(world);
            scriptStateWorld(world);
            var definition = stateWorldDefinition("c264-" + key);
            genericFacts().forEach(definition::addAssertions);
            var run = runStateWorld("c264-" + key++, definition.build());
            var outcomes = run.getOutcome().getAssertionsList().stream().filter(a -> names.contains(a.getName())).toList();
            assertThat(outcomes).as(state.getKey()).extracting(RemoteProto.AssertionOutcome::getName).containsExactlyElementsOf(names);
            if (state.getKey().equals("holds")) {
                assertThat(run.getOutcome().getKind()).as(state.getKey()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_PASSED);
                assertThat(outcomes).as(state.getKey()).allMatch(RemoteProto.AssertionOutcome::getPassed);
            } else {
                assertThat(run.getOutcome().getKind()).as(state.getKey()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED);
                // the falsified fact is the one that fails; "group placement" is falsified in the two placement facts' shared topology only where it names them
                assertThat(outcomes).filteredOn(a -> !a.getPassed()).extracting(RemoteProto.AssertionOutcome::getName).as(state.getKey()).contains(state.getKey());
                assertThat(outcomes).filteredOn(RemoteProto.AssertionOutcome::getPassed).as(state.getKey()).isNotEmpty();
            }
        }
    }

    // ---- S19b: the error filter, the range and the partition scope of a count ----

    private static final String ERROR_COUNT_FEATURE = "scenario.assert.response-error-count.v1";
    private static final String COUNT_RANGE_FEATURE = "scenario.assert.count-range.v1";
    private static final String PARTITION_COUNT_FEATURE = "scenario.assert.partition-count.v1";
    private static final RemoteProto.CountTarget RESPONSES = RemoteProto.CountTarget.COUNT_TARGET_RESPONSES;
    private static final RemoteProto.CountComparison AT_MOST = RemoteProto.CountComparison.COUNT_COMPARISON_AT_MOST;

    /** A count of the responses of an API that report an error (absence is the count exactly zero). */
    private static RemoteProto.ScenarioAssertion responsesReporting(int api, int error, RemoteProto.CountComparison comparison, long expected) {
        return RemoteProto.ScenarioAssertion.newBuilder().setCount(RemoteProto.CountAssertion.newBuilder().setApiKey(api).setTarget(RESPONSES)
                .setComparison(comparison).setExpected(expected).setErrorCode(error)).build();
    }

    /** A count of the requests of an API that name a partition, at least {@code minimum} and, when given, at most {@code maximum}. */
    private static RemoteProto.ScenarioAssertion requestsNaming(int api, String topic, int partition, RemoteProto.CountComparison comparison, long expected, Long maximum) {
        var b = RemoteProto.CountAssertion.newBuilder().setApiKey(api).setTarget(REQUESTS).setComparison(comparison).setExpected(expected).setPartition(tp(topic, partition));
        if (maximum != null) b.setAtMost(maximum);
        return RemoteProto.ScenarioAssertion.newBuilder().setCount(b).build();
    }

    /** A validation of a definition by a client that lists every feature the host advertises, so that what is refused is the definition and not a missing declaration. */
    private RemoteProto.ValidateScenarioRequest validatingWithEverythingTheHostListed(RemoteProto.ScenarioDefinition definition) {
        return RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(definition).addAllRequiredFeatures(hostFeatures()).build();
    }

    private RemoteProto.ScenarioDefinition.Builder countWorld(String name, RemoteProto.ScenarioAssertion... assertions) {
        var d = definition(name).clearAssertions().addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep());
        for (var a : assertions) d.addAssertions(a);
        return d;
    }

    @Test
    void c290_theErrorFilterTheRangeAndThePartitionScopeOfACountAreFeaturesAHostLackingThemRefusesAndTheRetiredKindsAreAssertionsOfNoKind() {
        var features = hostFeatures();
        assertThat(features).contains(ERROR_COUNT_FEATURE, COUNT_RANGE_FEATURE, PARTITION_COUNT_FEATURE).doesNotContain("scenario.assert.partition-window.v1");
        // a definition that uses a dimension derives its feature, and one that uses none derives none of them
        var byFeature = new java.util.LinkedHashMap<String, RemoteProto.ScenarioAssertion>();
        byFeature.put(ERROR_COUNT_FEATURE, responsesReporting(0, 7, EXACTLY, 0));
        byFeature.put(COUNT_RANGE_FEATURE, count(0, REQUESTS, AT_LEAST, 1L).toBuilder().setCount(count(0, REQUESTS, AT_LEAST, 1L).getCount().toBuilder().setAtMost(5)).build());
        byFeature.put(PARTITION_COUNT_FEATURE, requestsNaming(0, "t", 0, EXACTLY, 1, null));
        for (var entry : byFeature.entrySet()) {
            var derived = principal.scenarios.validateScenario(validatingWithEverythingTheHostListed(countWorld("c290", entry.getValue()).build())).getRequiredFeatureIdsList();
            assertThat(derived).as(entry.getKey()).contains(entry.getKey());
            assertThat(derived).as(entry.getKey() + " is the only dimension it uses").doesNotContain(
                    byFeature.keySet().stream().filter(f -> !f.equals(entry.getKey())).toArray(String[]::new));
            // a client that does not list the feature cannot create the run: a host without it could not read the dimension
            var without = RemoteProto.CreateRunRequest.newBuilder().setIdempotencyKey("k-" + entry.getKey()).setDefinition(countWorld("c290-nofeature", entry.getValue()).build())
                    .addAllRequiredFeatures(features.stream().filter(f -> !f.equals(entry.getKey())).toList()).setTarget(target("scripted").build()).build();
            assertThat(refusedWith(() -> principal.scenarios.createRun(without))).as(entry.getKey()).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        }
        assertThat(principal.scenarios.validateScenario(validatingWithEverythingTheHostListed(countWorld("c290-plain", count(0, REQUESTS, AT_LEAST, 1L)).build())).getRequiredFeatureIdsList())
                .doesNotContain(ERROR_COUNT_FEATURE, COUNT_RANGE_FEATURE, PARTITION_COUNT_FEATURE);

        // a combination that means nothing is refused, never read as another claim
        var invalid = new java.util.LinkedHashMap<String, RemoteProto.ScenarioAssertion>();
        invalid.put("an error filter on a count of requests", count(0, REQUESTS, EXACTLY, 0L).toBuilder().setCount(count(0, REQUESTS, EXACTLY, 0L).getCount().toBuilder().setErrorCode(7)).build());
        invalid.put("a partition scope on a count of responses", RemoteProto.ScenarioAssertion.newBuilder().setCount(RemoteProto.CountAssertion.newBuilder().setApiKey(0).setTarget(RESPONSES)
                .setComparison(EXACTLY).setExpected(1).setPartition(tp("t", 0))).build());
        invalid.put("a range that is not above its minimum", requestsNaming(0, "t", 0, AT_LEAST, 3, 3L));
        invalid.put("a range below its minimum", requestsNaming(0, "t", 0, AT_LEAST, 3, 2L));
        invalid.put("a range with no positive minimum (at most states it)", requestsNaming(0, "t", 0, AT_LEAST, 0, 2L));
        invalid.put("a range on an exact count", requestsNaming(0, "t", 0, EXACTLY, 1, 5L));
        invalid.put("a range on an at-most count", requestsNaming(0, "t", 0, AT_MOST, 1, 5L));
        for (var entry : invalid.entrySet()) {
            assertThat(refusedWith(() -> principal.scenarios.validateScenario(validatingWithEverythingTheHostListed(countWorld("c290-invalid", entry.getValue()).build()))))
                    .as(entry.getKey()).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        }
        // never_observed (4) and partition_request_window (18) are retired and their numbers reserved: a message that still carries one is an assertion of no kind
        for (int number : new int[] {4, 18}) {
            var retired = RemoteProto.ScenarioAssertion.newBuilder().setUnknownFields(com.google.protobuf.UnknownFieldSet.newBuilder()
                    .addField(number, com.google.protobuf.UnknownFieldSet.Field.newBuilder().addLengthDelimited(com.google.protobuf.ByteString.EMPTY).build()).build()).build();
            assertThat(refusedWith(() -> principal.scenarios.validateScenario(validatingWithEverythingTheHostListed(countWorld("c290-retired-" + number, retired).build()))))
                    .as("kind " + number).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        }
    }

    private static final studio.goodlabs.kafka.kestrel.domain.event.PartitionReference T0_REF = new studio.goodlabs.kafka.kestrel.domain.event.PartitionReference(
            new studio.goodlabs.kafka.kestrel.domain.event.TopicReference.Resolved("t"), 0);
    private static final studio.goodlabs.kafka.kestrel.domain.event.PartitionReference T1_REF = new studio.goodlabs.kafka.kestrel.domain.event.PartitionReference(
            new studio.goodlabs.kafka.kestrel.domain.event.TopicReference.Resolved("t"), 1);

    /** Runs a count world over what the scripted backend then shows: the trace {@code script} records, and returns the terminal run. */
    private RemoteProto.Run runCounts(String key, RemoteProto.ScenarioDefinition definition, java.util.function.Consumer<ScriptedBackend.Session> script) {
        backend.responsesAdvertised = true;
        var request = RemoteProto.CreateRunRequest.newBuilder().setIdempotencyKey(key).setDefinition(definition).addAllRequiredFeatures(hostFeatures()).setTarget(target("scripted").build());
        String runId = runIdOf(principal.scenarios.createRun(request.build()));
        awaitPublished(runId);
        script.accept(backend.last());
        signal(runId);
        return awaitTerminal(runId);
    }

    @Test
    void c291_theErrorFilterTheRangeAndThePartitionScopeAreJudgedPassedFailedOrInvalidAndOnlyTheIntendedObligationFails() {
        // what the backend shows: three Produce requests, two naming t-0 and one naming t-1; the first response to t-0 reports error 7, the others none
        java.util.function.Consumer<ScriptedBackend.Session> traffic = session -> {
            String first = session.requestNaming(0, List.of(T0_REF), false);
            session.response(first, 0, false, T0_REF, 7);
            String retry = session.requestNaming(0, List.of(T0_REF), false);
            session.response(retry, 0, false, T0_REF, 0);
            String other = session.requestNaming(0, List.of(T1_REF), false);
            session.response(other, 0, false, T1_REF, 0);
        };
        var obligations = new RemoteProto.ScenarioAssertion[] {
                responsesReporting(0, 7, EXACTLY, 0),                 // never reporting 7: it was reported once, so this fails
                responsesReporting(0, 7, EXACTLY, 1),                 // exactly once: holds
                responsesReporting(0, 3, EXACTLY, 0),                 // never reporting 3: holds
                requestsNaming(0, "t", 0, EXACTLY, 2, null),          // two requests name t-0: holds
                requestsNaming(0, "t", 1, AT_LEAST, 1, 3L),           // between 1 and 3 name t-1: holds
                requestsNaming(0, "t", 0, AT_LEAST, 3, 5L)};          // between 3 and 5 name t-0: only two do, so this fails
        var names = List.of("response count of API 0 reporting error 7 is exactly 0", "response count of API 0 reporting error 7 is exactly 1",
                "response count of API 0 reporting error 3 is exactly 0", "request count of API 0 on t-0 is exactly 2", "request count of API 0 on t-1 is between 1 and 3",
                "request count of API 0 on t-0 is between 3 and 5");
        var run = runCounts("k1", countWorld("c291", obligations).build(), traffic);
        assertThat(run.getOutcome().getKind()).as(run.toString()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED);
        assertThat(run.getOutcome().getAssertionsList()).extracting(RemoteProto.AssertionOutcome::getName).containsExactlyElementsOf(names);
        assertThat(run.getOutcome().getAssertionsList()).filteredOn(a -> !a.getPassed()).extracting(RemoteProto.AssertionOutcome::getName)
                .containsExactly(names.get(0), names.get(5));
        assertThat(RUNS.isRunPass(run)).isFalse();

        // an error that is shown fails an absence even in a cut list, and an unreported response never passes one: INVALID, never a pass
        var absence = countWorld("c291-absence", responsesReporting(0, 7, EXACTLY, 0)).build();
        var shownInACutList = runCounts("k2", absence, session -> session.response(session.requestNaming(0, List.of(T0_REF), false), 0, true, T0_REF, 7));
        assertThat(shownInACutList.getOutcome().getKind()).as(shownInACutList.toString()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED);
        var hiddenByACutList = runCounts("k3", absence, session -> session.response(session.requestNaming(0, List.of(T0_REF), false), 0, true, T0_REF, 0));
        assertThat(hiddenByACutList.getOutcome().getKind()).as(hiddenByACutList.toString()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
        assertThat(RUNS.isRunPass(hiddenByACutList)).isFalse();
        var unreported = runCounts("k4", absence, session -> session.responseUnreported(session.requestNaming(0, List.of(T0_REF), false)));
        assertThat(unreported.getOutcome().getKind()).as(unreported.toString()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
        // a claim the unreported responses do not settle is undecided, and one they cannot change is decided: at least one holds whatever the second response held
        var atLeastOne = countWorld("c291-interval", responsesReporting(0, 7, AT_LEAST, 1)).build();
        var settled = runCounts("k5", atLeastOne, session -> {
            session.response(session.requestNaming(0, List.of(T0_REF), false), 0, false, T0_REF, 7);
            session.responseUnreported(session.requestNaming(0, List.of(T0_REF), false));
        });
        assertThat(RUNS.isRunPass(settled)).as(settled.toString()).isTrue();
        var exactlyOne = countWorld("c291-interval-exact", responsesReporting(0, 7, EXACTLY, 1)).build();
        var unsettled = runCounts("k6", exactlyOne, session -> {
            session.response(session.requestNaming(0, List.of(T0_REF), false), 0, false, T0_REF, 7);
            session.responseUnreported(session.requestNaming(0, List.of(T0_REF), false));
        });
        assertThat(unsettled.getOutcome().getKind()).as(unsettled.toString()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);

        // a request whose partition attribution was cut cannot be counted for a partition: INVALID
        var cut = runCounts("k7", countWorld("c291-cut", requestsNaming(0, "t", 0, EXACTLY, 1, null)).build(),
                session -> session.requestNaming(0, List.of(T0_REF), true));
        assertThat(cut.getOutcome().getKind()).as(cut.toString()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
    }

    @Test
    void c101_aMutationOrWitnessKindTheBackendDoesNotAdvertiseIsARunThatEndsUnsupportedNamingTheCapabilityIdsAndIsNeverAppliedOrSubstituted() {
        backend.mutationsAdvertised = true;
        scriptPartitionEnd(1);
        RemoteProto.Run expand = awaitTerminal(runIdOf(createRun("k1", definition("c101").addSteps(mutation(RemoteProto.MutateStep.newBuilder().setExpandPartitions(
                RemoteProto.ExpandPartitionsMutation.newBuilder().setTopic("t").setPartitions(2)))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build())));
        assertThat(expand.getOutcome().getKind()).as(expand.toString()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSUPPORTED);
        assertThat(expand.getOutcome().getMissingCapabilityIdsList()).contains("cluster.mutation.expand-partitions");

        RemoteProto.Run log = awaitTerminal(runIdOf(createRun("k2", definition("c101b")
                .addSteps(witnessQuery("log", logQuery("t", 0), RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED)).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build())));
        assertThat(log.getOutcome().getKind()).as(log.toString()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSUPPORTED);
        assertThat(log.getOutcome().getMissingCapabilityIdsList()).contains("state.read.log");

        assertThat(RUNS.isRunPass(expand)).isFalse();
        assertThat(RUNS.isRunPass(log)).isFalse();
        assertThat(backend.sessions).as("preflight refused both before a cluster existed").isEmpty();
        assertThat(backend.mutationsApplied).isEmpty();
    }

    private static RemoteProto.ActorObservedRecord.Builder observed(int partition, long offset, String key, String value) {
        var r = RemoteProto.ActorObservedRecord.newBuilder().setTopic("t").setPartition(partition).setOffset(offset);
        if (key != null) r.setKey(key);
        if (value != null) r.setValue(value);
        return r;
    }

    private static RemoteProto.ActorReadObservation.Builder readbackOf(int ordinal, RemoteProto.ReadIsolation isolation, RemoteProto.ActorObservedRecord.Builder... records) {
        var read = RemoteProto.ActorReadObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#" + (ordinal))).setKind(RemoteProto.ActorReadKind.ACTOR_READ_KIND_READBACK).setIsolation(isolation);
        for (var r : records) read.addRecords(r);
        return read;
    }

    private static RemoteProto.ActorReadObservation.Builder windowOf(long elapsed, RemoteProto.ActorObservedRecord.Builder... records) {
        var read = RemoteProto.ActorReadObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#3")).setKind(RemoteProto.ActorReadKind.ACTOR_READ_KIND_NO_COMMITTED_RECORDS)
                .setIsolation(RemoteProto.ReadIsolation.READ_ISOLATION_READ_COMMITTED).setElapsedMillis(elapsed);
        for (var r : records) read.addRecords(r);
        return read;
    }

    private static RemoteProto.ActorReadObservation.Builder[] reads(RemoteProto.ActorReadObservation.Builder... reads) { return reads; }

    private RemoteProto.ActorCompletionReport typedReads(RemoteProto.ActorReadObservation.Builder... reads) {
        var r = RemoteProto.ActorCompletionReport.newBuilder().addAllCompleted(java.util.stream.Stream.of(1, 2, 3, 4).map(n -> studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#" + (n)).build()).toList())
                .addActors(RemoteProto.ActorObservation.newBuilder().setActor("writer"));
        for (var read : reads) r.addReads(read.build());
        return r.build();
    }

    /**
     * #455: the reads a typed actor plan declares (Readback and NoCommittedRecords here) are judged from what the client reports it
     * read. The same run passes with matching reads, fails with a differing one, is never a pass when a read is not reported, and a
     * receipt that is malformed or not for exactly a declared read is refused and changes nothing.
     */
    /**
     * #455: the canonical portable-definition contract requires the assertion that judges an observation a typed plan declares. A
     * submitted definition that declares reads or exact-wire responses but omits the actor read or actor wire assertion cannot
     * obtain a verdict without the observation: it is refused invalid-argument at validation and at run creation, before any run exists.
     */
    @Test
    void c222_aSubmittedDefinitionThatDeclaresReadsOrWireResponsesWithoutTheAssertionThatJudgesThemIsRefused() {
        var uncommitted = RemoteProto.ReadIsolation.READ_ISOLATION_READ_UNCOMMITTED;
        var writer = RemoteProto.ActorRef.newBuilder().setActor("writer");
        var reads = RemoteProto.ActorWorkload.newBuilder().setTopic("t")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("writer").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_PRODUCER).setMaxInflight(1))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setOpen(writer))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#2").setReadback(RemoteProto.CatalogueReadback.newBuilder().setIsolation(uncommitted)
                        .addExtent(RemoteProto.ReadExtent.newBuilder().setPartition(0).setRecords(1))))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#3").setClose(writer)).build();
        var wire = RemoteProto.ActorWorkload.newBuilder().setTopic("t")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("wire").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_WIRE))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setOpen(RemoteProto.ActorRef.newBuilder().setActor("wire")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#2").setWireConnect(RemoteProto.ActorWireConnect.newBuilder().setActor("wire").setPartition(0).setTimeoutMillis(1000)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#3").setWireListOffset(RemoteProto.ActorWireListOffset.newBuilder().setActor("wire").setPartition(0).setVersion(7)
                        .setTimestamp(-1).setTimeoutMillis(1000)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#4").setClose(RemoteProto.ActorRef.newBuilder().setActor("wire"))).build();
        var readAssertion = RemoteProto.ScenarioAssertion.newBuilder().setActorRead(RemoteProto.ActorReadAssertion.newBuilder()
                .addReads(RemoteProto.ActorReadExpectation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#2")).setKind(RemoteProto.ActorReadKind.ACTOR_READ_KIND_READBACK).setIsolation(uncommitted)
                        .addTopics(RemoteProto.ActorTopicPrefix.newBuilder().setTopic("t")
                                .addRecords(RemoteProto.CatalogueExpectedRecord.newBuilder().setPartition(0).setOffset(0).setValue("a"))))).build();
        var wireAssertion = RemoteProto.ScenarioAssertion.newBuilder().setActorWire(RemoteProto.ActorWireAssertion.newBuilder()
                .addResponses(RemoteProto.ActorWireExpectation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#3")).setKind(RemoteProto.ActorWireKind.ACTOR_WIRE_KIND_LIST_OFFSET)
                        .setMatch(RemoteProto.ActorWireMatch.ACTOR_WIRE_MATCH_EXACT).addErrorCodes(0).setOffset(4))).build();
        var features = java.util.List.of("scenario.actor-workload.v1", "scenario.action-ids.v1", ACTOR_REPORT_FEATURE, "scenario.actor-read.v1", "scenario.actor-wire-response.v1",
                "scenario.direct-consumer.v1", "scenario.protocol-actors.v1", "scenario.transaction-actors.v1", EXACT_WIRE_VERSIONS_FEATURE);
        // Each definition keeps a different, ordinary assertion, so only the omitted judgment distinguishes it from the accepted one.
        var omittingReads = definition("c222-reads").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(reads)).build();
        var omittingWire = definition("c222-wire").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(wire)).build();
        var statingReads = omittingReads.toBuilder().addAssertions(readAssertion).build();
        var statingWire = omittingWire.toBuilder().addAssertions(wireAssertion).build();
        for (var omitted : java.util.List.of(omittingReads, omittingWire)) {
            var validate = RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(omitted).addRequiredFeatures("scenario.workload-contract.v1").addAllRequiredFeatures(features).build();
            assertThat(refusedWith(() -> principal.scenarios.validateScenario(validate))).as("validating " + omitted.getName())
                    .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
            var create = RemoteProto.CreateRunRequest.newBuilder().setIdempotencyKey(omitted.getName()).setDefinition(omitted).addRequiredFeatures("scenario.workload-contract.v1").setTarget(target("scripted"))
                    .addAllRequiredFeatures(features).setActorBinding(RemoteProto.ActorBinding.newBuilder().setClientProfile("scripted-native")).build();
            assertThat(refusedWith(() -> principal.scenarios.createRun(create))).as("creating " + omitted.getName())
                    .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        }
        for (var stated : java.util.List.of(statingReads, statingWire)) {
            principal.scenarios.validateScenario(RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(stated).addRequiredFeatures("scenario.workload-contract.v1").addAllRequiredFeatures(features).build());
        }
    }

    /**
     * #525, S23: a window that names an independent log witness has the receipt every read has, and its agreement with the witness is the definition's own statement
     * (ActorReadExpectation.log_witness). The request that names the witness requires it: a definition that omits it, or states it for another witness, is refused before
     * any run, and the one that states it is accepted. (The verdicts against a served log are the Go suite's, on the kfake backend; the scripted backend serves no log.)
     */
    @Test
    void c292_aWindowThatNamesALogWitnessIsComparedWithItInTheDefinitionsOwnAssertionAndAnOmittedComparisonIsRefused() {
        var committed = RemoteProto.ReadIsolation.READ_ISOLATION_READ_COMMITTED;
        var writer = RemoteProto.ActorRef.newBuilder().setActor("writer");
        var plan = RemoteProto.ActorWorkload.newBuilder().setTopic("t")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("writer").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_PRODUCER).setMaxInflight(1))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setOpen(writer))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#2").setReadValuesWindow(RemoteProto.ActorReadValuesWindow.newBuilder().setPartition(0).setIsolation(committed)
                        .setDurationMillis(100).setLogWitness("log")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#3").setClose(writer)).build();
        java.util.function.Function<String, RemoteProto.ScenarioAssertion> statement = witness -> RemoteProto.ScenarioAssertion.newBuilder().setActorRead(RemoteProto.ActorReadAssertion.newBuilder()
                .addReads(RemoteProto.ActorReadExpectation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#2"))
                        .setKind(RemoteProto.ActorReadKind.ACTOR_READ_KIND_READ_WINDOW).setIsolation(committed).setTopic("t").setPartition(0).setLogWitness(witness))).build();
        var features = java.util.List.of("scenario.actor-workload.v1", "scenario.action-ids.v1", ACTOR_REPORT_FEATURE, "scenario.actor-read.v1", "scenario.transaction-actors.v1", "scenario.producer-outcomes.v1");
        var omitting = definition("c292").addSteps(witnessQuery("log", logQuery("t", 0), RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED)).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep())
                .setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(plan)).build();
        java.util.function.Function<RemoteProto.ScenarioDefinition, RemoteProto.ValidateScenarioRequest> validate = d -> RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(d)
                .addRequiredFeatures("scenario.workload-contract.v1").addAllRequiredFeatures(features).build();
        assertThat(refusedWith(() -> principal.scenarios.validateScenario(validate.apply(omitting)))).as("the comparison the request requires is omitted")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        var create = RemoteProto.CreateRunRequest.newBuilder().setIdempotencyKey("c292").setDefinition(omitting).addRequiredFeatures("scenario.workload-contract.v1").setTarget(target("scripted"))
                .addAllRequiredFeatures(features).setActorBinding(RemoteProto.ActorBinding.newBuilder().setClientProfile("scripted-native")).build();
        assertThat(refusedWith(() -> principal.scenarios.createRun(create))).as("no run exists for it").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> principal.scenarios.validateScenario(validate.apply(omitting.toBuilder().addAssertions(statement.apply("other")).build()))))
                .as("the comparison names another witness than the request").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        principal.scenarios.validateScenario(validate.apply(omitting.toBuilder().addAssertions(statement.apply("log")).build()));
    }

    /**
     * #525, S21: an exact-wire request is the request and nothing else. What its response must be is the definition's assertion, so a definition that
     * declares the request without stating it exactly once, in the kind of the request, for the request, is refused before any run.
     */
    @Test
    void c272_anExactWireRequestHoldsNoExpectationAndTheDefinitionMustStateWhatItMustAnswerExactlyOnce() {
        var wire = RemoteProto.ActorRef.newBuilder().setActor("wire");
        var plan = RemoteProto.ActorWorkload.newBuilder().setTopic("t")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("wire").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_WIRE))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setOpen(wire))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#2").setWireConnect(RemoteProto.ActorWireConnect.newBuilder().setActor("wire").setPartition(0).setTimeoutMillis(1000)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#3").setWireProduce(RemoteProto.ActorWireProduce.newBuilder().setActor("wire").setPartition(0).setVersion(7).setValue("x").setTimeoutMillis(1000)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#4").setClose(wire)).build();
        java.util.function.BiFunction<Integer, RemoteProto.ActorWireKind, RemoteProto.ScenarioAssertion> states = (ordinal, kind) -> RemoteProto.ScenarioAssertion.newBuilder()
                .setActorWire(RemoteProto.ActorWireAssertion.newBuilder().addResponses(RemoteProto.ActorWireExpectation.newBuilder()
                        .setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#" + (ordinal))).setKind(kind)
                        .setMatch(RemoteProto.ActorWireMatch.ACTOR_WIRE_MATCH_EXACT).addErrorCodes(0))).build();
        var features = java.util.List.of("scenario.actor-workload.v1", "scenario.action-ids.v1", ACTOR_REPORT_FEATURE, "scenario.actor-wire-response.v1", "scenario.protocol-actors.v1", EXACT_WIRE_VERSIONS_FEATURE);
        var base = definition("c272").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep())
                .setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(plan)).build();
        var produce = RemoteProto.ActorWireKind.ACTOR_WIRE_KIND_PRODUCE;
        var refused = java.util.Map.of(
                "no expectation", base,
                "another kind", base.toBuilder().addAssertions(states.apply(3, RemoteProto.ActorWireKind.ACTOR_WIRE_KIND_GROUP)).build(),
                "an action that is no exact-wire request", base.toBuilder().addAssertions(states.apply(3, produce)).addAssertions(states.apply(1, produce)).build(),
                "two statements for one request", base.toBuilder().addAssertions(states.apply(3, produce)).addAssertions(states.apply(3, produce)).build());
        refused.forEach((why, definition) -> {
            var validate = RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(definition).addRequiredFeatures("scenario.workload-contract.v1").addAllRequiredFeatures(features).build();
            assertThat(refusedWith(() -> principal.scenarios.validateScenario(validate))).as(why).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        });
        principal.scenarios.validateScenario(RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(base.toBuilder().addAssertions(states.apply(3, produce)).build())
                .addRequiredFeatures("scenario.workload-contract.v1").addAllRequiredFeatures(features).build());
    }

    /**
     * #525, S21: the operations that have an answer (native offset lookups, member and offset requests, epoch lookups, exact Metadata, topic administration, throttle
     * probes, batched Produce, Produce attempts, commit attempts and consumer errors) are requests and nothing else. What each must answer is the definition's
     * ActionAnswerAssertion, exactly once, in the kind of the operation: a definition that declares one without stating it, states another kind, states one for an action
     * that has none or states it twice is refused before any run.
     */
    @Test
    void c273_anOperationWithAnAnswerHoldsNoExpectationAndTheDefinitionMustStateItExactlyOnceInItsKind() {
        var probe = RemoteProto.ActorRef.newBuilder().setActor("probe");
        var plan = RemoteProto.ActorWorkload.newBuilder().setTopic("t")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("probe").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_WIRE))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setOpen(probe))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#2").setWireMetadata(RemoteProto.ActorWireMetadata.newBuilder().setActor("probe").setTopic("t").setVersion(12).setTimeoutMillis(1000)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#3").setClose(probe)).build();
        java.util.function.BiFunction<Integer, java.util.function.Consumer<RemoteProto.ActionAnswer.Builder>, RemoteProto.ScenarioAssertion> states = (ordinal, kind) -> {
            var answer = RemoteProto.ActionAnswer.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#" + (ordinal)));
            kind.accept(answer);
            return RemoteProto.ScenarioAssertion.newBuilder().setActionAnswer(RemoteProto.ActionAnswerAssertion.newBuilder().addAnswers(answer)).build();
        };
        java.util.function.Consumer<RemoteProto.ActionAnswer.Builder> metadata = a -> a.setMetadata(RemoteProto.MetadataAnswer.newBuilder().setTopicError(0));
        java.util.function.Consumer<RemoteProto.ActionAnswer.Builder> listOffset = a -> a.setListOffset(1);
        var features = java.util.List.of("scenario.actor-workload.v1", "scenario.action-ids.v1", ACTOR_REPORT_FEATURE, "scenario.action-answers.v1", "scenario.wire-metadata.v1",
                "scenario.protocol-actors.v1", EXACT_WIRE_VERSIONS_FEATURE);
        var base = definition("c273").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep())
                .setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(plan)).build();
        var refused = java.util.Map.of(
                "no answer", base,
                "another kind", base.toBuilder().addAssertions(states.apply(2, listOffset)).build(),
                "an action that has no answer", base.toBuilder().addAssertions(states.apply(2, metadata)).addAssertions(states.apply(1, metadata)).build(),
                "two statements for one operation", base.toBuilder().addAssertions(states.apply(2, metadata)).addAssertions(states.apply(2, metadata)).build());
        refused.forEach((why, definition) -> {
            var validate = RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(definition).addRequiredFeatures("scenario.workload-contract.v1").addAllRequiredFeatures(features).build();
            assertThat(refusedWith(() -> principal.scenarios.validateScenario(validate))).as(why).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        });
        principal.scenarios.validateScenario(RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(base.toBuilder().addAssertions(states.apply(2, metadata)).build())
                .addRequiredFeatures("scenario.workload-contract.v1").addAllRequiredFeatures(features).build());
    }

    /**
     * #525, S21, fifth tranche: an observation that polls or waits is the request (when to stop, whether to record errors) and nothing else; the definition states what it
     * must have returned or seen, exactly once, in the kind of the operation and in agreement with the stop condition of the request. A definition that declares one without
     * stating it, states another kind, states it twice, or states what the request's own stop condition contradicts is refused before any run.
     */
    @Test
    void c275_anObservationThatPollsOrWaitsHoldsNoExpectationAndTheDefinitionMustStateWhatItMustHaveShownExactlyOnceInItsKind() {
        var reader = RemoteProto.ActorRef.newBuilder().setActor("reader");
        var plan = RemoteProto.ActorWorkload.newBuilder().setTopic("t")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("reader").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_SUBSCRIBED_CONSUMER))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setOpen(reader))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#2").setPollNative(RemoteProto.ActorPollNative.newBuilder().setActor("reader")
                        .setMode(RemoteProto.ActorPollMode.ACTOR_POLL_MODE_CONTAINS_VALUE).setValue("v").setTimeoutMillis(1000)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#3").setClose(reader)).build();
        java.util.function.Function<RemoteProto.PolledAnswer.Builder, RemoteProto.ScenarioAssertion> polled = answer -> RemoteProto.ScenarioAssertion.newBuilder()
                .setActionAnswer(RemoteProto.ActionAnswerAssertion.newBuilder().addAnswers(RemoteProto.ActionAnswer.newBuilder()
                        .setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#2")).setPolled(answer))).build();
        var listOffset = RemoteProto.ScenarioAssertion.newBuilder().setActionAnswer(RemoteProto.ActionAnswerAssertion.newBuilder().addAnswers(RemoteProto.ActionAnswer.newBuilder()
                .setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#2")).setListOffset(1))).build();
        var features = java.util.List.of("scenario.actor-workload.v1", "scenario.action-ids.v1", ACTOR_REPORT_FEATURE, "scenario.action-answers.v1", "scenario.native-consumer.v1",
                "scenario.protocol-actors.v1", "scenario.direct-consumer.v1");
        var base = definition("c275").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep())
                .setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(plan)).build();
        var contains = RemoteProto.PolledAnswer.newBuilder().setContains("v");
        var refused = java.util.Map.of(
                "no statement", base,
                "another kind of answer", base.toBuilder().addAssertions(listOffset).build(),
                "a statement that disagrees with the stop value", base.toBuilder().addAssertions(polled.apply(RemoteProto.PolledAnswer.newBuilder().setContains("other"))).build(),
                "two statements for one operation", base.toBuilder().addAssertions(polled.apply(contains)).addAssertions(polled.apply(contains)).build(),
                "errors permitted by a request that records none", base.toBuilder().addAssertions(polled.apply(RemoteProto.PolledAnswer.newBuilder().setContains("v")
                        .setErrors(RemoteProto.PollErrorPolicy.POLL_ERROR_POLICY_ANY))).build());
        refused.forEach((why, definition) -> {
            var validate = RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(definition).addRequiredFeatures("scenario.workload-contract.v1").addAllRequiredFeatures(features).build();
            assertThat(refusedWith(() -> principal.scenarios.validateScenario(validate))).as(why).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        });
        principal.scenarios.validateScenario(RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(base.toBuilder().addAssertions(polled.apply(contains)).build())
                .addRequiredFeatures("scenario.workload-contract.v1").addAllRequiredFeatures(features).build());
    }

    /**
     * #525, S21 and #455: one mandatory-judgment contract for every family of operation. An operation that has a result to judge (here a coordinator lookup and an
     * exact-wire request) is judged by exactly one statement, or the definition states explicitly that it is observed only; an omission is refused, an observed-only
     * statement for an operation that needs none or that has its own unrestricted form is refused, and so is a second statement.
     */
    @Test
    void c274_everyOperationThatHasAResultIsJudgedByExactlyOneStatementOrExplicitlyObservedOnly() {
        var probe = RemoteProto.ActorRef.newBuilder().setActor("probe");
        var plan = RemoteProto.ActorWorkload.newBuilder().setTopic("t")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("probe").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_WIRE))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setOpen(probe))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#2").setWireConnect(RemoteProto.ActorWireConnect.newBuilder().setActor("probe").setPartition(0).setTimeoutMillis(1000)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#3").setLookupCoordinator(RemoteProto.ActorLookupCoordinator.newBuilder().setActor("probe")
                        .setKind(RemoteProto.CoordinatorKind.COORDINATOR_KIND_GROUP).setVersion(4).addKeyNames("g").setTimeoutMillis(1000)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#4").setWireProduce(RemoteProto.ActorWireProduce.newBuilder().setActor("probe").setPartition(0).setVersion(7).setValue("x").setTimeoutMillis(1000)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#5").setClose(probe)).build();
        java.util.function.IntFunction<RemoteProto.ScenarioAssertion> observed = ordinal -> RemoteProto.ScenarioAssertion.newBuilder().setActionAnswer(RemoteProto.ActionAnswerAssertion.newBuilder()
                .addAnswers(RemoteProto.ActionAnswer.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#" + (ordinal)))
                        .setObservedOnly(RemoteProto.ObservedOnlyAnswer.getDefaultInstance()))).build();
        var wireAny = RemoteProto.ScenarioAssertion.newBuilder().setActorWire(RemoteProto.ActorWireAssertion.newBuilder().addResponses(RemoteProto.ActorWireExpectation.newBuilder()
                .setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#4")).setKind(RemoteProto.ActorWireKind.ACTOR_WIRE_KIND_PRODUCE)
                .setMatch(RemoteProto.ActorWireMatch.ACTOR_WIRE_MATCH_ANY))).build();
        var features = java.util.List.of("scenario.actor-workload.v1", "scenario.action-ids.v1", ACTOR_REPORT_FEATURE, "scenario.action-answers.v1", "scenario.actor-wire-response.v1",
                "scenario.coordinator-discovery.v1", "scenario.protocol-actors.v1", EXACT_WIRE_VERSIONS_FEATURE);
        var base = definition("c274").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep())
                .setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(plan)).build();
        var refused = java.util.Map.of(
                "a coordinator lookup that nothing judges", base.toBuilder().addAssertions(wireAny).build(),
                "an observed-only statement for an action that has no result to judge", base.toBuilder().addAssertions(observed.apply(3)).addAssertions(observed.apply(1)).addAssertions(wireAny).build(),
                "an observed-only statement for an exact-wire request", base.toBuilder().addAssertions(observed.apply(3)).addAssertions(observed.apply(4)).build(),
                "two statements for one operation", base.toBuilder().addAssertions(observed.apply(3)).addAssertions(observed.apply(3)).addAssertions(wireAny).build());
        refused.forEach((why, definition) -> {
            var validate = RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(definition).addRequiredFeatures("scenario.workload-contract.v1").addAllRequiredFeatures(features).build();
            assertThat(refusedWith(() -> principal.scenarios.validateScenario(validate))).as(why).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        });
        principal.scenarios.validateScenario(RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(base.toBuilder().addAssertions(observed.apply(3)).addAssertions(wireAny).build())
                .addRequiredFeatures("scenario.workload-contract.v1").addAllRequiredFeatures(features).build());
    }

    // ---- C223 .. C226: run synchronization (#525, S3; feature scenario.run-sync.v1) ---------------------------------------------

    private static final String RUN_SYNC_FEATURE = "scenario.run-sync.v1";

    /** The first event of the run's own stream that satisfies {@code wanted}, read live from the first event; the stream is released as soon as it is found. */
    private RemoteProto.RunEvent awaitEvent(String runId, java.util.function.Predicate<RemoteProto.RunEvent> wanted) {
        var reading = io.grpc.Context.current().withCancellation();
        try {
            return reading.call(() -> {
                var events = principal.scenarios.streamRunEvents(RemoteProto.StreamRunEventsRequest.newBuilder().setRunId(runId).build());
                while (events.hasNext()) {
                    var event = events.next();
                    if (wanted.test(event)) return event;
                    if (event.hasTerminal()) break;
                }
                throw new AssertionError("the run ended before the awaited event");
            });
        } catch (AssertionError | RuntimeException failure) {
            throw failure;
        } catch (Exception failure) {
            throw new AssertionError(failure);
        } finally {
            reading.cancel(null);
        }
    }

    private RemoteProto.SignalRunResponse arrivalAwaitingResume(String runId, String checkpoint, int awaitMillis, boolean listFeature) {
        var request = RemoteProto.SignalRunRequest.newBuilder().setRunId(runId).setCheckpointArrival(
                RemoteProto.CheckpointArrival.newBuilder().setName(checkpoint).setAwaitResumeMillis(awaitMillis));
        if (listFeature) request.addRequiredFeatures(SIGNALS_FEATURE);
        return principal.scenarios.signalRun(request.build());
    }

    @Test
    void c223_aRunAnnouncesTheBootstrapServersOfItsExternalWorkloadAsOneEventRecordedWithTheirPublicationAndARunThatNeverPublishesHasNone() {
        assertThat(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList()).contains(RUN_SYNC_FEATURE);
        String id = runIdOf(createRun("k1", definition("c223").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build()));
        // Read live, with no poll of GetRun: the event is what says the workload can connect.
        var published = awaitEvent(id, RemoteProto.RunEvent::hasEndpointsPublished);
        assertThat(published.getEndpointsPublished().getBootstrapServersList()).containsExactly("127.0.0.1:9092");
        // Recorded with the publication itself: a reader that has seen the event finds the same addresses on the run, with no wait.
        RemoteProto.Run run = getRun(id);
        assertThat(RUNS.run(run)).isEqualTo(RemoteReader.RunReading.RUNNING);
        assertThat(run.getBootstrapServersList()).isEqualTo(published.getEndpointsPublished().getBootstrapServersList());
        // A reader that connects later replays it from the retained window.
        assertThat(awaitEvent(id, RemoteProto.RunEvent::hasEndpointsPublished)).isEqualTo(published);
        signal(id);
        awaitTerminal(id);
        List<RemoteProto.RunEvent> events = streamAll(id, null);
        assertThat(events.stream().filter(RemoteProto.RunEvent::hasEndpointsPublished)).as("at most once per run").hasSize(1);
        int running = events.indexOf(events.stream().filter(e -> e.hasStateChanged() && e.getStateChanged().getState() == RemoteProto.RunState.RUN_STATE_RUNNING).findFirst().orElseThrow());
        assertThat(events.indexOf(published)).as("after the run is RUNNING, before it ends").isGreaterThan(running).isLessThan(events.size() - 1);
        assertThat(events.get(events.size() - 1).hasTerminal()).isTrue();
        // A run the backend refuses before its cluster is open never publishes: it ends with its terminal event and no endpoints.
        String refused = runIdOf(createRun("k2", definition("c223b").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build(),
                target("scripted").putBackendOptions("unknown-option", "x").build()));
        RemoteProto.Run ended = awaitTerminal(refused);
        assertThat(ended.getOutcome().getKind()).isNotEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_PASSED);
        assertThat(streamAll(refused, null)).noneMatch(RemoteProto.RunEvent::hasEndpointsPublished);
    }

    @Test
    void c224_aRunAnnouncesTheAdmissionOfTheCompletionClaimAndOfAnInterventionReceiptOnceEachInTheOrderTheyHappened() {
        var request = actorRun("c224", true).addRequiredFeatures(RUN_SYNC_FEATURE);
        var slot = request.getActorBinding().getInterventions(0);
        String id = runIdOf(principal.scenarios.createRun(request.build()));
        awaitPublished(id);
        backend.last().request();
        var receipt = RemoteProto.InterventionReceipt.newBuilder().setBinding(slot).build();
        var arrival = signalOf(id).addRequiredFeatures(ACTOR_REPORT_FEATURE).setCheckpointArrival(
                RemoteProto.CheckpointArrival.newBuilder().setName("cut").setReceipt(receipt).setAwaitResumeMillis(60_000));
        assertThat(principal.scenarios.signalRun(arrival.build()).getRun().getResumedWorkloadCheckpointsList()).containsExactly("cut");
        principal.scenarios.signalRun(arrival.build()); // an exact replay announces nothing again
        reportActorCompletion(id, clientReport(true));
        reportActorCompletion(id, clientReport(true));
        assertThat(RUNS.isRunPass(awaitTerminal(id))).isTrue();
        List<RemoteProto.RunEvent> events = streamAll(id, null);
        assertThat(events.stream().filter(RemoteProto.RunEvent::hasInterventionRecorded).map(e -> e.getInterventionRecorded().getCheckpoint()).toList()).containsExactly("cut");
        assertThat(events.stream().filter(RemoteProto.RunEvent::hasCompletionAccepted)).hasSize(1);
        List<String> story = events.stream().filter(e -> e.hasWorkloadCheckpointChanged() || e.hasInterventionRecorded() || e.hasCompletionAccepted() || e.hasTerminal())
                .map(e -> e.hasWorkloadCheckpointChanged() ? "checkpoint:" + e.getWorkloadCheckpointChanged().getResumed() : e.getBodyCase().name()).toList();
        assertThat(story).containsExactly("checkpoint:false", "INTERVENTION_RECORDED", "checkpoint:true", "COMPLETION_ACCEPTED", "TERMINAL");
    }

    @Test
    void c225_aCheckpointArrivalMayWaitForResumeWithoutPollingAnAnswerIsStateBasedAndAWaitThatCouldNotBeHonouredIsRefused() throws Exception {
        var d = definition("c225").addSteps(startWorkloadStep()).addSteps(checkpointStep("first")).addSteps(awaitSignalStep("gate"))
                .addSteps(resumeStep("first")).addSteps(awaitWorkloadStep()).build();
        String id = runIdOf(createRun("k1", d));
        awaitPublished(id);
        // Refused before anything changes: SignalRun is not asked for by name, or the bound is over the host's limit (a wait on anything but an arrival cannot be written: the field exists only in CheckpointArrival).
        assertThat(refusedWith(() -> arrivalAwaitingResume(id, "first", 100, false))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(refusedWith(() -> arrivalAwaitingResume(id, "first", HostLimits.defaults().maxAwaitMillis() + 1, true))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(getRun(id).getArrivedWorkloadCheckpointsList()).as("a refused request changed nothing").isEmpty();
        // The engine has not granted resume (the gate is closed): the answer is the run as it stands, never an error.
        var expired = arrivalAwaitingResume(id, "first", 50, true);
        RemoteProto.Run waited = expired.getRun();
        assertThat(waited.getArrivedWorkloadCheckpointsList()).containsExactly("first");
        assertThat(waited.getResumedWorkloadCheckpointsList()).as("a timeout is an ordinary answer").isEmpty();
        assertThat(expired.getResumeWait()).as("and says so: a successful call is not a grant").isEqualTo(RemoteProto.ResumeWaitOutcome.RESUME_WAIT_OUTCOME_WAIT_EXPIRED);
        assertThat(arrivalAwaitingResume(id, "first", 0, true).getResumeWait()).as("no wait asked for, none granted").isEqualTo(RemoteProto.ResumeWaitOutcome.RESUME_WAIT_OUTCOME_NOT_REQUESTED);
        // Granted resume ends the wait: the repeated arrival only waits again, and the answer already holds the resume.
        var again = java.util.concurrent.CompletableFuture.supplyAsync(() -> arrivalAwaitingResume(id, "first", 60_000, true));
        signalBarrier(id, "gate");
        var granted = again.get(60, TimeUnit.SECONDS);
        assertThat(granted.getRun().getResumedWorkloadCheckpointsList()).containsExactly("first");
        assertThat(granted.getResumeWait()).as("only a grant lets the workload continue").isEqualTo(RemoteProto.ResumeWaitOutcome.RESUME_WAIT_OUTCOME_RESUME_GRANTED);
        var already = arrivalAwaitingResume(id, "first", 60_000, true);
        assertThat(already.getRun().getResumedWorkloadCheckpointsList()).as("already resumed: answered at once").containsExactly("first");
        assertThat(already.getResumeWait()).isEqualTo(RemoteProto.ResumeWaitOutcome.RESUME_WAIT_OUTCOME_RESUME_GRANTED);
        backend.last().request();
        signal(id);
        assertThat(RUNS.isRunPass(awaitTerminal(id))).isTrue();
        // Cancellation ends the wait with the run as it stands: the checkpoint is never resumed.
        String cancelled = runIdOf(createRun("k2", d));
        awaitPublished(cancelled);
        var waiting = java.util.concurrent.CompletableFuture.supplyAsync(() -> arrivalAwaitingResume(cancelled, "first", 60_000, true));
        awaitEvent(cancelled, e -> e.hasWorkloadCheckpointChanged() && !e.getWorkloadCheckpointChanged().getResumed());
        cancel(cancelled);
        var cancelledWait = waiting.get(60, TimeUnit.SECONDS);
        assertThat(cancelledWait.getResumeWait()).as("cancellation is distinguishable and is not a grant").isEqualTo(RemoteProto.ResumeWaitOutcome.RESUME_WAIT_OUTCOME_CANCELLED);
        RemoteProto.Run ended = cancelledWait.getRun();
        assertThat(ended.getArrivedWorkloadCheckpointsList()).containsExactly("first");
        assertThat(ended.getResumedWorkloadCheckpointsList()).isEmpty();
        assertThat(awaitTerminal(cancelled).getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_CANCELLED);
    }

    @Test
    void c226_aWaitPendingOnARunThatEndsByItsOwnDeadlineIsEndedByTheEndNotByItsBoundAndTheRunIsFailedNeverAPass() throws Exception {
        // The gate is never given: the run's deadline ends the run while the arrival's wait (an hour of bound) is pending.
        var d = definition("c226").setDeadlineMillis(600).addSteps(startWorkloadStep()).addSteps(checkpointStep("first")).addSteps(awaitSignalStep("gate"))
                .addSteps(resumeStep("first")).addSteps(awaitWorkloadStep()).build();
        String id = runIdOf(createRun("k1", d));
        awaitPublished(id);
        var endedWait = arrivalAwaitingResume(id, "first", HostLimits.defaults().maxAwaitMillis(), true);
        assertThat(endedWait.getResumeWait()).as("the run's own end is distinguishable from a grant and from the wait's bound").isEqualTo(RemoteProto.ResumeWaitOutcome.RESUME_WAIT_OUTCOME_RUN_ENDED);
        RemoteProto.Run ended = endedWait.getRun();
        assertThat(ended.getState()).as("the wait ended because the run did").isEqualTo(RemoteProto.RunState.RUN_STATE_TERMINAL);
        assertThat(ended.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED);
        assertThat(ended.getArrivedWorkloadCheckpointsList()).as("the arrival stands").containsExactly("first");
        assertThat(ended.getResumedWorkloadCheckpointsList()).as("an arrival never authorizes resume by itself").isEmpty();
        assertThat(RUNS.isRunPass(ended)).isFalse();
        // The same answer, from the run's authoritative state and from its event stream.
        RemoteProto.Run recorded = getRun(id);
        assertThat(recorded.getOutcome()).isEqualTo(ended.getOutcome());
        assertThat(stepStates(recorded)).containsEntry("3", RemoteProto.StepState.STEP_STATE_FAILED);
        List<RemoteProto.RunEvent> events = streamAll(id, null);
        assertThat(events.get(events.size() - 1).getTerminal().getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED);
        // A wait on a run that is already over answers at once, with the same outcome.
        var late = arrivalAwaitingResume(id, "first", HostLimits.defaults().maxAwaitMillis(), true);
        assertThat(late.getRun().getOutcome()).isEqualTo(recorded.getOutcome());
        assertThat(late.getResumeWait()).isEqualTo(RemoteProto.ResumeWaitOutcome.RESUME_WAIT_OUTCOME_RUN_ENDED);
    }

    @Test
    void c220_aTypedPlansDeclaredReadsAreJudgedFromTheClientsReportAndAnOmittedReadIsNeverAPass() {
        var uncommitted = RemoteProto.ReadIsolation.READ_ISOLATION_READ_UNCOMMITTED;
        var committed = RemoteProto.ReadIsolation.READ_ISOLATION_READ_COMMITTED;
        var plan = RemoteProto.ActorWorkload.newBuilder().setTopic("t")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("writer").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_PRODUCER).setMaxInflight(1))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setOpen(RemoteProto.ActorRef.newBuilder().setActor("writer")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#2").setReadback(RemoteProto.CatalogueReadback.newBuilder().setIsolation(uncommitted)
                        .addExtent(RemoteProto.ReadExtent.newBuilder().setPartition(0).setRecords(2))))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#3").setNoCommittedRecords(RemoteProto.ActorNoCommittedRecords.newBuilder().setPartition(0).setDurationMillis(50)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#4").setClose(RemoteProto.ActorRef.newBuilder().setActor("writer")));
        var declared = RemoteProto.ActorReadAssertion.newBuilder()
                .addReads(RemoteProto.ActorReadExpectation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#2")).setKind(RemoteProto.ActorReadKind.ACTOR_READ_KIND_READBACK).setIsolation(uncommitted)
                        .addTopics(RemoteProto.ActorTopicPrefix.newBuilder().setTopic("t")
                                .addRecords(RemoteProto.CatalogueExpectedRecord.newBuilder().setPartition(0).setOffset(0).setValue("a"))
                                .addRecords(RemoteProto.CatalogueExpectedRecord.newBuilder().setPartition(0).setOffset(2).setKey("").setValue("b"))))
                .addReads(RemoteProto.ActorReadExpectation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#3")).setKind(RemoteProto.ActorReadKind.ACTOR_READ_KIND_NO_COMMITTED_RECORDS)
                        .setIsolation(committed).setTopic("t").setPartition(0));
        var definition = definition("c220").clearAssertions().addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(plan))
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setActorRead(declared));
        java.util.function.Function<String, String> start = key -> {
            var request = RemoteProto.CreateRunRequest.newBuilder().setIdempotencyKey(key).setDefinition(definition).addRequiredFeatures("scenario.workload-contract.v1").setTarget(target("scripted"))
                    .addRequiredFeatures("scenario.actor-workload.v1").addRequiredFeatures("scenario.action-ids.v1").addRequiredFeatures(ACTOR_REPORT_FEATURE).addRequiredFeatures("scenario.actor-read.v1").addRequiredFeatures("scenario.transaction-actors.v1")
                    .setActorBinding(RemoteProto.ActorBinding.newBuilder().setClientProfile("scripted-native"));
            String id = runIdOf(principal.scenarios.createRun(request.build()));
            awaitPublished(id);
            backend.last().request();
            // the plan's 50 ms window: the host measures it on its own clock from the activation observed above (S16), so a client that is to be judged on its
            // reads, and not on being early, has to have let it pass
            outwait(50);
            return id;
        };
        var prefix = readbackOf(2, uncommitted, observed(0, 0, null, "a"), observed(0, 2, "", "b"), observed(0, 3, null, "late"));

        String omitted = start.apply("c220-omitted");
        reportActorCompletion(omitted, typedReads());
        var invalid = awaitTerminal(omitted);
        assertThat(invalid.getOutcome().getKind()).as("a bare completion cannot establish the reads").isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
        assertThat(RUNS.isRunPass(invalid)).isFalse();

        String partial = start.apply("c220-partial");
        reportActorCompletion(partial, typedReads(prefix));
        assertThat(awaitTerminal(partial).getOutcome().getKind()).as("one read omitted").isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);

        String passing = start.apply("c220-matching");
        reportActorCompletion(passing, typedReads(prefix, windowOf(50)));
        assertThat(RUNS.isRunPass(awaitTerminal(passing))).as("matching reads, with a record beyond the prefix, pass").isTrue();

        record Differing(String name, RemoteProto.ActorReadObservation.Builder[] reads) {}
        for (var c : java.util.List.of(
                new Differing("value", reads(readbackOf(2, uncommitted, observed(0, 0, null, "x"), observed(0, 2, "", "b")), windowOf(50))),
                new Differing("null-key-reported-empty", reads(readbackOf(2, uncommitted, observed(0, 0, "", "a"), observed(0, 2, "", "b")), windowOf(50))),
                new Differing("empty-key-reported-null", reads(readbackOf(2, uncommitted, observed(0, 0, null, "a"), observed(0, 2, null, "b")), windowOf(50))),
                new Differing("offset-gap", reads(readbackOf(2, uncommitted, observed(0, 0, null, "a"), observed(0, 1, "", "b")), windowOf(50))),
                new Differing("partial-readback", reads(readbackOf(2, uncommitted, observed(0, 0, null, "a")), windowOf(50))),
                new Differing("isolation", reads(readbackOf(2, committed, observed(0, 0, null, "a"), observed(0, 2, "", "b")), windowOf(50))),
                new Differing("record-where-none-is-visible", reads(prefix, windowOf(50, observed(0, 0, null, "leak")))))) {
            String id = start.apply("c220-" + c.name());
            reportActorCompletion(id, typedReads(c.reads()));
            assertThat(awaitTerminal(id).getOutcome().getKind()).as(c.name()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED);
        }

        // A receipt that is not for exactly a declared read is refused and changes nothing; a valid report is still accepted after.
        String refused = start.apply("c220-refused");
        var wrongKind = readbackOf(3, uncommitted).setKind(RemoteProto.ActorReadKind.ACTOR_READ_KIND_READ_WINDOW);
        var foreignTopic = readbackOf(2, uncommitted, observed(0, 0, null, "a").setTopic("other"));
        for (var bad : java.util.List.of(
                reads(prefix, windowOf(49)),
                reads(readbackOf(1, uncommitted, observed(0, 0, null, "a"), observed(0, 2, "", "b")), windowOf(50)),
                reads(prefix, wrongKind),
                reads(foreignTopic, windowOf(50)),
                reads(readbackOf(2, RemoteProto.ReadIsolation.READ_ISOLATION_UNSPECIFIED), windowOf(50)),
                reads(prefix, prefix, windowOf(50)))) {
            assertThat(refusedWith(() -> reportActorCompletion(refused, typedReads(bad)))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        }
        assertThat(getRun(refused).getState()).isNotEqualTo(RemoteProto.RunState.RUN_STATE_TERMINAL);
        reportActorCompletion(refused, typedReads(prefix, windowOf(50)));
        assertThat(RUNS.isRunPass(awaitTerminal(refused))).isTrue();
    }

    private static RemoteProto.ActorWireObservation.Builder responseOf(int ordinal, RemoteProto.ActorWireKind kind, long offset, int... errors) {
        var response = RemoteProto.ActorWireObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#" + (ordinal))).setKind(kind);
        for (int e : errors) response.addErrorCodes(e);
        if (offset >= 0) response.setOffset(offset);
        return response;
    }

    private static RemoteProto.ActorWireObservation.Builder[] responses(RemoteProto.ActorWireObservation.Builder... responses) { return responses; }

    private RemoteProto.ActorCompletionReport typedResponses(RemoteProto.ActorWireObservation.Builder... responses) {
        var r = RemoteProto.ActorCompletionReport.newBuilder().addAllCompleted(java.util.stream.Stream.of(1, 2, 3, 4, 5).map(n -> studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#" + (n)).build()).toList())
                .addActors(RemoteProto.ActorObservation.newBuilder().setActor("wire"));
        for (var response : responses) r.addWireResponses(response.build());
        return r.build();
    }

    /**
     * #455: the exact-wire responses a typed actor plan declares (Produce, ListOffsets) are judged from what the client reports it
     * received. The same run passes with matching responses, fails with a differing code or offset, is never a pass when a response is
     * not reported, and a receipt that is malformed or not for exactly a declared request is refused and changes nothing.
     */
    @Test
    void c221_aTypedPlansDeclaredWireResponsesAreJudgedFromTheClientsReportAndAnOmittedOneIsNeverAPass() {
        var produce = RemoteProto.ActorWireKind.ACTOR_WIRE_KIND_PRODUCE;
        var list = RemoteProto.ActorWireKind.ACTOR_WIRE_KIND_LIST_OFFSET;
        var plan = RemoteProto.ActorWorkload.newBuilder().setTopic("t")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("wire").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_WIRE))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setOpen(RemoteProto.ActorRef.newBuilder().setActor("wire")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#2").setWireConnect(RemoteProto.ActorWireConnect.newBuilder().setActor("wire").setPartition(0).setTimeoutMillis(1000)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#3").setWireProduce(RemoteProto.ActorWireProduce.newBuilder().setActor("wire").setPartition(0).setVersion(7)
                        .setValue("x").setTimeoutMillis(1000)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#4").setWireListOffset(RemoteProto.ActorWireListOffset.newBuilder().setActor("wire").setPartition(0).setVersion(7)
                        .setTimestamp(-1).setTimeoutMillis(1000)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#5").setClose(RemoteProto.ActorRef.newBuilder().setActor("wire")));
        var declared = RemoteProto.ActorWireAssertion.newBuilder()
                .addResponses(RemoteProto.ActorWireExpectation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#3")).setKind(produce).setMatch(RemoteProto.ActorWireMatch.ACTOR_WIRE_MATCH_EXACT).addErrorCodes(10))
                .addResponses(RemoteProto.ActorWireExpectation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#4")).setKind(list).setMatch(RemoteProto.ActorWireMatch.ACTOR_WIRE_MATCH_EXACT).addErrorCodes(0).setOffset(4));
        var definition = definition("c221").clearAssertions().addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(plan))
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setActorWire(declared));
        java.util.function.Function<String, String> start = key -> {
            var request = RemoteProto.CreateRunRequest.newBuilder().setIdempotencyKey(key).setDefinition(definition).addRequiredFeatures("scenario.workload-contract.v1").setTarget(target("scripted"))
                    .addRequiredFeatures("scenario.actor-workload.v1").addRequiredFeatures("scenario.action-ids.v1").addRequiredFeatures(ACTOR_REPORT_FEATURE).addRequiredFeatures("scenario.actor-wire-response.v1").addRequiredFeatures(EXACT_WIRE_VERSIONS_FEATURE)
                    .addRequiredFeatures("scenario.direct-consumer.v1").addRequiredFeatures("scenario.protocol-actors.v1")
                    .setActorBinding(RemoteProto.ActorBinding.newBuilder().setClientProfile("scripted-native"));
            String id = runIdOf(principal.scenarios.createRun(request.build()));
            awaitPublished(id);
            backend.last().request();
            return id;
        };
        var refusal = responseOf(3, produce, -1, 10);
        var offsets = responseOf(4, list, 4, 0);

        String omitted = start.apply("c221-omitted");
        reportActorCompletion(omitted, typedResponses());
        var invalid = awaitTerminal(omitted);
        assertThat(invalid.getOutcome().getKind()).as("a bare completion cannot establish the responses").isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
        assertThat(RUNS.isRunPass(invalid)).isFalse();

        String partial = start.apply("c221-partial");
        reportActorCompletion(partial, typedResponses(refusal));
        assertThat(awaitTerminal(partial).getOutcome().getKind()).as("one response omitted").isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);

        String passing = start.apply("c221-matching");
        reportActorCompletion(passing, typedResponses(refusal, offsets));
        assertThat(RUNS.isRunPass(awaitTerminal(passing))).as("the responses the plan declares pass").isTrue();

        record Differing(String name, RemoteProto.ActorWireObservation.Builder[] responses) {}
        for (var c : java.util.List.of(
                new Differing("produce-succeeded", responses(responseOf(3, produce, -1, 0), offsets)),
                new Differing("produce-other-error", responses(responseOf(3, produce, -1, 6), offsets)),
                new Differing("list-error", responses(refusal, responseOf(4, list, 4, 1))),
                new Differing("list-offset", responses(refusal, responseOf(4, list, 5, 0))),
                new Differing("list-no-offset", responses(refusal, responseOf(4, list, -1, 0))))) {
            String id = start.apply("c221-" + c.name());
            reportActorCompletion(id, typedResponses(c.responses()));
            assertThat(awaitTerminal(id).getOutcome().getKind()).as(c.name()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED);
        }

        // A receipt that is not for exactly a declared request is refused and changes nothing; a valid report is still accepted after.
        String refused = start.apply("c221-refused");
        for (var bad : java.util.List.of(
                responses(responseOf(2, produce, -1, 0), refusal, offsets),                       // not a wire request
                responses(responseOf(9, produce, -1, 10), offsets),                               // no such action
                responses(responseOf(3, list, -1, 10), offsets),                                  // another kind
                responses(responseOf(3, RemoteProto.ActorWireKind.ACTOR_WIRE_KIND_UNSPECIFIED, -1, 10), offsets),
                responses(responseOf(3, produce, -1), offsets),                                   // no code
                responses(responseOf(3, produce, -1, 10, 10), offsets),                           // two codes for one response
                responses(responseOf(3, produce, 3, 10), offsets),                                // a Produce answers no offset
                responses(refusal, refusal, offsets))) {                                          // reported twice
            assertThat(refusedWith(() -> reportActorCompletion(refused, typedResponses(bad)))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        }
        assertThat(getRun(refused).getState()).isNotEqualTo(RemoteProto.RunState.RUN_STATE_TERMINAL);
        reportActorCompletion(refused, typedResponses(refusal, offsets));
        assertThat(RUNS.isRunPass(awaitTerminal(refused))).isTrue();
    }

    @Test
    void c102_theWorkloadReportIsAClaimRecordedOnceWithTheFinalSignalAndAnOracleThatCannotBeServedOrJudgedIsNeverPassed() {
        backend.faultsAdvertised = true;
        // A report nobody reads is refused (one given with a barrier cannot be written: the variants are exclusive), and refusing it leaves the run as it was.
        String plain = runIdOf(createRun("k1", definition("c102").addSteps(startWorkloadStep()).addSteps(awaitSignalStep("go")).addSteps(awaitWorkloadStep()).build()));
        awaitPublished(plain);
        assertThat(refusedWith(() -> signalWith(plain, report("a", 1)))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(getRun(plain).getWorkloadSignalled()).as("a refused report changed nothing").isFalse();
        assertThat(getRun(plain).getSignalledBarriersList()).isEmpty();
        signalBarrier(plain, "go");
        backend.last().request();
        signal(plain);
        assertThat(RUNS.isRunPass(awaitTerminal(plain))).isTrue();
        assertThat(refusedWith(() -> signalWith(plain, report("a", 1)))).as("no assertion of this run reads a report").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);

        // An oracle that reads the report records it once: the same one is idempotent and a different one is refused.
        RemoteProto.ScenarioDefinition effective = definition("c102b").clearAssertions()
                .addSteps(RemoteProto.ScenarioStep.newBuilder().setArm(RemoteProto.ArmStep.newBuilder().setRule(returnsError("r1"))))
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setFaultEffectiveness(RemoteProto.FaultEffectivenessAssertion.newBuilder().addRules("r1"))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep())
                .build();
        String reported = runIdOf(createRun("k2", effective));
        awaitPublished(reported);
        backend.last().request();
        signalWith(reported, report("a", 2));
        RemoteProto.Run done = awaitTerminal(reported);
        assertThat(signalWith(reported, report("a", 2))).as("the same report is idempotent").isEqualTo(getRun(reported));
        assertThat(refusedWith(() -> signalWith(reported, report("a", 3)))).as("a different one is refused").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_ALREADY_EXISTS);
        assertThat(getRun(reported)).as("and changes nothing").isEqualTo(done);
        assertThat(RUNS.isRunPass(done)).as("the fault never applied, so the oracle cannot judge: " + done).isFalse();
        assertThat(done.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);

        // A final signal given without a report cannot be given one afterwards.
        String bare = runIdOf(createRun("k3", effective));
        awaitPublished(bare);
        signal(bare);
        assertThat(awaitTerminal(bare).getOutcome().getKind()).as("no report to read").isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
        assertThat(refusedWith(() -> signalWith(bare, report("a", 1)))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_ALREADY_EXISTS);

        // Cancellation without a final claim cannot later acquire client evidence.
        String cancelled = runIdOf(createRun("cancelled-c102", effective));
        awaitPublished(cancelled);
        cancel(cancelled);
        RemoteProto.Run cancelledResult = awaitTerminal(cancelled);
        assertThat(refusedWith(() -> signalWith(cancelled, report("a", 1)))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(getRun(cancelled)).isEqualTo(cancelledResult);

        // The oracles over a log the backend cannot serve are unsupported, not judged.
        scriptPartitionEnd(1);
        RemoteProto.Run noLog = awaitTerminal(runIdOf(createRun("k4", definition("c102c").clearAssertions()
                .addSteps(witnessQuery("log", logQuery("t", 0), RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED))
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setNoLoss(RemoteProto.NoLossAssertion.newBuilder().addLogWitnesses("log"))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build())));
        assertThat(noLog.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSUPPORTED);
        assertThat(noLog.getOutcome().getMissingCapabilityIdsList()).contains("state.read.log");
        assertThat(RUNS.isRunPass(noLog)).isFalse();
    }

    // ---- C103, C104: the evidence export of a run (D7-18) ---------------------------------------------------------------------

    private RemoteProto.RunReportExport export(String runId) {
        return principal.scenarios.exportRunReport(RemoteProto.ExportRunReportRequest.newBuilder().setRunId(runId).build());
    }

    @Test
    void c103_aTerminalRunExportsItsEvidenceAsOneDeterministicDocumentThatAgreesWithTheRunAndStatesWhatItDidNotKnow() {
        scriptPartitionEnd(1);
        RemoteProto.ScenarioDefinition passing = definition("c103").addSteps(witnessAfter("ends", "t", 0))
                .addAssertions(stateInvariant("end of t-0", endOffset("ends", "t", 0, STATE_EXACTLY, 1L))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build();
        RemoteProto.Run done = runToEnd("k1", passing);
        RemoteProto.RunReportExport first = export(runIdOf(createRun("k1", passing)));
        String json = first.getDocument().toStringUtf8();

        assertThat(RUNS.isRunPass(done)).as(done.toString()).isTrue();
        assertThat(first.getSchema()).isEqualTo("kestrel.run-report.v1");
        assertThat(json).contains("\"schema\":\"kestrel.run-report.v1\"").contains("\"kind\":\"PASSED\"")
                .contains("\"name\":\"end of t-0\",\"passed\":true").contains("\"path\":\"1\",\"kind\":\"witness\",\"status\":\"COMPLETED\"")
                .contains("\"witnesses\":[{\"name\":\"ends\",\"kind\":\"partition-offsets\",\"answer\":\"present\"")
                .contains("\"complete\":true");
        assertThat(json).as("a summary, never event bodies or witness values").doesNotContain("highWatermark").doesNotContain("high_watermark")
                .doesNotContain("logStart");
        assertThat(export(runIdOf(createRun("k1", passing))).getDocument()).as("the same bytes on every read").isEqualTo(first.getDocument());

        RemoteProto.Run failed = runToEnd("k2", definition("c103b").addAssertions(count(0, REQUESTS, EXACTLY, 5L)).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build());
        String failedJson = export(runIdOf(createRun("k2", definition("c103b").addAssertions(count(0, REQUESTS, EXACTLY, 5L)).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build()))).getDocument().toStringUtf8();
        assertThat(failed.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED);
        assertThat(failedJson).contains("\"kind\":\"FAILED\"").contains("\"passed\":false");

        String waiting = runIdOf(createRun("k3", definition("c103c").addSteps(startWorkloadStep()).addSteps(awaitSignalStep("go")).addSteps(awaitWorkloadStep()).build()));
        awaitPublished(waiting);
        RemoteProto.Run cancelled = cancel(waiting);
        String cancelledJson = export(waiting).getDocument().toStringUtf8();
        assertThat(cancelled.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_CANCELLED);
        assertThat(cancelledJson).contains("\"kind\":\"CANCELLED\"").contains("\"evidence\":null").contains("\"verdictAssertions\":[]")
                .contains("\"diagnosticAssertions\":[]")
                .contains("\"status\":\"CANCELLED\"");
    }

    @Test
    void c104_aRunThatIsNotTerminalExportsNothingAndSaysToRetryAnUnknownRunIsNotFoundAndAnUnknownFeatureIsRefusedBeforeAnythingIsRead() {
        String waiting = runIdOf(createRun("k1", definition("c104").addSteps(startWorkloadStep()).addSteps(awaitSignalStep("go")).addSteps(awaitWorkloadStep()).build()));
        awaitPublished(waiting);

        try {
            export(waiting);
            throw new AssertionError("a run that is still going exported its evidence");
        } catch (StatusRuntimeException busy) {
            assertThat(RemoteClient.kindOf(busy)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_BUSY);
            assertThat(RemoteClient.detailOf(busy).getRetryable()).as("retry once the run has ended").isTrue();
        }
        assertThat(refusedWith(() -> export("run-nobody"))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        assertThat(refusedWith(() -> principal.scenarios.exportRunReport(RemoteProto.ExportRunReportRequest.newBuilder()
                .setRunId(waiting).addRequiredFeatures("scenario.report.v99").build()))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(refusedWith(() -> principal.scenarios.exportRunReport(RemoteProto.ExportRunReportRequest.newBuilder()
                .setRunId(waiting).addRequiredFeatures("scenario.export.v1").build())))
                .as("the feature of the export it replaced is not this one").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList())
                .contains("scenario.report.v1").doesNotContain("scenario.export.v1");
        cancel(waiting);
        assertThat(principal.scenarios.exportRunReport(RemoteProto.ExportRunReportRequest.newBuilder()
                .setRunId(waiting).addRequiredFeatures("scenario.report.v1").build()).getSchema()).isEqualTo("kestrel.run-report.v1");
        assertThat(export(waiting).getSchema()).as("once it has ended it can be exported").isEqualTo("kestrel.run-report.v1");
    }

    @Test
    void c137_aReportStatesTheDefinitionAndExecutionProvenanceKeepsVerdictAndDiagnosticAssertionsApartSaysWhenEvidenceWasNotCompleteAndNeverCarriesASecretOrAWitnessValue() {
        scriptPartitionEnd(1);
        RemoteProto.ScenarioDefinition passing = definition("c137").addSteps(witnessAfter("ends", "t", 0))
                .addAssertions(stateInvariant("end of t-0", endOffset("ends", "t", 0, STATE_EXACTLY, 1L))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build();
        String runId = runIdOf(createRun("k1", passing));
        awaitPublished(runId);
        backend.last().request();
        signal(runId);
        RemoteProto.Run done = awaitTerminal(runId);

        String json = export(runId).getDocument().toStringUtf8();

        assertThat(json).contains("\"provenance\":{\"definition\":{\"digest\":\"" + done.getProvenance().getDigest() + "\"")
                .contains("\"name\":\"c137\"").contains("\"requiredCapabilities\":[")
                .contains("\"execution\":{\"backend\":\"scripted\",\"implementationVersion\":null}");
        assertThat(json).as("the definition provenance is the run's own").contains("\"schemaVersion\":" + done.getProvenance().getSchemaVersion());
        assertThat(json).contains("\"verdictAssertions\":[").contains("{\"name\":\"end of t-0\",\"passed\":true").contains("\"diagnosticAssertions\":[]");
        assertThat(json).contains("\"evidenceScope\":\"summary\"").contains("\"complete\":true").contains("\"witnessValues\":\"omitted\"");
        // The execution target is private configuration: a target that carries a secret (this backend cannot honour it, so the run
        // ends unsupported) is reported as its backend alone.
        RemoteProto.ExecutionTarget protectedTarget = target("scripted").setSecurity(secured(PASSWORD_SECRET))
                .setEndpoints(RemoteProto.EndpointSpec.newBuilder().setBindHost("127.0.0.1").setBasePort(19092)).build();
        String secured = runIdOf(createRun("k3", passing, protectedTarget));
        awaitTerminal(secured);
        String securedJson = export(secured).getDocument().toStringUtf8();
        assertThat(securedJson).contains("\"execution\":{\"backend\":\"scripted\",\"implementationVersion\":null}");
        assertThat(securedJson + json).as("no credential and no private configuration").doesNotContain(PASSWORD_SECRET)
                .doesNotContain("PRIVATE KEY").doesNotContain("19092").doesNotContain("127.0.0.1");

        String waiting = runIdOf(createRun("k2", definition("c137b").addSteps(startWorkloadStep()).addSteps(awaitSignalStep("go")).addSteps(awaitWorkloadStep()).build()));
        awaitPublished(waiting);
        cancel(waiting);
        String incomplete = export(waiting).getDocument().toStringUtf8();
        assertThat(incomplete).as("a run that never judged a complete trace says it had no evidence").contains("\"evidence\":null")
                .contains("\"evidenceScope\":\"summary\"").contains("\"provenance\":{\"definition\":{");
    }

    // ---- C105 .. C111: group and topology witnesses, the group recovery and transaction visibility oracles (D4-02, D1-11, D7-15, D7-16) ----

    private static RemoteProto.StateQuery groupStateQuery(String group) {
        return RemoteProto.StateQuery.newBuilder().setGroupState(RemoteProto.GroupStateQuery.newBuilder().setGroup(group)).build();
    }

    private static RemoteProto.StateQuery topologyQuery(List<String> topics, List<String> groups) {
        return RemoteProto.StateQuery.newBuilder().setTopology(
                RemoteProto.TopologyQuery.newBuilder().addAllTopics(topics).addAllGroups(groups)).build();
    }

    private static StateValue.GroupMemberState member(String id, TopicPartition... assigned) {
        Map<String, Set<Integer>> assignment = new java.util.HashMap<>();
        for (TopicPartition tp : assigned) {
            assignment.computeIfAbsent(tp.topic(), k -> new java.util.HashSet<>()).add(tp.partition());
        }
        return new StateValue.GroupMemberState(id, java.util.Optional.empty(), assignment);
    }

    private static StateSnapshot groupSnapshot(StateRequest request, String group, boolean exists, String state, long epoch,
                                               List<StateValue.GroupMemberState> members, OptionalLong frontier) {
        return snapshot(request.query(), new StateValue.GroupStateValue(group, exists, exists ? state : "", exists ? epoch : 0, exists ? members : List.of()),
                frontier, frontier.isPresent() ? ConsistencyGuarantee.AT_LEAST_FRONTIER : ConsistencyGuarantee.UNORDERED);
    }

    @Test
    void c105_aGroupStateWitnessListsTheMembersAndTheirAssignmentAndAGroupTheBackendNeverHeardOfIsAbsentNotEmpty() {
        backend.stateScript = request -> {
            String group = ((StateQuery.GroupState) request.query()).group();
            return group.equals("g")
                    ? groupSnapshot(request, "g", true, "Stable", 4, List.of(member("m1", T0), member("m2", T1)), OptionalLong.of(7))
                    : groupSnapshot(request, group, false, "", 0, List.of(), OptionalLong.of(7));
        };
        String id = open("k1").getSessionId();
        RemoteReader reader = new RemoteReader();

        RemoteProto.StateWitness known = session.state.readState(read(id, groupStateQuery("g"), RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER));
        RemoteProto.StateWitness unknown = session.state.readState(read(id, groupStateQuery("nobody"), RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER));

        assertThat(reader.witness(known)).isEqualTo(RemoteReader.WitnessReading.PRESENT);
        RemoteProto.GroupStateValue value = known.getPresent().getGroupState();
        assertThat(value.getExists()).isTrue();
        assertThat(value.getState()).isEqualTo("Stable");
        assertThat(value.getEpoch()).isEqualTo(4);
        assertThat(value.hasProtocol()).as("a protocol the backend did not report is not stated, never a default").isFalse();
        assertThat(value.getMembersList()).extracting(RemoteProto.GroupStateValue.Member::getMemberId).containsExactly("m1", "m2");
        assertThat(value.getMembers(0).hasInstanceId()).isFalse();
        assertThat(value.getMembers(0).getAssignment(0).getTopic()).isEqualTo("t");
        assertThat(value.getMembers(0).getAssignment(0).getPartitionsList()).containsExactly(0);
        assertThat(known.getQuery().getGroupState().getGroup()).as("a witness is self describing").isEqualTo("g");
        assertThat(reader.frontier(known)).hasValue(7);
        assertThat(reader.witness(unknown)).isEqualTo(RemoteReader.WitnessReading.PRESENT);
        assertThat(unknown.getPresent().getGroupState().getExists()).as("a group that does not exist is not an empty one").isFalse();
        assertThat(unknown.getPresent().getGroupState().hasState() || unknown.getPresent().getGroupState().hasEpoch()
                || unknown.getPresent().getGroupState().getMembersCount() > 0).isFalse();
    }

    @Test
    void c106_aTopologyWitnessStatesTheBrokersEachNamedTopicAndGroupCoordinatorAndALeaderEpochNotReportedIsNotZero() {
        backend.stateScript = request -> snapshot(request.query(), new StateValue.TopologyValue(
                List.of(0, 1),
                List.of(new StateValue.TopicTopology("t", true, "id-t", 1, List.of(
                                new StateValue.PartitionLeader(1, 1, java.util.OptionalInt.empty()),
                                new StateValue.PartitionLeader(0, 0, java.util.OptionalInt.of(2)))),
                        new StateValue.TopicTopology("gone", false, "", 0, List.of())),
                List.of(new StateValue.GroupCoordinator("g", 1))), OptionalLong.empty(), ConsistencyGuarantee.UNORDERED);
        String id = open("k1").getSessionId();

        RemoteProto.StateWitness witness = session.state.readState(
                read(id, topologyQuery(List.of("gone", "t"), List.of("g")), RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED));

        RemoteProto.TopologyValue value = witness.getPresent().getTopology();
        assertThat(value.getBrokersList()).containsExactly(0, 1);
        assertThat(value.getTopicsList()).extracting(RemoteProto.TopologyValue.Topic::getTopic).as("in name order").containsExactly("gone", "t");
        RemoteProto.TopologyValue.Topic gone = value.getTopics(0);
        assertThat(gone.getExists()).isFalse();
        assertThat(gone.hasTopicId() || gone.hasReplicationFactor() || gone.getPartitionsCount() > 0)
                .as("a topic that does not exist is not one with no partitions").isFalse();
        RemoteProto.TopologyValue.Topic t = value.getTopics(1);
        assertThat(t.getTopicId()).isEqualTo("id-t");
        assertThat(t.getPartitionsList()).extracting(RemoteProto.TopologyValue.PartitionLeader::getPartition).as("in partition order").containsExactly(0, 1);
        assertThat(t.getPartitions(0).getLeaderEpoch()).isEqualTo(2);
        assertThat(t.getPartitions(1).hasLeaderEpoch()).as("an epoch the backend does not report is not 0").isFalse();
        assertThat(value.getCoordinators(0).getCoordinator()).isEqualTo(1);
        assertThat(witness.hasFrontier()).isFalse();
    }

    @Test
    void c107_aGroupOrTopologyQueryThatNamesNothingIsRefusedInvalidAndTheBackendIsNotAsked() {
        backend.stateScript = request -> {
            throw new AssertionError("the backend must not be asked");
        };
        String id = open("k1").getSessionId();

        for (RemoteProto.StateQuery bad : List.of(groupStateQuery(""), groupStateQuery("   "), topologyQuery(List.of(), List.of()),
                topologyQuery(List.of(""), List.of()), topologyQuery(List.of(), List.of(" ")))) {
            assertThat(refusedWith(() -> session.state.readState(read(id, bad, RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED))))
                    .as(bad.toString()).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        }
        assertThat(backend.stateReads.get()).isZero();
    }

    @Test
    void c108_aGroupOrTopologyValueThatContradictsItselfIsUnrecognisedAndNeverReadAsAnEmptyGroupOrTopic() {
        RemoteReader reader = new RemoteReader();
        RemoteProto.StateGuarantee unordered = RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED;
        RemoteProto.StateWitness existsWithoutState = RemoteProto.StateWitness.newBuilder().setGuarantee(unordered).setPresent(
                RemoteProto.StateValue.newBuilder().setGroupState(RemoteProto.GroupStateValue.newBuilder().setGroup("g").setExists(true))).build();
        RemoteProto.StateWitness absentWithMembers = RemoteProto.StateWitness.newBuilder().setGuarantee(unordered).setPresent(
                RemoteProto.StateValue.newBuilder().setGroupState(RemoteProto.GroupStateValue.newBuilder().setGroup("g").setExists(false)
                        .addMembers(RemoteProto.GroupStateValue.Member.newBuilder().setMemberId("m")))).build();
        RemoteProto.StateWitness topicExistsWithoutId = RemoteProto.StateWitness.newBuilder().setGuarantee(unordered).setPresent(
                RemoteProto.StateValue.newBuilder().setTopology(RemoteProto.TopologyValue.newBuilder().addTopics(
                        RemoteProto.TopologyValue.Topic.newBuilder().setTopic("t").setExists(true)))).build();
        RemoteProto.StateWitness fine = RemoteProto.StateWitness.newBuilder().setGuarantee(unordered).setPresent(
                RemoteProto.StateValue.newBuilder().setGroupState(RemoteProto.GroupStateValue.newBuilder().setGroup("g").setExists(false))).build();

        for (RemoteProto.StateWitness bad : List.of(existsWithoutState, absentWithMembers, topicExistsWithoutId)) {
            assertThat(reader.witness(bad)).as(bad.toString()).isEqualTo(RemoteReader.WitnessReading.UNRECOGNISED);
        }
        assertThat(reader.witness(fine)).isEqualTo(RemoteReader.WitnessReading.PRESENT);
    }

    private static RemoteProto.ScenarioAssertion groupRecovery(String after, String before, int minimumMembers, RemoteProto.TopicPartitionRef... assigned) {
        RemoteProto.GroupRecoveryAssertion.Builder b = RemoteProto.GroupRecoveryAssertion.newBuilder().setAfter(after).addAllAssigned(List.of(assigned));
        if (before != null) {
            b.setBefore(before);
        }
        if (minimumMembers >= 0) {
            b.setMinimumMembers(minimumMembers);
        }
        return RemoteProto.ScenarioAssertion.newBuilder().setGroupRecovery(b).build();
    }

    private static RemoteProto.ScenarioAssertion transactionVisibility(String during, String after, RemoteProto.TopicPartitionRef partition) {
        RemoteProto.TransactionVisibilityAssertion.Builder b = RemoteProto.TransactionVisibilityAssertion.newBuilder().setDuring(during).setAfter(after);
        if (partition != null) {
            b.setPartition(partition);
        }
        return RemoteProto.ScenarioAssertion.newBuilder().setTransactionVisibility(b).build();
    }

    @Test
    void c109_aRunJudgesGroupRecoveryOnTheGroupWitnessesPassesWhenTheGroupRebalancedAndSettledFailsConclusivelyWhenItDidNotAndIsUnsupportedWithoutTheWitness() {
        backend.statesAdvertised = true;
        java.util.concurrent.atomic.AtomicInteger reads = new java.util.concurrent.atomic.AtomicInteger();
        long[] epochs = {3, 4};
        backend.stateScript = request -> {
            int n = reads.getAndIncrement() % 2;
            return groupSnapshot(request, "g", true, "Stable", epochs[n], List.of(member("m1", T0), member("m2", T1)), OptionalLong.of(n == 0 ? 2 : 9));
        };
        RemoteProto.ScenarioDefinition.Builder base = definition("c109")
                .addSteps(witnessQuery("before", groupStateQuery("g"), RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER))
                .addSteps(witnessQuery("after", groupStateQuery("g"), RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER)).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep());

        RemoteProto.Run passed = runToEnd("k1", base.clone().addAssertions(groupRecovery("after", "before", 2, ref("t", 0), ref("t", 1))).build());
        assertThat(RUNS.isRunPass(passed)).as(passed.toString()).isTrue();

        epochs[1] = 3;
        reads.set(0);
        RemoteProto.Run noRebalance = runToEnd("k2", base.clone().addAssertions(groupRecovery("after", "before", 2, ref("t", 0), ref("t", 1))).build());
        assertThat(noRebalance.getOutcome().getKind()).as(noRebalance.toString()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED);
        assertThat(noRebalance.getOutcome().getAssertionsList()).anyMatch(a -> !a.getPassed() && a.getDetail().contains("never rebalanced"));

        reads.set(0);
        RemoteProto.Run tooFew = runToEnd("k3", base.clone().addAssertions(groupRecovery("after", null, 3, ref("t", 0))).build());
        assertThat(tooFew.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED);

        RemoteProto.Run ghost = runToEnd("k4", base.clone().addAssertions(groupRecovery("never-taken", null, 1, ref("t", 0))).build());
        assertThat(ghost.getOutcome().getKind()).as("a witness no step took: " + ghost).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);

        backend.notAdvertised = Set.of("state.read.group-state");
        RemoteProto.Run unsupported = awaitTerminal(runIdOf(createRun("k5", base.clone().addAssertions(groupRecovery("after", null, 1, ref("t", 0))).build())));
        assertThat(unsupported.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSUPPORTED);
        assertThat(unsupported.getOutcome().getMissingCapabilityIdsList()).contains("state.read.group-state");
        assertThat(RUNS.isRunPass(unsupported)).isFalse();
    }

    @Test
    void c110_aRunJudgesTransactionVisibilityOnOffsetsAndCountsOnlyAndAWitnessWithoutALastStableOffsetOrAFieldTheBackendLacksIsNeverAPass() {
        backend.statesAdvertised = true;
        java.util.concurrent.atomic.AtomicInteger reads = new java.util.concurrent.atomic.AtomicInteger();
        long[] closing = {6};
        boolean[] reportsLso = {true};
        backend.stateScript = request -> {
            int n = reads.getAndIncrement() % 2;
            long hwm = n == 0 ? 5 : 6;
            long lso = n == 0 ? 2 : closing[0];
            return snapshot(request.query(), new StateValue.PartitionOffsetsValue(Map.of(T0,
                    new StateValue.PartitionOffset(0, hwm, reportsLso[0] ? OptionalLong.of(lso) : OptionalLong.empty()))),
                    OptionalLong.of(n == 0 ? 3 : 9), ConsistencyGuarantee.AT_LEAST_FRONTIER);
        };
        RemoteProto.StateQuery offsets = offsets(ref("t", 0));
        RemoteProto.ScenarioDefinition.Builder base = definition("c110")
                .addSteps(witnessQuery("during", offsets, RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER))
                .addSteps(witnessQuery("after", offsets, RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER))
                .addAssertions(transactionVisibility("during", "after", ref("t", 0))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep());

        assertThat(RUNS.isRunPass(runToEnd("k1", base.clone().build()))).isTrue();

        closing[0] = 2;
        reads.set(0);
        RemoteProto.Run held = runToEnd("k2", base.clone().build());
        assertThat(held.getOutcome().getKind()).as(held.toString()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED);
        assertThat(held.getOutcome().getAssertionsList()).anyMatch(a -> !a.getPassed() && a.getDetail().contains("did not meet"));

        reportsLso[0] = false;
        reads.set(0);
        RemoteProto.Run unreported = runToEnd("k3", base.clone().build());
        assertThat(unreported.getOutcome().getKind()).as("not reported is not the high watermark: " + unreported)
                .isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);

        backend.notAdvertised = Set.of("state.field.partition-offsets.last-stable-offset");
        RemoteProto.Run unsupported = awaitTerminal(runIdOf(createRun("k4", base.clone().build())));
        assertThat(unsupported.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSUPPORTED);
        assertThat(unsupported.getOutcome().getMissingCapabilityIdsList()).contains("state.field.partition-offsets.last-stable-offset");
    }

    @Test
    void c111_aGroupRecoveryOrTransactionVisibilityThatCannotMeanOneThingIsRefusedBeforeAnyRunRecordOrClusterAndAValidOneAnswersWhatItNeeds() {
        backend.statesAdvertised = true;
        RemoteProto.StateQuery offsets = offsets(ref("t", 0));
        RemoteProto.ScenarioDefinition.Builder base = definition("n")
                .addSteps(witnessQuery("a", groupStateQuery("g"), RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER))
                .addSteps(witnessQuery("during", offsets, RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER))
                .addSteps(witnessQuery("after", offsets, RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER)).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep());
        Map<String, RemoteProto.ScenarioDefinition> invalid = new java.util.LinkedHashMap<>();
        invalid.put("a group recovery with no minimum", base.clone().addAssertions(groupRecovery("a", null, -1, ref("t", 0))).build());
        invalid.put("a group recovery with zero members required", base.clone().addAssertions(groupRecovery("a", null, 0, ref("t", 0))).build());
        invalid.put("a group recovery assigning nothing", base.clone().addAssertions(groupRecovery("a", null, 1)).build());
        invalid.put("a group recovery with no witness", base.clone().addAssertions(groupRecovery("", null, 1, ref("t", 0))).build());
        invalid.put("a transaction visibility with no partition", base.clone().addAssertions(transactionVisibility("during", "after", null)).build());
        invalid.put("a transaction visibility with one witness twice", base.clone().addAssertions(transactionVisibility("after", "after", ref("t", 0))).build());
        invalid.put("a transaction visibility with no witness", base.clone().addAssertions(transactionVisibility("", "after", ref("t", 0))).build());
        for (Map.Entry<String, RemoteProto.ScenarioDefinition> entry : invalid.entrySet()) {
            assertThat(refusedWith(() -> principal.scenarios.validateScenario(validating(entry.getValue()))))
                    .as(entry.getKey()).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        }
        assertThat(backend.sessions).as("nothing was provisioned").isEmpty();

        RemoteProto.ScenarioDefinition valid = base.clone()
                .addAssertions(groupRecovery("a", null, 1, ref("t", 0)))
                .addAssertions(transactionVisibility("during", "after", ref("t", 0))).build();
        assertThat(principal.scenarios.validateScenario(validating(valid)).getRequiredCapabilityIdsList())
                .contains("state.read.group-state", "state.read.partition-offsets", "state.guarantee.at-least-frontier",
                        "state.field.partition-offsets.last-stable-offset");
    }

    @Test
    void c112_aRunJudgesRecoveryOnTheTraceOfARealRetryingClientPassesWhenItGotACleanResponseAfterTheFaultFailsWhenItNeverDidAndIsNeverAPassForAFaultThatNeverApplied() {
        // The scripted double advertises no response events, so here the run is UNSUPPORTED naming what recovery reads, and a recovery
        // that states no bound or no rule never starts. The pass, the conclusive failure and the never-applied rule are decided on the
        // trace of a real retrying client in the Go suite, against the real sidecar.
        backend.faultsAdvertised = true;
        RemoteProto.ScenarioDefinition.Builder base = definition("c112").addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setRecovery(
                RemoteProto.RecoveryAssertion.newBuilder().setRuleId("r1").setApiKey(0).setWithinMillis(30000))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep());
        RemoteProto.Run unsupported = awaitTerminal(runIdOf(createRun("k1", base.build())));

        assertThat(unsupported.getOutcome().getKind()).as(unsupported.toString()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSUPPORTED);
        assertThat(unsupported.getOutcome().getMissingCapabilityIdsList()).contains("observation.event.response-written");
        assertThat(RUNS.isRunPass(unsupported)).isFalse();
        assertThat(refusedWith(() -> principal.scenarios.validateScenario(validating(definition("n").addAssertions(
                RemoteProto.ScenarioAssertion.newBuilder().setRecovery(RemoteProto.RecoveryAssertion.newBuilder().setRuleId("r1").setApiKey(0))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build()))))
                .as("no bound").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> principal.scenarios.validateScenario(validating(definition("n").addAssertions(
                RemoteProto.ScenarioAssertion.newBuilder().setRecovery(RemoteProto.RecoveryAssertion.newBuilder().setApiKey(0).setWithinMillis(10))).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build()))))
                .as("no rule").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
    }

    // ---- C113, C114: timed release of a hold and ResetConnection on the wire (D2-09, D2-10, D2-03) ----

    private static RemoteProto.FaultRuleSpec timedHold(String ruleId, boolean response, Integer millis) {
        RemoteProto.FaultRuleSpec base = response ? withholdsResponse(ruleId) : holdsRequest(ruleId);
        RemoteProto.FaultAction.Builder action = RemoteProto.FaultAction.newBuilder();
        if (response) {
            RemoteProto.WithholdResponseAction.Builder b = RemoteProto.WithholdResponseAction.newBuilder();
            if (millis != null) {
                b.setReleaseAfterMillis(millis);
            }
            action.setWithholdResponse(b);
        } else {
            RemoteProto.HoldRequestAction.Builder b = RemoteProto.HoldRequestAction.newBuilder();
            if (millis != null) {
                b.setReleaseAfterMillis(millis);
            }
            action.setHoldRequest(b);
        }
        return base.toBuilder().setAction(action).build();
    }

    @Test
    void c113_aHoldCanCarryABoundThatReleasesItByItselfAndABoundOutOfRangeIsRefusedAndABoundTheBackendLacksIsUnsupportedNamingTheCell() {
        String id = openWithHolds("k1");

        assertThat(stateOf(arm(id, "a1", timedHold("h1", false, 1500)))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(stateOf(arm(id, "a2", timedHold("w1", true, 600000)))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().ruleOf("h1").action()).isEqualTo(studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.HoldRequest.after(java.time.Duration.ofMillis(1500)));
        assertThat(backend.last().ruleOf("w1").action()).isEqualTo(studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.WithholdResponse.after(java.time.Duration.ofMinutes(10)));
        assertThat(arm(id, "a1", timedHold("h1", false, 1500))).as("a retried arm returns the record").isNotNull();
        assertThat(refusedWith(() -> arm(id, "a1", timedHold("h1", false, 2500)))).as("the bound is part of the request")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
        for (int bad : new int[] {0, 600001, -1}) {
            assertThat(refusedWith(() -> arm(id, "b" + bad, timedHold("h9", false, bad)))).as("bound " + bad + " ms")
                    .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
            assertNoRecord(id, "b" + bad);
        }
        assertThat(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList())
                .contains("fault.hold.timed.v1");

        backend.notAdvertised = Set.of("fault.before-apply.hold.api-0.bound");
        String lacking = open("k2").getSessionId();
        try {
            arm(lacking, "a1", timedHold("h2", false, 1000));
            throw new AssertionError("a bound the backend lacks was armed");
        } catch (StatusRuntimeException refused) {
            assertThat(RemoteClient.kindOf(refused)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
            assertThat(RemoteClient.detailOf(refused).getMissingCapabilityIdsList()).containsExactly("fault.before-apply.hold.api-0.bound");
        }
        assertNoRecord(lacking, "a1");
        assertThat(stateOf(arm(lacking, "a2", holdsRequest("h3")))).as("signal-only is still honoured").isEqualTo(RemoteProto.OperationState.SUCCEEDED);
    }

    @Test
    void c114_aConnectionResetIsArmedLikeADisconnectOnlyWhereTheSessionAdvertisesItAndIsRefusedUnsupportedNamingTheCellOtherwise() {
        backend.faultsAdvertised = true;
        String id = open("k1").getSessionId();
        RemoteProto.FaultRuleSpec reset = RemoteProto.FaultRuleSpec.newBuilder().setRuleId("r1").setSelector(produceOfT0())
                .setPhase(RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY)
                .setAction(RemoteProto.FaultAction.newBuilder().setResetConnection(RemoteProto.ResetConnectionAction.getDefaultInstance())).build();

        assertThat(stateOf(arm(id, "a1", reset))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().ruleOf("r1").action()).isEqualTo(new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.ResetConnection());
        assertThat(refusedWith(() -> arm(id, "a1", reset.toBuilder().setRuleId("r2").build()))).as("a reset is not a disconnect, nor another rule")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
        assertThat(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList())
                .contains("fault.action.reset-connection.v1");

        backend.notAdvertised = Set.of("fault.before-apply.reset.api-0");
        String lacking = open("k2").getSessionId();
        try {
            arm(lacking, "a1", reset);
            throw new AssertionError("a reset the backend lacks was armed");
        } catch (StatusRuntimeException refused) {
            assertThat(RemoteClient.kindOf(refused)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
            assertThat(RemoteClient.detailOf(refused).getMissingCapabilityIdsList()).containsExactly("fault.before-apply.reset.api-0");
        }
        assertNoRecord(lacking, "a1");
    }

    // ---- C115 .. C119: connection rules on the wire (ADR-0017, "Decisions for review (connection rules)") ----

    private static RemoteProto.ConnectionActionSpec refuseAction() {
        return RemoteProto.ConnectionActionSpec.newBuilder().setRefuse(RemoteProto.RefuseConnectionAction.getDefaultInstance()).build();
    }

    private static RemoteProto.ConnectionRuleSpec connection(String ruleId, int count, RemoteProto.ConnectionActionSpec action) {
        RemoteProto.ConnectionRuleSpec.Builder rule = RemoteProto.ConnectionRuleSpec.newBuilder().setRuleId(ruleId)
                .setSelector(RemoteProto.ConnectionSelectorSpec.newBuilder().setCount(count));
        if (action != null) {
            rule.setAction(action);
        }
        return rule.build();
    }

    private static RemoteProto.ConnectionRuleSpec refusing(String ruleId, int count) {
        return connection(ruleId, count, refuseAction());
    }

    private static RemoteProto.ConnectionActionSpec stopReading(Integer millis) {
        RemoteProto.StopReadingAction.Builder b = RemoteProto.StopReadingAction.newBuilder();
        if (millis != null) {
            b.setReleaseAfterMillis(millis);
        }
        return RemoteProto.ConnectionActionSpec.newBuilder().setStopReading(b).build();
    }

    private static RemoteProto.ConnectionActionSpec stallInput(Long bytes, Integer millis) {
        RemoteProto.StallInputAction.Builder b = RemoteProto.StallInputAction.newBuilder();
        if (bytes != null) {
            b.setAfterBytes(bytes);
        }
        if (millis != null) {
            b.setReleaseAfterMillis(millis);
        }
        return RemoteProto.ConnectionActionSpec.newBuilder().setStallInput(b).build();
    }

    private static RemoteProto.ConnectionActionSpec stallOutput(Long bytes, Integer millis) {
        RemoteProto.StallOutputAction.Builder b = RemoteProto.StallOutputAction.newBuilder();
        if (bytes != null) {
            b.setAfterBytes(bytes);
        }
        if (millis != null) {
            b.setReleaseAfterMillis(millis);
        }
        return RemoteProto.ConnectionActionSpec.newBuilder().setStallOutput(b).build();
    }

    private static RemoteProto.ConnectionActionSpec blackhole(Long input, Long output, Integer millis) {
        RemoteProto.BlackholeAction.Builder b = RemoteProto.BlackholeAction.newBuilder();
        if (input != null) {
            b.setInputAfterBytes(input);
        }
        if (output != null) {
            b.setOutputAfterBytes(output);
        }
        if (millis != null) {
            b.setReleaseAfterMillis(millis);
        }
        return RemoteProto.ConnectionActionSpec.newBuilder().setBlackhole(b).build();
    }

    private RemoteProto.Operation armConnection(String sessionId, String key, RemoteProto.ConnectionRuleSpec rule) {
        return session.faults.armConnectionRule(RemoteProto.ArmConnectionRuleRequest.newBuilder()
                .setSessionId(sessionId).setIdempotencyKey(key).setRule(rule).build());
    }

    private RemoteProto.Operation disarmConnection(String sessionId, String key, String ruleId) {
        return session.faults.disarmConnectionRule(RemoteProto.DisarmConnectionRuleRequest.newBuilder()
                .setSessionId(sessionId).setIdempotencyKey(key).setRuleId(ruleId).build());
    }

    private RemoteProto.ConnectionRuleStatus connectionStatus(String sessionId, String ruleId) {
        return session.faults.getConnectionRule(
                RemoteProto.GetConnectionRuleRequest.newBuilder().setSessionId(sessionId).setRuleId(ruleId).build());
    }

    private List<String> connectionRulesIn(String sessionId) {
        return session.faults.listConnectionRules(RemoteProto.ListConnectionRulesRequest.newBuilder().setSessionId(sessionId).build())
                .getArmedRuleIdsList();
    }

    private RemoteProto.WaitConnectionRuleResponse waitConnection(String sessionId, String ruleId, long millis) {
        return session.faults.waitConnectionRule(RemoteProto.WaitConnectionRuleRequest.newBuilder().setSessionId(sessionId).setRuleId(ruleId)
                .setKind(RemoteProto.ConnectionRuleWaitKind.CONNECTION_RULE_WAIT_KIND_REFUSED).setTimeoutMillis((int) millis).build());
    }

    private RemoteProto.WaitConnectionRuleResponse waitConnectionStalled(String sessionId, String ruleId, long millis) {
        return session.faults.waitConnectionRule(RemoteProto.WaitConnectionRuleRequest.newBuilder().setSessionId(sessionId).setRuleId(ruleId)
                .setKind(RemoteProto.ConnectionRuleWaitKind.CONNECTION_RULE_WAIT_KIND_STALLED).setTimeoutMillis((int) millis).build());
    }

    @Test
    void c161_aWaitOnAStallRuleFindsTheStalledConnectionAndAWaitForTheOtherKindIsRefusedAndAReaderTakesNoOtherEventForAStall() {
        String id = openWithConnectionFaults("k1");
        armConnection(id, "a1", refusing("c1", 1));
        armConnection(id, "a2", connection("c2", 1, stopReading(1000)));

        assertThat(waitConnectionStalled(id, "c2", 100).getResultCase()).as("nothing was stalled yet: a timeout, not an absence")
                .isEqualTo(RemoteProto.WaitConnectionRuleResponse.ResultCase.TIMED_OUT);

        backend.last().stalled("c2");
        RemoteProto.WaitConnectionRuleResponse found = waitConnectionStalled(id, "c2", 5000);
        assertThat(found.getResultCase()).isEqualTo(RemoteProto.WaitConnectionRuleResponse.ResultCase.STALLED);
        assertThat(found.getStalled().getConnectionStalled().getRuleId()).isEqualTo("c2");
        assertThat(found.getStalled().getConnectionStalled().getConnectionId()).isNotBlank();
        assertThat(waitConnectionStalled(id, "c2", 100).getResultCase()).as("an event that preceded the call is found again")
                .isEqualTo(RemoteProto.WaitConnectionRuleResponse.ResultCase.STALLED);

        assertThat(refusedWith(() -> waitConnection(id, "c2", 100))).as("a stall is not waited on as a refusal")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> waitConnectionStalled(id, "c1", 100))).as("a refuse rule is not waited on as a stall")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);

        armConnection(id, "a3", connection("c3", 1, stopReading(1000)));
        backend.last().stalled("c3");
        armConnection(id, "a4", connection("c4", 1, stopReading(1000)));
        assertThat(waitConnectionStalled(id, "c4", 100).getResultCase()).as("another rule's stall is not evidence for this one")
                .isEqualTo(RemoteProto.WaitConnectionRuleResponse.ResultCase.TIMED_OUT);

        RemoteReader reader = new RemoteReader();
        RemoteProto.ObservedEvent stalledEvent = RemoteProto.ObservedEvent.newBuilder().setConnectionStalled(
                RemoteProto.ObservedEvent.ConnectionStalled.newBuilder().setRuleId("c2")).build();
        assertThat(reader.connectionWait(RemoteProto.WaitConnectionRuleResponse.newBuilder().setStalled(stalledEvent).build()))
                .isEqualTo(RemoteReader.ConnectionWaitReading.STALLED);
        assertThat(reader.connectionWait(RemoteProto.WaitConnectionRuleResponse.newBuilder()
                .setStalled(RemoteProto.ObservedEvent.getDefaultInstance()).build()))
                .as("a stalled result that is no stall").isEqualTo(RemoteReader.ConnectionWaitReading.UNRECOGNISED);
    }

    private String openWithConnectionFaults(String key) {
        backend.faultsAdvertised = true;
        backend.connectionFaultsAdvertised = true;
        return open(key).getSessionId();
    }

    @Test
    void c115_aConnectionRuleIsArmedLikeARequestRuleForAKnownActionAndABoundedCountAndAnythingIncompleteIsRefusedBeforeARecord() {
        String id = openWithConnectionFaults("k1");

        assertThat(stateOf(armConnection(id, "a1", refusing("c1", 3)))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        var armed = backend.last().connectionRuleOf("c1");
        assertThat(armed.selector()).isEqualTo(studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule.ConnectionSelector.next(3));
        assertThat(armed.action()).isEqualTo(new studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule.ConnectionAction.Refuse());
        assertThat(armConnection(id, "a1", refusing("c1", 3))).as("a retry returns the record").isNotNull();
        assertThat(backend.arms.get()).as("and never executes twice").isEqualTo(1);
        assertThat(refusedWith(() -> armConnection(id, "a1", refusing("c1", 4)))).as("the count is part of the request")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
        assertThat(refusedWith(() -> armConnection(id, "a1", connection("c1", 3, stopReading(1000)))))
                .as("so is the action").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);

        assertThat(stateOf(armConnection(id, "a2", connection("c2", 1, stallInput(100L, 2000))))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().connectionRuleOf("c2").action()).isEqualTo(
                new studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule.ConnectionAction.StallInput(100, java.time.Duration.ofSeconds(2)));
        assertThat(stateOf(armConnection(id, "a3", connection("c3", 1, stallOutput(0L, 60000))))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(stateOf(armConnection(id, "a4", connection("c4", 1, blackhole(10L, 0L, 1))))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(stateOf(armConnection(id, "a5", connection("c5", 1, stopReading(500))))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        RemoteProto.ConnectionRuleSpec scoped = refusing("c6", 1).toBuilder()
                .setSelector(RemoteProto.ConnectionSelectorSpec.newBuilder().setCount(1).setBrokerId(0)).build();
        assertThat(stateOf(armConnection(id, "a6", scoped))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().connectionRuleOf("c6").selector()).isEqualTo(
                studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule.ConnectionSelector.nextOn(
                        new studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId(0), 1));

        int armsBefore = backend.arms.get();
        java.util.Map<String, RemoteProto.ConnectionRuleSpec> invalid = new java.util.LinkedHashMap<>();
        invalid.put("zero", refusing("x1", 0));
        invalid.put("too many", refusing("x2", 1001));
        invalid.put("no action", connection("x3", 1, null));
        invalid.put("no id", refusing("", 1));
        invalid.put("stop no bound", connection("x4", 1, stopReading(null)));
        invalid.put("stop zero bound", connection("x5", 1, stopReading(0)));
        invalid.put("stop long bound", connection("x6", 1, stopReading(60001)));
        invalid.put("stall in no bytes", connection("x7", 1, stallInput(null, 1000)));
        invalid.put("stall in zero bytes", connection("x8", 1, stallInput(0L, 1000)));
        invalid.put("stall out no bytes", connection("x9", 1, stallOutput(null, 1000)));
        invalid.put("blackhole no output", connection("x10", 1, blackhole(1L, null, 1000)));
        invalid.put("no selector", RemoteProto.ConnectionRuleSpec.newBuilder().setRuleId("x11").setAction(refuseAction()).build());
        int n = 0;
        for (var entry : invalid.entrySet()) {
            String key = "bad" + (n++);
            assertThat(refusedWith(() -> armConnection(id, key, entry.getValue()))).as(entry.getKey())
                    .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
            assertNoRecord(id, key);
        }
        assertThat(backend.arms.get()).as("nothing invalid reached the backend").isEqualTo(armsBefore);

        List<String> features = principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList();
        assertThat(features).contains("fault.connection.v1", "fault.connection.refuse.v1", "fault.connection.stop-reading.v1",
                "fault.connection.stall-input.v1", "fault.connection.stall-output.v1", "fault.connection.blackhole.v1");

        backend.notAdvertised = Set.of("fault.connection.blackhole", "fault.connection.match.broker");
        String lacking = open("k2").getSessionId();
        try {
            armConnection(lacking, "a1", connection("b1", 1, blackhole(1L, 1L, 1000)));
            throw new AssertionError("a rule the backend lacks was armed");
        } catch (StatusRuntimeException refused) {
            assertThat(RemoteClient.kindOf(refused)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
            assertThat(RemoteClient.detailOf(refused).getMissingCapabilityIdsList()).containsExactly("fault.connection.blackhole");
        }
        assertNoRecord(lacking, "a1");
        assertThat(refusedWith(() -> armConnection(lacking, "a2", scoped))).as("a broker selector it lacks")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(stateOf(armConnection(lacking, "a3", refusing("b2", 1)))).as("what it has is still honoured")
                .isEqualTo(RemoteProto.OperationState.SUCCEEDED);

        backend.notAdvertised = Set.of();
        backend.connectionFaultsAdvertised = false;
        String none = open("k3").getSessionId();
        assertThat(refusedWith(() -> armConnection(none, "a1", refusing("b1", 1)))).as("a backend with faults but no connection rules")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertNoRecord(none, "a1");
    }

    private static RemoteProto.ConnectionActionSpec fragmentOutput(Integer chunk, Integer gap, Integer millis) {
        RemoteProto.FragmentOutputAction.Builder b = RemoteProto.FragmentOutputAction.newBuilder();
        if (chunk != null) {
            b.setChunkBytes(chunk);
        }
        if (gap != null) {
            b.setGapMillis(gap);
        }
        if (millis != null) {
            b.setReleaseAfterMillis(millis);
        }
        return RemoteProto.ConnectionActionSpec.newBuilder().setFragmentOutput(b).build();
    }

    private static RemoteProto.ConnectionActionSpec throttleOutput(Long rate, Integer millis) {
        RemoteProto.ThrottleOutputAction.Builder b = RemoteProto.ThrottleOutputAction.newBuilder();
        if (rate != null) {
            b.setBytesPerSecond(rate);
        }
        if (millis != null) {
            b.setReleaseAfterMillis(millis);
        }
        return RemoteProto.ConnectionActionSpec.newBuilder().setThrottleOutput(b).build();
    }

    @Test
    void c157_aPacingRuleIsArmedWithEveryFieldStatedReachesTheBackendAsStatedAndAnythingIncompleteIsRefusedBeforeARecord() {
        String id = openWithConnectionFaults("k1");

        assertThat(stateOf(armConnection(id, "a1", connection("f1", 2, fragmentOutput(8, 120, 5000))))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().connectionRuleOf("f1").action()).isEqualTo(
                new studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule.ConnectionAction.FragmentOutput(
                        8, java.time.Duration.ofMillis(120), java.time.Duration.ofSeconds(5)));
        assertThat(stateOf(armConnection(id, "a2", connection("t1", 1, throttleOutput(1000L, 800))))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().connectionRuleOf("t1").action()).isEqualTo(
                new studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule.ConnectionAction.ThrottleOutput(1000, java.time.Duration.ofMillis(800)));
        assertThat(armConnection(id, "a1", connection("f1", 2, fragmentOutput(8, 120, 5000)))).as("a retry returns the record").isNotNull();
        assertThat(backend.arms.get()).as("and never executes twice").isEqualTo(2);
        assertThat(refusedWith(() -> armConnection(id, "a1", connection("f1", 2, fragmentOutput(9, 120, 5000)))))
                .as("the chunk is part of the request").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);

        int armsBefore = backend.arms.get();
        java.util.Map<String, RemoteProto.ConnectionRuleSpec> invalid = new java.util.LinkedHashMap<>();
        invalid.put("no chunk", connection("x1", 1, fragmentOutput(null, 10, 1000)));
        invalid.put("no gap", connection("x2", 1, fragmentOutput(8, null, 1000)));
        invalid.put("no bound", connection("x3", 1, fragmentOutput(8, 10, null)));
        invalid.put("zero chunk", connection("x4", 1, fragmentOutput(0, 10, 1000)));
        invalid.put("long gap", connection("x5", 1, fragmentOutput(8, 5001, 1000)));
        invalid.put("no rate", connection("x6", 1, throttleOutput(null, 1000)));
        invalid.put("zero rate", connection("x7", 1, throttleOutput(0L, 1000)));
        invalid.put("throttle no bound", connection("x8", 1, throttleOutput(10L, null)));
        invalid.put("throttle long bound", connection("x9", 1, throttleOutput(10L, 60001)));
        int n = 0;
        for (var entry : invalid.entrySet()) {
            String key = "bad" + (n++);
            assertThat(refusedWith(() -> armConnection(id, key, entry.getValue()))).as(entry.getKey())
                    .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
            assertNoRecord(id, key);
        }
        assertThat(backend.arms.get()).as("nothing incomplete reached the backend").isEqualTo(armsBefore);
        assertThat(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList())
                .contains("fault.connection.fragment-output.v1", "fault.connection.throttle-output.v1");

        backend.notAdvertised = Set.of("fault.connection.fragment-output");
        String lacking = open("k2").getSessionId();
        assertThat(refusedWith(() -> armConnection(lacking, "l1", connection("l1", 1, fragmentOutput(8, 10, 1000)))))
                .as("a pacing the session does not advertise is refused, naming the capability")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
    }

    @Test
    void c116_aConnectionRuleSharesTheRuleIdNamespaceAndBoundaryWithRequestRulesHasALedgerOfItsOwnAndIsNeverActedOnThroughTheRequestRuleCalls() {
        String id = openWithConnectionFaults("k1");
        armConnection(id, "a1", refusing("c1", 1));
        arm(id, "a2", returnsError("r1"));

        assertThat(refusedWith(() -> arm(id, "a3", returnsError("c1")))).as("a request rule on a connection rule's id")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_ALREADY_EXISTS);
        assertThat(refusedWith(() -> armConnection(id, "a4", refusing("r1", 1)))).as("a connection rule on a request rule's id")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_ALREADY_EXISTS);
        assertNoRecord(id, "a3");
        assertNoRecord(id, "a4");
        assertThat(refusedWith(() -> armConnection(id, "a5", refusing("c1", 1)))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_ALREADY_EXISTS);

        assertThat(refusedWith(() -> disarm(id, "d1", "c1"))).as("DisarmFault on a connection rule")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> statusOf(id, "c1"))).as("GetFault").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> waitFor(id, "c1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_FIRED, 100))).as("WaitFault")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertNoRecord(id, "d1");
        assertThat(refusedWith(() -> disarmConnection(id, "d2", "r1"))).as("DisarmConnectionRule on a request rule")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> connectionStatus(id, "r1"))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> waitConnection(id, "r1", 100))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertNoRecord(id, "d2");

        RemoteProto.Operation cleaned = disarmAll(id, "x1");
        assertThat(cleaned.getDisarmAllFaults().getDisarmedList()).as("only request rules").containsExactly("r1");
        assertThat(armedIn(id)).as("ListFaults is the request ledger").isEmpty();
        assertThat(connectionRulesIn(id)).as("and the connection ledger is its own").containsExactly("c1");
        assertThat(backend.last().connectionRuleOf("c1")).as("disarm-all did not touch it").isNotNull();
    }

    private RemoteProto.Operation disarmAllScoped(String sessionId, String key, RemoteProto.FaultScope scope, boolean requireFeature) {
        var request = RemoteProto.DisarmAllFaultsRequest.newBuilder().setSessionId(sessionId).setIdempotencyKey(key).setScope(scope);
        if (requireFeature) {
            request.addRequiredFeatures("fault.disarm-scope.v1");
        }
        return session.faults.disarmAllFaults(request.build());
    }

    @Test
    void c251_aDisarmAllNamesTheFamilyItCoversAndOnlyAllSaysThatNothingArmedThroughTheServiceIsLeft() {
        String id = openWithConnectionFaults("k1");
        assertThat(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList())
                .contains("fault.disarm-scope.v1");
        armConnection(id, "a1", refusing("c1", 1));
        arm(id, "a2", returnsError("r1"));

        assertThat(refusedWith(() -> disarmAllScoped(id, "s0", RemoteProto.FaultScope.FAULT_SCOPE_CONNECTION_RULES, false)))
                .as("a scope the caller did not require would be read as request rules by an older host: refused, naming the feature")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertNoRecord(id, "s0");
        assertThat(refusedWith(() -> session.faults.disarmAllFaults(RemoteProto.DisarmAllFaultsRequest.newBuilder()
                .setSessionId(id).setIdempotencyKey("s00").addRequiredFeatures("fault.disarm-scope.v1").setScopeValue(99).build())))
                .as("an unknown scope is never read as another one").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertNoRecord(id, "s00");
        assertThat(armedIn(id)).containsExactly("r1");
        assertThat(connectionRulesIn(id)).containsExactly("c1");

        RemoteProto.Operation connectionOnly = disarmAllScoped(id, "s1", RemoteProto.FaultScope.FAULT_SCOPE_CONNECTION_RULES, true);
        assertThat(connectionOnly.getDisarmAllFaults().getDisarmedList()).containsExactly("c1");
        assertThat(connectionOnly.getDisarmAllFaults().getResidualList()).isEmpty();
        assertThat(connectionRulesIn(id)).isEmpty();
        assertThat(connectionStatus(id, "c1").getState()).isEqualTo(RemoteProto.ConnectionRuleState.CONNECTION_RULE_STATE_DISARMED);
        assertThat(backend.last().connectionRuleOf("c1")).isNull();
        assertThat(armedIn(id)).as("the request rule stays armed").containsExactly("r1");
        assertThat(disarmAllScoped(id, "s1", RemoteProto.FaultScope.FAULT_SCOPE_CONNECTION_RULES, true))
                .as("a retry returns the record and executes nothing again").isEqualTo(connectionOnly);

        armConnection(id, "a3", refusing("c2", 1));
        RemoteProto.Operation all = disarmAllScoped(id, "s2", RemoteProto.FaultScope.FAULT_SCOPE_ALL, true);
        assertThat(all.getDisarmAllFaults().getDisarmedList()).containsExactlyInAnyOrder("r1", "c2");
        assertThat(all.getDisarmAllFaults().getResidualList()).isEmpty();
        assertThat(armedIn(id)).isEmpty();
        assertThat(connectionRulesIn(id)).isEmpty();

        armConnection(id, "a4", refusing("c3", 1));
        arm(id, "a5", returnsError("r3"));
        assertThat(disarmAll(id, "s3").getDisarmAllFaults().getDisarmedList()).as("not set is request rules only, as before").containsExactly("r3");
        assertThat(disarmAllScoped(id, "s4", RemoteProto.FaultScope.FAULT_SCOPE_REQUEST_RULES, true).getDisarmAllFaults().getDisarmedList()).isEmpty();
        assertThat(connectionRulesIn(id)).containsExactly("c3");
    }

    @Test
    void c117_aConnectionRuleIsDisarmedOnceReadsBackAsDisarmedAnUnknownOneIsNotFoundAndAnUnknownEffectKeepsItsBoundaryUntilTheSessionEnds() {
        String id = openWithConnectionFaults("k1");
        RemoteProto.Operation armed = armConnection(id, "a1", refusing("c1", 1));
        assertThat(armed.getArmConnectionRule().getReplayCursor()).as("the cursor of RuleArmed").isNotEmpty();
        assertThat(connectionStatus(id, "c1").getState()).isEqualTo(RemoteProto.ConnectionRuleState.CONNECTION_RULE_STATE_ARMED);

        RemoteProto.Operation disarmed = disarmConnection(id, "d1", "c1");
        assertThat(stateOf(disarmed)).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(disarmed.getDisarmConnectionRule().getRuleId()).isEqualTo("c1");
        assertThat(connectionStatus(id, "c1").getState()).isEqualTo(RemoteProto.ConnectionRuleState.CONNECTION_RULE_STATE_DISARMED);
        assertThat(backend.last().connectionRuleOf("c1")).isNull();
        assertThat(connectionRulesIn(id)).isEmpty();
        assertThat(disarmConnection(id, "d1", "c1")).as("a retry returns the record").isEqualTo(disarmed);
        assertThat(backend.disarms.get()).as("and never executes twice").isEqualTo(1);
        assertThat(refusedWith(() -> disarmConnection(id, "d2", "c1"))).as("already disarmed").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        assertThat(refusedWith(() -> disarmConnection(id, "d3", "never"))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        assertNoRecord(id, "d2");
        assertNoRecord(id, "d3");
        assertThat(refusedWith(() -> connectionStatus(id, "never"))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        assertThat(stateOf(armConnection(id, "a2", refusing("c1", 2)))).as("a disarmed id can be armed again")
                .isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(connectionStatus(id, "c1").getState()).isEqualTo(RemoteProto.ConnectionRuleState.CONNECTION_RULE_STATE_ARMED);

        backend.armApplies = true;
        backend.armFailure = () -> new BackendError.Unresolved("arming rule c9", BackendError.Unresolved.Cause.TRANSPORT, "the connection broke", null);
        RemoteProto.Operation unknown = armConnection(id, "a9", refusing("c9", 1));
        backend.armFailure = null;
        assertThat(stateOf(unknown)).isEqualTo(RemoteProto.OperationState.UNRESOLVED);
        assertThat(unknown.getResultCase()).as("never a success").isEqualTo(RemoteProto.Operation.ResultCase.RESULT_NOT_SET);
        assertThat(armConnection(id, "a9", refusing("c9", 1))).isEqualTo(unknown);
        assertThat(refusedWith(() -> armConnection(id, "a10", refusing("c9", 1)))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNRESOLVED_CONFLICT);
        assertThat(refusedWith(() -> disarmConnection(id, "d9", "c9"))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNRESOLVED_CONFLICT);
        assertThat(refusedWith(() -> arm(id, "a11", returnsError("c9")))).as("the boundary is the rule id for request rules too")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNRESOLVED_CONFLICT);
        assertNoRecord(id, "a10");
        assertThat(stateOf(armConnection(id, "a12", refusing("c10", 1)))).as("another rule is another boundary")
                .isEqualTo(RemoteProto.OperationState.SUCCEEDED);
    }

    @Test
    void c118_aWaitOnARefuseRuleFindsTheRefusedConnectionTheTraceRecordedATimeoutAndAReleaseSayNothingAboutAbsenceAndAStallCannotBeWaitedOn() {
        String id = openWithConnectionFaults("k1");
        armConnection(id, "a1", refusing("c1", 1));
        armConnection(id, "a2", connection("c2", 1, stopReading(1000)));

        RemoteProto.WaitConnectionRuleResponse early = waitConnection(id, "c1", 100);
        assertThat(early.getResultCase()).as("nothing was refused yet: a timeout, not an absence")
                .isEqualTo(RemoteProto.WaitConnectionRuleResponse.ResultCase.TIMED_OUT);

        backend.last().refused("c1");
        RemoteProto.WaitConnectionRuleResponse found = waitConnection(id, "c1", 5000);
        assertThat(found.getResultCase()).isEqualTo(RemoteProto.WaitConnectionRuleResponse.ResultCase.REFUSED);
        assertThat(found.getRefused().getConnectionClosed().getReason()).isEqualTo(RemoteProto.ConnectionCloseReason.CONNECTION_CLOSE_REASON_REFUSED);
        assertThat(waitConnection(id, "c1", 100).getResultCase()).as("an event that preceded the call is found again")
                .isEqualTo(RemoteProto.WaitConnectionRuleResponse.ResultCase.REFUSED);

        assertThat(refusedWith(() -> waitConnection(id, "c2", 100))).as("nothing is recorded when a stall acts")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> waitConnection(id, "nope", 100))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        assertThat(refusedWith(() -> session.faults.waitConnectionRule(RemoteProto.WaitConnectionRuleRequest.newBuilder()
                .setSessionId(id).setRuleId("c1").setTimeoutMillis(100).build()))).as("the kind is stated")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> waitConnection(id, "c1", 0))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);

        // A refusal of another rule is not this rule's.
        armConnection(id, "a3", refusing("c3", 1));
        backend.last().refused("c3");
        armConnection(id, "a4", refusing("c4", 1));
        assertThat(waitConnection(id, "c4", 100).getResultCase()).as("another rule's refusal is not evidence for this one")
                .isEqualTo(RemoteProto.WaitConnectionRuleResponse.ResultCase.TIMED_OUT);
    }

    @Test
    void c119_aReaderNeverTakesAnUnsetOrUnknownConnectionWaitResultAnUnknownRuleStateOrARefusedResultThatIsNoConnectionCloseForARefusalOrForArmed() {
        RemoteReader reader = new RemoteReader();
        RemoteProto.ObservedEvent refusedEvent = RemoteProto.ObservedEvent.newBuilder().setConnectionClosed(
                RemoteProto.ObservedEvent.ConnectionClosed.newBuilder().setReason(RemoteProto.ConnectionCloseReason.CONNECTION_CLOSE_REASON_REFUSED)).build();
        java.util.function.Function<RemoteProto.WaitConnectionRuleResponse.Builder, RemoteReader.ConnectionWaitReading> read =
                b -> reader.connectionWait(b.build());

        assertThat(read.apply(RemoteProto.WaitConnectionRuleResponse.newBuilder().setRefused(refusedEvent)))
                .isEqualTo(RemoteReader.ConnectionWaitReading.REFUSED);
        assertThat(read.apply(RemoteProto.WaitConnectionRuleResponse.newBuilder().setTimedOut(RemoteProto.ConnectionWaitTimedOut.getDefaultInstance())))
                .isEqualTo(RemoteReader.ConnectionWaitReading.TIMED_OUT);
        assertThat(read.apply(RemoteProto.WaitConnectionRuleResponse.newBuilder().setReleased(RemoteProto.FaultWaitReleased.getDefaultInstance())))
                .isEqualTo(RemoteReader.ConnectionWaitReading.RELEASED);
        assertThat(read.apply(RemoteProto.WaitConnectionRuleResponse.newBuilder().setObservationFailed(RemoteProto.FaultObservationFailed.getDefaultInstance())))
                .isEqualTo(RemoteReader.ConnectionWaitReading.OBSERVATION_FAILED);
        assertThat(read.apply(RemoteProto.WaitConnectionRuleResponse.newBuilder())).as("no result").isEqualTo(RemoteReader.ConnectionWaitReading.UNRECOGNISED);
        assertThat(read.apply(RemoteProto.WaitConnectionRuleResponse.newBuilder().setRefused(RemoteProto.ObservedEvent.getDefaultInstance())))
                .as("a refused result that is no event").isEqualTo(RemoteReader.ConnectionWaitReading.UNRECOGNISED);
        assertThat(read.apply(RemoteProto.WaitConnectionRuleResponse.newBuilder().setRefused(RemoteProto.ObservedEvent.newBuilder().setConnectionClosed(
                RemoteProto.ObservedEvent.ConnectionClosed.newBuilder().setReason(RemoteProto.ConnectionCloseReason.CONNECTION_CLOSE_REASON_PEER)))))
                .as("a close of the peer is no refusal").isEqualTo(RemoteReader.ConnectionWaitReading.UNRECOGNISED);
        assertThat(read.apply(RemoteProto.WaitConnectionRuleResponse.newBuilder().setRefused(RemoteProto.ObservedEvent.newBuilder().setConnectionClosed(
                RemoteProto.ObservedEvent.ConnectionClosed.newBuilder().setReasonValue(77)))))
                .as("a reason of a newer schema").isEqualTo(RemoteReader.ConnectionWaitReading.UNRECOGNISED);

        assertThat(reader.connectionRuleState(RemoteProto.ConnectionRuleStatus.newBuilder().setState(RemoteProto.ConnectionRuleState.CONNECTION_RULE_STATE_ARMED).build()))
                .isEqualTo(RemoteReader.ConnectionRuleReading.ARMED);
        assertThat(reader.connectionRuleState(RemoteProto.ConnectionRuleStatus.newBuilder().setState(RemoteProto.ConnectionRuleState.CONNECTION_RULE_STATE_DISARMED).build()))
                .isEqualTo(RemoteReader.ConnectionRuleReading.DISARMED);
        assertThat(reader.connectionRuleState(RemoteProto.ConnectionRuleStatus.getDefaultInstance())).as("unspecified is never armed")
                .isEqualTo(RemoteReader.ConnectionRuleReading.UNRECOGNISED);
        assertThat(reader.connectionRuleState(RemoteProto.ConnectionRuleStatus.newBuilder().setStateValue(77).build()))
                .isEqualTo(RemoteReader.ConnectionRuleReading.UNRECOGNISED);
    }

    // ---- C120 .. C123: security options on session creation and the secrets they carry (ADR-0017, "Decisions for review (session security)") ----

    private static final String PRIVATE_KEY_SECRET = "KEYMATERIAL-4f1b9c-DO-NOT-LEAK";
    private static final String PASSWORD_SECRET = "hunter2-S3CR3T-DO-NOT-LEAK";
    private static final String CHAIN = "-----BEGIN CERTIFICATE-----\nMIIBPUBLIC-CHAIN-LEAF\n-----END CERTIFICATE-----\n";

    private static RemoteProto.SecuritySpec.Builder secured(String password) {
        return RemoteProto.SecuritySpec.newBuilder()
                .setTls(RemoteProto.TlsSpec.newBuilder().setCertificateChainPem(CHAIN)
                        .setPrivateKeyPem("-----BEGIN PRIVATE KEY-----\n" + PRIVATE_KEY_SECRET + "\n-----END PRIVATE KEY-----\n"))
                .setSasl(RemoteProto.SaslSpec.newBuilder().setAuthorisation(true)
                        .addUsers(RemoteProto.SaslUserSpec.newBuilder().setMechanism(RemoteProto.SaslMechanismSpec.SASL_MECHANISM_SPEC_PLAIN)
                                .setName("alice").setPassword(password)
                                .addAcls(RemoteProto.AclEntrySpec.newBuilder().setResource(RemoteProto.AclResourceSpec.ACL_RESOURCE_SPEC_TOPIC)
                                        .setName("t").setPattern(RemoteProto.AclPatternSpec.ACL_PATTERN_SPEC_LITERAL)
                                        .setOperation(RemoteProto.AclOperationSpec.ACL_OPERATION_SPEC_WRITE).setAllow(true)))
                        .addUsers(RemoteProto.SaslUserSpec.newBuilder().setMechanism(RemoteProto.SaslMechanismSpec.SASL_MECHANISM_SPEC_SCRAM_SHA_256)
                                .setName("root").setPassword(password + "-root").setSuperuser(true)));
    }

    private RemoteProto.CreateSessionRequest.Builder createSecured(String key, RemoteProto.SecuritySpec.Builder security) {
        RemoteProto.CreateSessionRequest.Builder request = RemoteClient.create(key, SESSION);
        request.setSpecification(request.getSpecification().toBuilder().setSecurity(security));
        return request;
    }

    @Test
    void c120_aSessionIsCreatedWithTlsSaslAndAclsTheSecurityDerivesTheCapabilitiesItNeedsAndTheOpenedSessionReturnsOnlyPublicMaterial() {
        backend.securityAdvertised = true;
        RemoteProto.Operation created = principal.sessions.createSession(createSecured("k1", secured(PASSWORD_SECRET)).build());

        assertThat(stateOf(created)).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        RemoteProto.Opened opened = created.getCreateSession().getOpened();
        assertThat(opened.getSecurity().getTlsTrustAnchorPem()).as("the trust anchor is handed over explicitly, as public material").isEqualTo(CHAIN);
        assertThat(opened.getSecurity().getSaslMechanismsList()).containsExactlyInAnyOrder(
                RemoteProto.SaslMechanismSpec.SASL_MECHANISM_SPEC_PLAIN, RemoteProto.SaslMechanismSpec.SASL_MECHANISM_SPEC_SCRAM_SHA_256);
        assertThat(opened.toString()).doesNotContain(PRIVATE_KEY_SECRET).doesNotContain(PASSWORD_SECRET).doesNotContain("alice");

        var received = backend.specifications.get(backend.specifications.size() - 1).security();
        assertThat(received.tls()).isPresent();
        assertThat(received.tls().get().certificateChainPem()).isEqualTo(CHAIN);
        assertThat(received.sasl()).isPresent();
        assertThat(received.sasl().get().authorisation()).isTrue();
        assertThat(received.sasl().get().users()).extracting(u -> u.name()).containsExactly("alice", "root");
        assertThat(received.sasl().get().users().get(0).acls()).singleElement().satisfies(acl -> {
            assertThat(acl.name()).isEqualTo("t");
            assertThat(acl.allow()).isTrue();
        });
        assertThat(received.sasl().get().users().get(1).superuser()).isTrue();
        assertThat(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList())
                .contains("session.security.v1");

        RemoteProto.Opened plain = open("k2");
        assertThat(plain.hasSecurity()).as("a session without security reports none").isFalse();

        // A backend that cannot protect the data plane answers a typed unsupported, never a session without the protection.
        backend.securityAdvertised = false;
        RemoteProto.Operation lacking = principal.sessions.createSession(createSecured("k3", secured(PASSWORD_SECRET)).build());
        assertThat(stateOf(lacking)).as("a negative answer is the answer").isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(lacking.getCreateSession().getOpeningCase()).isEqualTo(RemoteProto.CreateSessionResult.OpeningCase.UNSUPPORTED);
        assertThat(lacking.getCreateSession().getUnsupported().getMissingCapabilityIdsList()).contains(
                "cluster.security.tls", "cluster.security.sasl.plain", "cluster.security.sasl.scram-sha-256", "cluster.security.authorisation");
        assertThat(lacking.toString()).doesNotContain(PRIVATE_KEY_SECRET).doesNotContain(PASSWORD_SECRET);

        backend.securityAdvertised = true;
        java.util.Map<String, RemoteProto.SecuritySpec.Builder> invalid = new java.util.LinkedHashMap<>();
        invalid.put("unspecified mechanism", secured(PASSWORD_SECRET).setSasl(RemoteProto.SaslSpec.newBuilder().addUsers(
                RemoteProto.SaslUserSpec.newBuilder().setName("bob").setPassword(PASSWORD_SECRET))));
        invalid.put("no users", secured(PASSWORD_SECRET).setSasl(RemoteProto.SaslSpec.getDefaultInstance()));
        invalid.put("blank name", secured(PASSWORD_SECRET).setSasl(RemoteProto.SaslSpec.newBuilder().addUsers(
                RemoteProto.SaslUserSpec.newBuilder().setMechanism(RemoteProto.SaslMechanismSpec.SASL_MECHANISM_SPEC_PLAIN).setPassword(PASSWORD_SECRET))));
        invalid.put("no password", secured(PASSWORD_SECRET).setSasl(RemoteProto.SaslSpec.newBuilder().addUsers(
                RemoteProto.SaslUserSpec.newBuilder().setMechanism(RemoteProto.SaslMechanismSpec.SASL_MECHANISM_SPEC_PLAIN).setName("bob"))));
        invalid.put("acls without authorisation", secured(PASSWORD_SECRET).setSasl(RemoteProto.SaslSpec.newBuilder().addUsers(
                RemoteProto.SaslUserSpec.newBuilder().setMechanism(RemoteProto.SaslMechanismSpec.SASL_MECHANISM_SPEC_PLAIN).setName("bob")
                        .setPassword(PASSWORD_SECRET).addAcls(RemoteProto.AclEntrySpec.newBuilder()
                                .setResource(RemoteProto.AclResourceSpec.ACL_RESOURCE_SPEC_TOPIC).setName("t")
                                .setPattern(RemoteProto.AclPatternSpec.ACL_PATTERN_SPEC_LITERAL)
                                .setOperation(RemoteProto.AclOperationSpec.ACL_OPERATION_SPEC_READ).setAllow(true)))));
        invalid.put("acl with no operation", secured(PASSWORD_SECRET).setSasl(RemoteProto.SaslSpec.newBuilder().setAuthorisation(true).addUsers(
                RemoteProto.SaslUserSpec.newBuilder().setMechanism(RemoteProto.SaslMechanismSpec.SASL_MECHANISM_SPEC_PLAIN).setName("bob")
                        .setPassword(PASSWORD_SECRET).addAcls(RemoteProto.AclEntrySpec.newBuilder()
                                .setResource(RemoteProto.AclResourceSpec.ACL_RESOURCE_SPEC_TOPIC).setName("t")
                                .setPattern(RemoteProto.AclPatternSpec.ACL_PATTERN_SPEC_LITERAL)))));
        invalid.put("tls chain that is no pem", secured(PASSWORD_SECRET).setTls(RemoteProto.TlsSpec.newBuilder()
                .setCertificateChainPem("not a certificate").setPrivateKeyPem("-----BEGIN PRIVATE KEY-----\n" + PRIVATE_KEY_SECRET + "\n-----END PRIVATE KEY-----\n")));
        invalid.put("tls key that is no pem", secured(PASSWORD_SECRET).setTls(RemoteProto.TlsSpec.newBuilder()
                .setCertificateChainPem(CHAIN).setPrivateKeyPem(PRIVATE_KEY_SECRET)));
        int n = 0;
        for (var entry : invalid.entrySet()) {
            String key = "bad" + (n++);
            StatusRuntimeException refused = null;
            try {
                principal.sessions.createSession(createSecured(key, entry.getValue()).build());
            } catch (StatusRuntimeException e) {
                refused = e;
            }
            assertThat(refused).as(entry.getKey()).isNotNull();
            assertThat(RemoteClient.kindOf(refused)).as(entry.getKey()).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
            assertThat(String.valueOf(refused.getMessage()) + RemoteClient.detailOf(refused)).as(entry.getKey() + " never echoes a secret")
                    .doesNotContain(PRIVATE_KEY_SECRET).doesNotContain(PASSWORD_SECRET);
            assertThat(refusedWith(() -> principal.operations.get(RemoteProto.GetOperationRequest.newBuilder()
                    .setCreationScope("principal").setIdempotencyKey(key).build()))).as(entry.getKey() + ": no record")
                    .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        }
        assertThat(backend.specifications).as("nothing invalid reached the backend").hasSize(2);
    }

    @Test
    void c121_aSecretIsWriteOnlyItAppearsInNoOperationErrorOrTraceAndTheRequestIdentityKeepsOnlyAKeyedDigestOfIt() throws Exception {
        backend.securityAdvertised = true;
        backend.faultsAdvertised = true;
        RemoteProto.Operation created = principal.sessions.createSession(createSecured("k1", secured(PASSWORD_SECRET)).build());
        String id = created.getCreateSession().getOpened().getSessionId();
        List<String> everythingTheHostSaid = new ArrayList<>();
        everythingTheHostSaid.add(created.toString());
        everythingTheHostSaid.add(principal.operations.get(RemoteProto.GetOperationRequest.newBuilder()
                .setCreationScope("principal").setIdempotencyKey("k1").build()).toString());
        everythingTheHostSaid.add(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).toString());
        everythingTheHostSaid.add(principal.sessions.createSession(createSecured("k1", secured(PASSWORD_SECRET)).build()).toString());

        RemoteProto.Operation sameSecrets = principal.sessions.createSession(createSecured("k1", secured(PASSWORD_SECRET)).build());
        assertThat(sameSecrets).as("equal secrets: the retry returns the record").isEqualTo(created);
        assertThat(backend.specifications).as("and creates no second session").hasSize(1);

        for (RemoteProto.SecuritySpec.Builder different : List.of(
                secured(PASSWORD_SECRET + "x"),
                secured(PASSWORD_SECRET).setTls(secured(PASSWORD_SECRET).getTls().toBuilder().setPrivateKeyPem(
                        "-----BEGIN PRIVATE KEY-----\nANOTHER-KEY\n-----END PRIVATE KEY-----\n")),
                secured(PASSWORD_SECRET).clearSasl())) {
            StatusRuntimeException refused = null;
            try {
                principal.sessions.createSession(createSecured("k1", different).build());
            } catch (StatusRuntimeException e) {
                refused = e;
            }
            assertThat(refused).isNotNull();
            assertThat(RemoteClient.kindOf(refused)).as("a different secret is a different request")
                    .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
            everythingTheHostSaid.add(refused.getMessage() + RemoteClient.detailOf(refused));
        }

        // The session's own surfaces: every event of the finished trace, and what a finish returns.
        backend.last().request();
        RemoteProto.Operation finished = session.sessions.finishSession(
                RemoteProto.FinishSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("f").build());
        everythingTheHostSaid.add(finished.toString());
        everythingTheHostSaid.add(session.operations.get(RemoteProto.GetOperationRequest.newBuilder()
                .setSessionId(id).setIdempotencyKey("f").build()).toString());
        // The remote creation that a different principal key reuses is no oracle either.
        everythingTheHostSaid.add(refusal(() -> session.operations.get(RemoteProto.GetOperationRequest.newBuilder()
                .setSessionId(id).setIdempotencyKey("nope").build())).toString());

        for (String said : everythingTheHostSaid) {
            assertThat(said).doesNotContain(PRIVATE_KEY_SECRET).doesNotContain(PASSWORD_SECRET).doesNotContain("ANOTHER-KEY");
        }
        assertThat(everythingTheHostSaid).hasSizeGreaterThan(8);
    }

    @Test
    void c122_aPortableDefinitionThatCarriesSecurityOrEndpointSettingsIsRefusedInvalidBeforeAnyRunRecordBecauseTheyBelongToTheExecutionTarget() {
        backend.securityAdvertised = true;
        RemoteProto.ScenarioDefinition base = definition("c122").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build();
        RemoteProto.ScenarioDefinition secure = base.toBuilder().setCluster(base.getCluster().toBuilder().setSecurity(secured(PASSWORD_SECRET))).build();
        RemoteProto.ScenarioDefinition endpoints = base.toBuilder().setCluster(base.getCluster().toBuilder()
                .setEndpoints(RemoteProto.EndpointSpec.newBuilder().setBindHost("127.0.0.1").setBasePort(19092))).build();

        StatusRuntimeException refused = null;
        try {
            principal.scenarios.validateScenario(validating(secure));
        } catch (StatusRuntimeException e) {
            refused = e;
        }
        assertThat(refused).isNotNull();
        assertThat(RemoteClient.kindOf(refused)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(String.valueOf(refused.getMessage()) + RemoteClient.detailOf(refused)).doesNotContain(PASSWORD_SECRET).doesNotContain(PRIVATE_KEY_SECRET);
        assertThat(refusedWith(() -> principal.scenarios.validateScenario(validating(endpoints)))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> createRun("k1", secure))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> createRun("k2", endpoints))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        for (String key : List.of("k1", "k2")) {
            assertThat(refusedWith(() -> principal.operations.get(RemoteProto.GetOperationRequest.newBuilder()
                    .setRunCreationScope(com.google.protobuf.Empty.getDefaultInstance()).setIdempotencyKey(key).build())))
                    .as("no run record").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        }
        assertThat(backend.specifications).as("no cluster was provisioned").isEmpty();
    }

    @Test
    void c123_aSecuredSessionIsArmedWithAConnectionRuleWaitsForTheRefusalAndItsFinishedTraceNeverCarriesASecret() {
        // The handshake, the authentication and the ACLs are decided against the real sidecar in the Go suite; here the wire
        // semantics of the two families together are shown on the double.
        backend.securityAdvertised = true;
        backend.faultsAdvertised = true;
        backend.connectionFaultsAdvertised = true;
        RemoteProto.Opened opened = principal.sessions.createSession(createSecured("k1", secured(PASSWORD_SECRET)).build())
                .getCreateSession().getOpened();
        String id = opened.getSessionId();

        assertThat(stateOf(armConnection(id, "a1", refusing("c1", 1)))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        backend.last().refused("c1");
        assertThat(waitConnection(id, "c1", 5000).getResultCase()).isEqualTo(RemoteProto.WaitConnectionRuleResponse.ResultCase.REFUSED);
        RemoteProto.Operation finished = session.sessions.finishSession(
                RemoteProto.FinishSessionRequest.newBuilder().setSessionId(id).setIdempotencyKey("f").build());

        List<RemoteProto.ObservedEvent> events = finished.getFinishSession().getComplete().getEventsList();
        assertThat(events).anyMatch(e -> e.hasRuleArmed() && e.getRuleArmed().getRuleId().equals("c1"));
        assertThat(events).anyMatch(e -> e.hasConnectionClosed()
                && e.getConnectionClosed().getReason() == RemoteProto.ConnectionCloseReason.CONNECTION_CLOSE_REASON_REFUSED);
        assertThat(finished.toString()).doesNotContain(PASSWORD_SECRET).doesNotContain(PRIVATE_KEY_SECRET);
        assertThat(refusedWith(() -> armConnection(id, "a2", refusing("c2", 1)))).as("the session has ended")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_SESSION_ENDED);
        assertThat(refusedWith(() -> waitConnection(id, "c1", 100))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_SESSION_ENDED);
    }

    @Test
    void theHostRefusesAnUnknownFeatureOnEveryCallThatCarriesTheField() {
        // A guard for the schema review: a request message of the slice without required_features would let an unknown
        // request field bypass tier 3. Every request message that starts a command or a read carries it.
        List<String> requests = List.of(
                "GetCapabilitiesRequest", "GetOperationRequest", "CreateSessionRequest", "CloseSessionRequest",
                "FinishSessionRequest", "SubscribeRequest", "AwaitRequest", "ReadStateRequest", "ArmFaultRequest",
                "DisarmFaultRequest", "DisarmAllFaultsRequest", "WaitFaultRequest", "GetFaultRequest", "ListFaultsRequest",
                "ReleaseHoldRequest", "ArmConnectionRuleRequest", "DisarmConnectionRuleRequest", "GetConnectionRuleRequest",
                "ListConnectionRulesRequest", "WaitConnectionRuleRequest");
        for (String name : requests) {
            assertThat(RemoteProto.getDescriptor().findMessageTypeByName(name).findFieldByName("required_features"))
                    .as(name + " must state required_features").isNotNull();
            assertThat(RemoteProto.getDescriptor().findMessageTypeByName(name).findFieldByName("host_instance_id"))
                    .as(name + " must be able to name the host instance").isNotNull();
        }
        assertThatThrownBy(() -> RemoteProto.getDescriptor().findMessageTypeByName("NoSuchRequest").getFields())
                .isInstanceOf(NullPointerException.class);
    }
    // ---- C200 and C201 (#56): the Metadata, Fetch, Produce and administrative response patches. These two rows are the
    // slice's own range, apart from the rows another change adds in the C16x range.


    private static RemoteProto.FaultRuleSpec patchRuleOnTopic(int api, String ruleId, String topic, Integer times,
            RemoteProto.ResponsePatchSpec... patches) {
        RemoteProto.FaultRuleSpec base = patchRuleOn(api, ruleId, patches);
        RemoteProto.FaultSelector.Builder selector = base.getSelector().toBuilder();
        if (topic != null) {
            selector.setTopic(topic);
        }
        if (times != null) {
            selector.setOccurrenceTimes(times);
        }
        return base.toBuilder().setSelector(selector).build();
    }

    private static RemoteProto.ResponsePatchSpec topicError(String topic, Integer code) {
        RemoteProto.SetTopicErrorPatch.Builder p = RemoteProto.SetTopicErrorPatch.newBuilder();
        if (topic != null) {
            p.setTopic(topic);
        }
        if (code != null) {
            p.setErrorCode(code);
        }
        return RemoteProto.ResponsePatchSpec.newBuilder().setSetTopicError(p).build();
    }

    private static RemoteProto.ResponsePatchSpec leaderEpoch(String topic, Integer partition, Integer epoch) {
        RemoteProto.SetLeaderEpochPatch.Builder p = RemoteProto.SetLeaderEpochPatch.newBuilder();
        if (topic != null) {
            p.setTopic(topic);
        }
        if (partition != null) {
            p.setPartition(partition);
        }
        if (epoch != null) {
            p.setEpoch(epoch);
        }
        return RemoteProto.ResponsePatchSpec.newBuilder().setSetLeaderEpoch(p).build();
    }

    private static RemoteProto.ResponsePatchSpec appendReplicas(String topic, Integer partition, int... replicas) {
        RemoteProto.AppendPartitionReplicasPatch.Builder p = RemoteProto.AppendPartitionReplicasPatch.newBuilder();
        if (topic != null) {
            p.setTopic(topic);
        }
        if (partition != null) {
            p.setPartition(partition);
        }
        for (int r : replicas) {
            p.addReplicas(r);
        }
        return RemoteProto.ResponsePatchSpec.newBuilder().setAppendPartitionReplicas(p).build();
    }

    private static RemoteProto.ResponsePatchSpec offlineReplicas(String topic, Integer partition, int... replicas) {
        RemoteProto.SetOfflineReplicasPatch.Builder p = RemoteProto.SetOfflineReplicasPatch.newBuilder();
        if (topic != null) {
            p.setTopic(topic);
        }
        if (partition != null) {
            p.setPartition(partition);
        }
        for (int r : replicas) {
            p.addReplicas(r);
        }
        return RemoteProto.ResponsePatchSpec.newBuilder().setSetOfflineReplicas(p).build();
    }

    private static RemoteProto.ResponsePatchSpec logStartOffset(String topic, Integer partition, Long offset) {
        RemoteProto.SetLogStartOffsetPatch.Builder p = RemoteProto.SetLogStartOffsetPatch.newBuilder();
        if (topic != null) {
            p.setTopic(topic);
        }
        if (partition != null) {
            p.setPartition(partition);
        }
        if (offset != null) {
            p.setOffset(offset);
        }
        return RemoteProto.ResponsePatchSpec.newBuilder().setSetLogStartOffset(p).build();
    }

    private static RemoteProto.ResponsePatchSpec stripRecords(String topic, Integer partition) {
        RemoteProto.StripRecordsPatch.Builder p = RemoteProto.StripRecordsPatch.newBuilder();
        if (topic != null) {
            p.setTopic(topic);
        }
        if (partition != null) {
            p.setPartition(partition);
        }
        return RemoteProto.ResponsePatchSpec.newBuilder().setStripRecords(p).build();
    }

    private static RemoteProto.ResponsePatchSpec partitionError(String topic, Integer partition, Integer code) {
        RemoteProto.SetPartitionErrorPatch.Builder p = RemoteProto.SetPartitionErrorPatch.newBuilder();
        if (topic != null) {
            p.setTopic(topic);
        }
        if (partition != null) {
            p.setPartition(partition);
        }
        if (code != null) {
            p.setErrorCode(code);
        }
        return RemoteProto.ResponsePatchSpec.newBuilder().setSetPartitionError(p).build();
    }

    private static RemoteProto.ResponsePatchSpec throttle(Integer millis) {
        RemoteProto.SetThrottlePatch.Builder p = RemoteProto.SetThrottlePatch.newBuilder();
        if (millis != null) {
            p.setMillis(millis);
        }
        return RemoteProto.ResponsePatchSpec.newBuilder().setSetThrottle(p).build();
    }

    @Test
    void c200_theMetadataPatchesAreArmedWithEveryFieldStatedASelectedTopicAndAPersistentLifetimeReachTheBackendAsStatedAndAnUnadvertisedCellIsRefusedNamingItsId() {
        String id = openWithFaults("k1");

        assertThat(refusedWith(() -> arm(id, "a1", patchRuleOn(3, "p1", topicError(null, 3)))))
                .as("a topic not stated").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> arm(id, "a2", patchRuleOn(3, "p2", topicError("t", null)))))
                .as("an error code not stated (0 is a real code)").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> arm(id, "a3", patchRuleOn(3, "p3", leaderEpoch("t", 0, null)))))
                .as("an epoch not stated (0 is a real epoch)").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> arm(id, "a4", patchRuleOn(3, "p4", appendReplicas("t", 0)))))
                .as("replicas to append that name none").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> arm(id, "a5", patchRuleOn(3, "p5", offlineReplicas(null, 0, 7)))))
                .as("a topic not stated").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        for (String key : new String[] {"a1", "a2", "a3", "a4", "a5"}) {
            assertNoRecord(id, key);
        }

        assertThat(stateOf(arm(id, "b1", patchRuleOn(3, "q1", topicError("t", 3), leaderEpoch("t", 0, 77),
                appendReplicas("t", 0, 7), offlineReplicas("t", 0, 7)))))
                .isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().ruleOf("q1").action()).isEqualTo(new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.PatchResponse(
                java.util.List.of(
                        new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetTopicError("t",
                                studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode.of(3)),
                        new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetLeaderEpoch("t", 0, 77),
                        new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.AppendPartitionReplicas("t", 0, java.util.List.of(7)),
                        new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetOfflineReplicas("t", 0, java.util.List.of(7)))));

        // A Metadata rule that names a topic (and no partition), and fires for every answer until it is disarmed.
        assertThat(stateOf(arm(id, "b2", patchRuleOnTopic(3, "q2", "t", -1, topicError("t", 3)))))
                .isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector selector = backend.last().ruleOf("q2").selector();
        assertThat(selector.topic()).contains("t");
        assertThat(selector.partition()).isEmpty();
        assertThat(selector.occurrence().isPersistent()).isTrue();

        // A cell the session does not advertise is refused naming its id, and nothing is armed.
        assertThat(refusedWith(() -> arm(id, "c1", patchRuleOn(3, "r1", stripRecords("t", 0)))))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertNoRecord(id, "c1");
    }

    @Test
    void c201_theFetchProduceAndAdminPatchesAreArmedWithEveryFieldStatedAndATruncatingElectionIsOneRuleReachingTheBackendAsStated() {
        String id = openWithFaults("k1");

        assertThat(refusedWith(() -> arm(id, "a1", patchRuleOn(1, "p1", partitionError("t", 0, null)))))
                .as("an error code not stated (0 is a real code)").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> arm(id, "a2", patchRuleOn(1, "p2", logStartOffset("t", 0, null)))))
                .as("an offset not stated (0 is a real offset)").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> arm(id, "a3", patchRuleOn(1, "p3", stripRecords("t", null)))))
                .as("a partition not stated (0 is a real partition)").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> arm(id, "a4", patchRuleOn(19, "p4", throttle(null)))))
                .as("a throttle time not stated (0 is a real time)").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        for (String key : new String[] {"a1", "a2", "a3", "a4"}) {
            assertNoRecord(id, key);
        }

        assertThat(stateOf(arm(id, "b1", patchRuleOn(1, "q1", partitionError("t", 0, 1), highWatermark("t", 0, 1L),
                lastStableOffset("t", 0, 1L), logStartOffset("t", 0, 0L), stripRecords("t", 0), throttle(40)))))
                .isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().ruleOf("q1").action()).isEqualTo(new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.PatchResponse(
                java.util.List.of(
                        new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetPartitionError("t", 0,
                                studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode.of(1)),
                        new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetHighWatermark("t", 0, 1L),
                        new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetLastStableOffset("t", 0, 1L),
                        new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetLogStartOffset("t", 0, 0L),
                        new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.StripRecords("t", 0),
                        new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetThrottle(40))));
        assertThat(stateOf(arm(id, "b2", patchRuleOn(0, "q2", partitionError("t2", 0, 19)))))
                .isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(stateOf(arm(id, "b3", patchRuleOn(19, "q3", throttle(90)))))
                .isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().ruleOf("q3").action()).isEqualTo(new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.PatchResponse(
                java.util.List.of(new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetThrottle(90))));
        assertThat(refusedWith(() -> arm(id, "c1", patchRuleOn(1, "r1", topicError("t", 3)))))
                .as("a topic error is a Metadata patch: Fetch has none").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertNoRecord(id, "c1");
    }

    // ---- C202 to C204 (#56): a mutation as a rule's action, the targeted coordinator moves, and an error answer beside a patch.

    private static RemoteProto.FaultRuleSpec mutationRule(int api, String ruleId, String group, RemoteProto.RequestPhase phase,
            RemoteProto.MutateStep mutation) {
        RemoteProto.FaultSelector.Builder selector = RemoteProto.FaultSelector.newBuilder().setApiKey(api).setOccurrence(2)
                .setScope(RemoteProto.OccurrenceScope.OCCURRENCE_SCOPE_CLUSTER);
        if (group != null) {
            selector.setGroup(group);
        }
        RemoteProto.ApplyMutationAction.Builder action = RemoteProto.ApplyMutationAction.newBuilder();
        if (mutation != null) {
            action.setMutation(mutation);
        }
        return RemoteProto.FaultRuleSpec.newBuilder().setRuleId(ruleId).setSelector(selector).setPhase(phase)
                .setAction(RemoteProto.FaultAction.newBuilder().setApplyMutation(action)).build();
    }

    private static RemoteProto.MutateStep moveLeaderStep(Integer newLeader) {
        RemoteProto.MoveLeaderMutation.Builder move = RemoteProto.MoveLeaderMutation.newBuilder()
                .setPartition(RemoteProto.TopicPartitionRef.newBuilder().setTopic("t").setPartition(0));
        if (newLeader != null) {
            move.setNewLeader(newLeader);
        }
        return RemoteProto.MutateStep.newBuilder().setMoveLeader(move).build();
    }

    private static RemoteProto.MutateStep moveGroupStep(String group, Integer broker) {
        RemoteProto.MoveGroupCoordinatorMutation.Builder move = RemoteProto.MoveGroupCoordinatorMutation.newBuilder();
        if (group != null) {
            move.setGroup(group);
        }
        if (broker != null) {
            move.setBrokerId(broker);
        }
        return RemoteProto.MutateStep.newBuilder().setMoveGroupCoordinator(move).build();
    }

    @Test
    void c202_aMutationIsARulesActionArmedBeforeApplyWithEveryFieldStatedAndReachesTheBackendAsStatedASecretOrAnUnadvertisedCellIsRefused() {
        String id = openWithFaults("k1");
        RemoteProto.RequestPhase before = RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY;

        assertThat(refusedWith(() -> arm(id, "a1", mutationRule(0, "m1", null, before, null))))
                .as("an action that states no mutation").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> arm(id, "a2", mutationRule(0, "m2", null, before, moveLeaderStep(null)))))
                .as("a new leader not stated (0 is a real broker)").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> arm(id, "a3", mutationRule(0, "m3", null, RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_SEND, moveLeaderStep(1)))))
                .as("a trigger completes before the response: its phase is before apply").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        RemoteProto.MutateStep secret = RemoteProto.MutateStep.newBuilder().setChangeScramCredential(
                RemoteProto.ChangeScramCredentialMutation.newBuilder().setUser("u").setPassword("never-echoed")).build();
        assertThat(refusedWith(() -> arm(id, "a4", mutationRule(0, "m4", null, before, secret))))
                .as("a secret-bearing mutation is never a rule's action").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        for (String key : new String[] {"a1", "a2", "a3", "a4"}) {
            assertNoRecord(id, key);
        }

        assertThat(stateOf(arm(id, "b1", mutationRule(0, "q1", null, before, moveLeaderStep(1))))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().ruleOf("q1").action()).isEqualTo(new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.ApplyMutation(
                new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.MoveLeader(
                        new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition("t", 0),
                        new studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId(1))));
        // A cell the session does not advertise (a leader move on Fetch) is refused naming its id.
        assertThat(refusedWith(() -> arm(id, "c1", mutationRule(1, "r1", null, before, moveLeaderStep(1)))))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertNoRecord(id, "c1");
    }

    @Test
    void c203_aGroupCoordinatorMoveIsARuleActionOrAMutationStatingItsGroupAndTheDestinationIsOptionalAndAnUnadvertisedTriggerIsRefused() {
        String id = openWithFaults("k1");
        RemoteProto.RequestPhase before = RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY;

        assertThat(refusedWith(() -> arm(id, "a1", mutationRule(12, "m1", "g", before, moveGroupStep(null, null)))))
                .as("a group not stated").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertNoRecord(id, "a1");
        assertThat(stateOf(arm(id, "b1", mutationRule(12, "q1", "g", before, moveGroupStep("g", null))))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().ruleOf("q1").action()).isEqualTo(new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.ApplyMutation(
                studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.MoveGroupCoordinator.of("g")));
        assertThat(backend.last().ruleOf("q1").selector().group()).contains("g");
        assertThat(stateOf(arm(id, "b2", mutationRule(12, "q2", "h", before, moveGroupStep("h", 2))))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().ruleOf("q2").action()).isEqualTo(new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.ApplyMutation(
                new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.MoveGroupCoordinator("h",
                        java.util.Optional.of(new studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId(2)))));
        // The transaction coordinator trigger is not advertised by this session: refused naming its id.
        RemoteProto.MutateStep txn = RemoteProto.MutateStep.newBuilder().setMoveTransactionCoordinator(
                RemoteProto.MoveTransactionCoordinatorMutation.newBuilder().setTransactionalId("txn")).build();
        assertThat(refusedWith(() -> arm(id, "c1", mutationRule(24, "r1", null, before, txn))))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertNoRecord(id, "c1");
    }

    @Test
    void c204_aTypedErrorBeforeApplyAndAResponsePatchBeforeSendOnOneApiAreBothArmedAndReachTheBackendAsStated() {
        String id = openWithFaults("k1");
        RemoteProto.FaultRuleSpec error = RemoteProto.FaultRuleSpec.newBuilder().setRuleId("e")
                .setSelector(RemoteProto.FaultSelector.newBuilder().setApiKey(0).setOccurrence(1)
                        .setScope(RemoteProto.OccurrenceScope.OCCURRENCE_SCOPE_CLUSTER))
                .setPhase(RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY)
                .setAction(RemoteProto.FaultAction.newBuilder().setReturnError(RemoteProto.ReturnErrorAction.newBuilder().setErrorCode(10)))
                .build();
        assertThat(stateOf(arm(id, "b1", error))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(stateOf(arm(id, "b2", patchRuleOn(0, "p", partitionError("t2", 0, 19))))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().ruleOf("e").phase()).isEqualTo(studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_APPLY);
        assertThat(backend.last().ruleOf("p").phase()).isEqualTo(studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_SEND);
    }

    // ---- C205 (#56): the broker predicate of a selector.

    private static RemoteProto.FaultRuleSpec errorOnBroker(int api, String ruleId, Integer broker) {
        RemoteProto.FaultSelector.Builder selector = RemoteProto.FaultSelector.newBuilder().setApiKey(api).setOccurrence(1)
                .setScope(RemoteProto.OccurrenceScope.OCCURRENCE_SCOPE_CLUSTER);
        if (broker != null) {
            selector.setBrokerId(broker);
        }
        return RemoteProto.FaultRuleSpec.newBuilder().setRuleId(ruleId).setSelector(selector)
                .setPhase(RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY)
                .setAction(RemoteProto.FaultAction.newBuilder().setReturnError(RemoteProto.ReturnErrorAction.newBuilder().setErrorCode(10)))
                .build();
    }

    @Test
    void c205_aSelectorMayNameTheBrokerThatReceivedARequestANegativeIdIsRefusedAndAnApiWithoutItsCellIsRefusedNamingTheId() {
        String id = openWithFaults("k1");

        assertThat(refusedWith(() -> arm(id, "a1", errorOnBroker(0, "p1", -1))))
                .as("a negative broker id").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertNoRecord(id, "a1");
        assertThat(stateOf(arm(id, "b1", errorOnBroker(0, "q1", 2)))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().ruleOf("q1").selector().broker()).contains(2);
        assertThat(stateOf(arm(id, "b2", errorOnBroker(0, "q2", 0)))).as("0 is a real broker").isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().ruleOf("q2").selector().broker()).contains(0);
        assertThat(stateOf(arm(id, "b3", errorOnBroker(0, "q3", null)))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().ruleOf("q3").selector().broker()).isEmpty();
        // The Fetch cell is not advertised by this session: refused naming its id.
        assertThat(refusedWith(() -> arm(id, "c1", errorOnBroker(1, "r1", 1)))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertNoRecord(id, "c1");
    }

    // ---- C209 to C211 (#56): the group scope of a batched request, partial error -1 and the pending-request predicate ----

    private static RemoteProto.FaultRuleSpec ruleOf(RemoteProto.FaultSelector.Builder selector, RemoteProto.RequestPhase phase,
            RemoteProto.FaultAction.Builder action, String ruleId) {
        return RemoteProto.FaultRuleSpec.newBuilder().setRuleId(ruleId).setSelector(selector).setPhase(phase).setAction(action).build();
    }

    @Test
    void c209_aGroupSelectorWithAPartialErrorOnABatchedOffsetFetchIsArmedAsTheDomainRuleAndRefusedNamingEveryCellTheSessionLacks() {
        String id = openWithFaults("k1");
        RemoteProto.FaultSelector.Builder selector = RemoteProto.FaultSelector.newBuilder().setApiKey(9).setGroup("g-b").setOccurrence(1)
                .setScope(RemoteProto.OccurrenceScope.OCCURRENCE_SCOPE_CLUSTER);
        RemoteProto.FaultAction.Builder action = RemoteProto.FaultAction.newBuilder().setReturnPartitionError(
                RemoteProto.ReturnPartitionErrorAction.newBuilder().setErrorCode(14));

        assertThat(stateOf(arm(id, "a1", ruleOf(selector, RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY, action, "g1"))))
                .isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        var held = backend.last().ruleOf("g1");
        assertThat(held.selector().group()).contains("g-b");
        assertThat(held.selector().api().value()).isEqualTo((short) 9);
        assertThat(held.action()).isEqualTo(new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.ReturnPartitionError(
                studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode.of(14)));
        // An empty group is refused before any record, as for every API.
        assertThat(refusedWith(() -> arm(id, "a2", ruleOf(selector.clone().setGroup(""), RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY, action, "g2"))))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertNoRecord(id, "a2");

        backend.notAdvertised = Set.of("fault.before-apply.partial-error.api-9.code-14", "fault.match.api-9.group");
        String lacking = open("k2").getSessionId();
        try {
            arm(lacking, "a1", ruleOf(selector, RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY, action, "g3"));
            throw new AssertionError("a per-group error the backend lacks was armed");
        } catch (StatusRuntimeException refused) {
            assertThat(RemoteClient.kindOf(refused)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
            assertThat(RemoteClient.detailOf(refused).getMissingCapabilityIdsList())
                    .containsExactlyInAnyOrder("fault.before-apply.partial-error.api-9.code-14", "fault.match.api-9.group");
        }
        assertNoRecord(lacking, "a1");
    }

    @Test
    void c210_aPartialErrorMayCarryCodeMinusOneAndTheRuleHoldsExactlyThatCode() {
        String id = openWithFaults("k1");
        RemoteProto.FaultSelector.Builder selector = RemoteProto.FaultSelector.newBuilder().setApiKey(8).setTopic("t").setPartition(1)
                .setOccurrence(1).setScope(RemoteProto.OccurrenceScope.OCCURRENCE_SCOPE_CLUSTER);
        RemoteProto.FaultAction.Builder action = RemoteProto.FaultAction.newBuilder().setReturnPartitionError(
                RemoteProto.ReturnPartitionErrorAction.newBuilder().setErrorCode(-1));

        assertThat(stateOf(arm(id, "a1", ruleOf(selector, RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY, action, "m1"))))
                .isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().ruleOf("m1").action()).isEqualTo(new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.ReturnPartitionError(
                studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode.of(-1)));
        assertThat(studio.goodlabs.kafka.kestrel.domain.fault.FaultCapabilities.required(backend.last().ruleOf("m1")).stream().map(c -> c.value()))
                .contains("fault.before-apply.partial-error.api-8.code-neg1");
    }

    @Test
    void c211_aSelectorMayAskForARequestAlreadyPendingOnlyWithAnErrorBeforeApplyOrObserveAndOnlyWhereTheSessionAdvertisesItNamingTheCell() {
        String id = openWithFaults("k1");
        assertThat(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList())
                .contains("fault.selector.pending.v1");
        RemoteProto.FaultSelector.Builder selector = RemoteProto.FaultSelector.newBuilder().setApiKey(1).setOccurrence(1)
                .setScope(RemoteProto.OccurrenceScope.OCCURRENCE_SCOPE_CLUSTER).setIncludePending(true);
        RemoteProto.FaultAction.Builder error = RemoteProto.FaultAction.newBuilder().setReturnError(
                RemoteProto.ReturnErrorAction.newBuilder().setErrorCode(70));

        assertThat(stateOf(arm(id, "a1", ruleOf(selector, RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY, error, "pe1"))))
                .isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().ruleOf("pe1").selector().includePending()).isTrue();
        // Not set is false: only the requests that arrive after the arming.
        assertThat(stateOf(arm(id, "a2", ruleOf(selector.clone().clearIncludePending(), RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY, error, "pe2"))))
                .isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().ruleOf("pe2").selector().includePending()).isFalse();
        // The retried arm of the same rule is the same request; the flag is part of it.
        assertThat(refusedWith(() -> arm(id, "a1", ruleOf(selector.clone().clearIncludePending(), RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY, error, "pe1"))))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
        // Nothing but an error before apply (or an observation) is proven on a request that was already being handled.
        assertThat(refusedWith(() -> arm(id, "b1", ruleOf(selector, RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY,
                RemoteProto.FaultAction.newBuilder().setDisconnectConnection(RemoteProto.DisconnectConnectionAction.getDefaultInstance()), "pe3"))))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertNoRecord(id, "b1");

        backend.notAdvertised = Set.of("fault.match.api-1.pending");
        String lacking = open("k2").getSessionId();
        try {
            arm(lacking, "a1", ruleOf(selector, RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY, error, "pe4"));
            throw new AssertionError("a pending-request predicate the backend lacks was armed");
        } catch (StatusRuntimeException refused) {
            assertThat(RemoteClient.kindOf(refused)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
            assertThat(RemoteClient.detailOf(refused).getMissingCapabilityIdsList()).containsExactly("fault.match.api-1.pending");
        }
        assertNoRecord(lacking, "a1");
    }

    // ---- C212 (#56): a request hold that answers with an error when it is released ----

    @Test
    void c212_aHoldMayAnswerWithAnErrorWhenReleasedTheCodeIsPartOfTheRequestAndASessionLackingACellIsRefusedNamingEveryMissingId() {
        String id = openWithHolds("k1");
        assertThat(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList())
                .contains("fault.hold.answer-error.v1");
        RemoteProto.FaultRuleSpec answering = RemoteProto.FaultRuleSpec.newBuilder().setRuleId("h1").setSelector(produceOfT0())
                .setPhase(RemoteProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY)
                .setAction(RemoteProto.FaultAction.newBuilder().setHoldRequest(
                        RemoteProto.HoldRequestAction.newBuilder().setAnswerOnReleaseErrorCode(10)))
                .build();

        assertThat(stateOf(arm(id, "a1", answering))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().ruleOf("h1").action())
                .isEqualTo(studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.HoldRequest.answeringWith(
                        studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode.of(10)));
        // 0 is a real code: set to 0 is an answer with NONE, not the absence of one.
        RemoteProto.FaultRuleSpec zero = answering.toBuilder().setRuleId("h0").setAction(RemoteProto.FaultAction.newBuilder().setHoldRequest(
                RemoteProto.HoldRequestAction.newBuilder().setAnswerOnReleaseErrorCode(0))).build();
        assertThat(refusedWith(() -> arm(id, "a0", zero))).as("a code this session has no cell for").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        // The retried arm of the same rule without the answer is another request.
        RemoteProto.FaultRuleSpec plain = answering.toBuilder().setAction(RemoteProto.FaultAction.newBuilder().setHoldRequest(
                RemoteProto.HoldRequestAction.getDefaultInstance())).build();
        assertThat(refusedWith(() -> arm(id, "a1", plain))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);

        backend.notAdvertised = Set.of("fault.before-apply.hold.api-0.answer-error");
        String lacking = open("k2").getSessionId();
        try {
            arm(lacking, "a1", answering);
            throw new AssertionError("a hold that answers the backend lacks was armed");
        } catch (StatusRuntimeException refused) {
            assertThat(RemoteClient.kindOf(refused)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
            assertThat(RemoteClient.detailOf(refused).getMissingCapabilityIdsList())
                    .containsExactly("fault.before-apply.hold.api-0.answer-error");
        }
        assertNoRecord(lacking, "a1");
    }

    // ---- C213 to C217 (#56): the residual capabilities ----

    private static RemoteProto.ResponsePatchSpec truncation(RemoteProto.FrameCorruption mode, Integer keepBytes) {
        RemoteProto.FrameCorruptionPatch.Builder patch = RemoteProto.FrameCorruptionPatch.newBuilder().setMode(mode);
        if (keepBytes != null) {
            patch.setKeepBytes(keepBytes);
        }
        return RemoteProto.ResponsePatchSpec.newBuilder().setCorruptFrame(patch).build();
    }

    @Test
    void c213_aTruncationMayKeepAnExactNumberOfBytesOnlyForTheTruncateModeWithinBoundsTheValueIsPartOfTheRequestAndASessionLackingTheCellIsRefused() {
        String id = openWithFaults("k1");
        assertThat(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList())
                .contains("fault.patch.keep-bytes.v1");
        String keeping = id;

        assertThat(refusedWith(() -> arm(keeping, "a1", patchRuleOn(3, "p1", truncation(RemoteProto.FrameCorruption.FRAME_CORRUPTION_GARBAGE_BODY, 9)))))
                .as("keep_bytes on another mode").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> arm(keeping, "a2", patchRuleOn(3, "p2", truncation(RemoteProto.FrameCorruption.FRAME_CORRUPTION_TRUNCATE, 0)))))
                .as("0 bytes").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> arm(keeping, "a3", patchRuleOn(3, "p3", truncation(RemoteProto.FrameCorruption.FRAME_CORRUPTION_TRUNCATE, (1 << 20) + 1)))))
                .as("beyond the bound").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        for (String key : new String[] {"a1", "a2", "a3"}) {
            assertNoRecord(keeping, key);
        }
        assertThat(stateOf(arm(keeping, "b1", patchRuleOn(3, "q1", truncation(RemoteProto.FrameCorruption.FRAME_CORRUPTION_TRUNCATE, 9)))))
                .isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().ruleOf("q1").action()).isEqualTo(new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.PatchResponse(
                java.util.List.of(studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.CorruptFrame.truncateKeeping(9))));
        assertThat(stateOf(arm(keeping, "b2", patchRuleOn(3, "q2", truncation(RemoteProto.FrameCorruption.FRAME_CORRUPTION_TRUNCATE, null)))))
                .isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().ruleOf("q2").action()).as("not set is the first half of the frame").isEqualTo(
                new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.PatchResponse(java.util.List.of(
                        new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.CorruptFrame(
                                studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.CorruptFrame.Mode.TRUNCATE))));
        assertThat(refusedWith(() -> arm(keeping, "b1", patchRuleOn(3, "q1", truncation(RemoteProto.FrameCorruption.FRAME_CORRUPTION_TRUNCATE, 10)))))
                .as("the value is part of the request identity").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);

        // A session whose backend lacks the cell is refused naming it.
        backend.notAdvertised = Set.of("fault.before-send.patch.api-3.truncate.keep-bytes");
        String lacking = open("k2").getSessionId();
        try {
            arm(lacking, "a1", patchRuleOn(3, "p1", truncation(RemoteProto.FrameCorruption.FRAME_CORRUPTION_TRUNCATE, 9)));
            throw new AssertionError("a truncation the backend cannot keep was armed");
        } catch (StatusRuntimeException refused) {
            assertThat(RemoteClient.kindOf(refused)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        }
        assertNoRecord(lacking, "a1");
        assertThat(id).isNotBlank();
    }

    @Test
    void c214_aPatchMayNameTheControllerAnAnswerReportsWithTheBrokerStatedAndASessionLackingTheCellIsRefusedNamingItsId() {
        String id = openWithFaults("k1");
        RemoteProto.ResponsePatchSpec unstated = RemoteProto.ResponsePatchSpec.newBuilder()
                .setSetControllerId(RemoteProto.SetControllerIdPatch.getDefaultInstance()).build();
        RemoteProto.ResponsePatchSpec zero = RemoteProto.ResponsePatchSpec.newBuilder()
                .setSetControllerId(RemoteProto.SetControllerIdPatch.newBuilder().setBrokerId(0)).build();

        assertThat(refusedWith(() -> arm(id, "a1", patchRuleOn(3, "p1", unstated)))).as("0 is a real broker, so not set is refused")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertNoRecord(id, "a1");
        assertThat(stateOf(arm(id, "b1", patchRuleOn(3, "q1", zero)))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().ruleOf("q1").action()).isEqualTo(new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.PatchResponse(
                java.util.List.of(new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetControllerId(0))));

        backend.notAdvertised = Set.of("fault.before-send.patch.api-3.set-controller-id");
        String lacking = open("k2").getSessionId();
        try {
            arm(lacking, "a1", patchRuleOn(3, "p1", zero));
            throw new AssertionError("a controller patch the backend cannot make was armed");
        } catch (StatusRuntimeException refused) {
            assertThat(RemoteClient.kindOf(refused)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
            assertThat(RemoteClient.detailOf(refused).getMissingCapabilityIdsList())
                    .containsExactly("fault.before-send.patch.api-3.set-controller-id");
        }
        assertNoRecord(lacking, "a1");
    }

    @Test
    void c217_aDescribeClusterPatchMayNameTheControllerTheAnswerReportsWithTheBrokerStatedAndASessionLackingTheCellIsRefusedNamingItsId() {
        String id = openWithFaults("k1");
        RemoteProto.ResponsePatchSpec unstated = RemoteProto.ResponsePatchSpec.newBuilder()
                .setSetControllerId(RemoteProto.SetControllerIdPatch.getDefaultInstance()).build();
        RemoteProto.ResponsePatchSpec zero = RemoteProto.ResponsePatchSpec.newBuilder()
                .setSetControllerId(RemoteProto.SetControllerIdPatch.newBuilder().setBrokerId(0)).build();

        assertThat(refusedWith(() -> arm(id, "a1", patchRuleOn(60, "p1", unstated)))).as("0 is a real broker, so not set is refused")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertNoRecord(id, "a1");
        assertThat(stateOf(arm(id, "b1", patchRuleOn(60, "q1", zero)))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().ruleOf("q1").action()).isEqualTo(new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.PatchResponse(
                java.util.List.of(new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetControllerId(0))));

        backend.notAdvertised = Set.of("fault.before-send.patch.api-60.set-controller-id");
        String lacking = open("k2").getSessionId();
        try {
            arm(lacking, "a1", patchRuleOn(60, "p1", zero));
            throw new AssertionError("a controller patch the backend cannot make was armed");
        } catch (StatusRuntimeException refused) {
            assertThat(RemoteClient.kindOf(refused)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
            assertThat(RemoteClient.detailOf(refused).getMissingCapabilityIdsList())
                    .containsExactly("fault.before-send.patch.api-60.set-controller-id");
        }
        assertNoRecord(lacking, "a1");
    }

    @Test
    void c215_aConnectionSelectorMayIncludeOpenConnectionsOnlyForAStopReadingTheFlagIsPartOfTheRequestAndASessionLackingTheCellIsRefused() {
        String id = openWithConnectionFaults("k1");
        assertThat(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList())
                .contains("fault.connection.selector.open.v1");
        RemoteProto.ConnectionRuleSpec open = connection("c1", 1, stopReading(500)).toBuilder()
                .setSelector(RemoteProto.ConnectionSelectorSpec.newBuilder().setCount(1).setBrokerId(0).setIncludeOpen(true)).build();
        RemoteProto.ConnectionRuleSpec refusingOpen = refusing("c2", 1).toBuilder()
                .setSelector(RemoteProto.ConnectionSelectorSpec.newBuilder().setCount(1).setIncludeOpen(true)).build();

        assertThat(refusedWith(() -> armConnection(id, "a1", refusingOpen))).as("include_open on a refusal")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertNoRecord(id, "a1");
        assertThat(stateOf(armConnection(id, "b1", open))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().connectionRuleOf("c1").selector()).isEqualTo(
                studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule.ConnectionSelector
                        .nextOn(new studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId(0), 1).includingOpen());
        assertThat(refusedWith(() -> armConnection(id, "b1", open.toBuilder().setSelector(
                RemoteProto.ConnectionSelectorSpec.newBuilder().setCount(1).setBrokerId(0)).build())))
                .as("the flag is part of the request identity").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);

        backend.notAdvertised = Set.of("fault.connection.match.open");
        String lacking = openWithConnectionFaults("k2");
        try {
            armConnection(lacking, "a1", open);
            throw new AssertionError("a selector the backend cannot honour was armed");
        } catch (StatusRuntimeException refused) {
            assertThat(RemoteClient.kindOf(refused)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
            assertThat(RemoteClient.detailOf(refused).getMissingCapabilityIdsList()).containsExactly("fault.connection.match.open");
        }
        assertNoRecord(lacking, "a1");
    }

    @Test
    void c216_aBrokerMayBeAddedOnANewEndpointTheFlagIsPartOfTheRequestAndASessionLackingTheCellIsRefusedNamingIt() {
        String id = openWithMutations("k1");
        assertThat(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList())
                .contains("cluster.mutation.add-broker.new-endpoint.v1");
        RemoteProto.MutateStep rehomed = RemoteProto.MutateStep.newBuilder().setAddBroker(
                RemoteProto.AddBrokerMutation.newBuilder().setBrokerId(2).setNewEndpoint(true)).build();

        RemoteProto.Operation first = mutate(id, "m1", rehomed);
        assertThat(stateOf(first)).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(first.getExecuteMutation().getKind()).isEqualTo("add-broker");
        assertThat(backend.mutationsApplied).containsExactly(studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.AddBroker.withIdOnNewEndpoint(2));
        assertThat(refusedWith(() -> mutate(id, "m1", RemoteProto.MutateStep.newBuilder().setAddBroker(
                RemoteProto.AddBrokerMutation.newBuilder().setBrokerId(2)).build())))
                .as("the flag is part of the request identity").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);

        backend.notAdvertised = java.util.Set.of("cluster.mutation.add-broker.new-endpoint");
        String lacking = openWithMutations("k2");
        RemoteProto.ErrorKind kind = refusedWith(() -> mutate(lacking, "m1", rehomed));
        assertThat(kind).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
    }

    // ---- C206 to C208 (#56): retention of a withheld response across the peer's close ----

    private static RemoteProto.FaultRuleSpec retaining(String ruleId, Integer retainMillis, Integer releaseAfterMillis, String snapshot) {
        RemoteProto.WithholdResponseAction.Builder b = RemoteProto.WithholdResponseAction.newBuilder();
        if (retainMillis != null) {
            b.setRetainOnPeerCloseMillis(retainMillis);
        }
        if (releaseAfterMillis != null) {
            b.setReleaseAfterMillis(releaseAfterMillis);
        }
        if (snapshot != null) {
            b.setReplaceWithSnapshot(snapshot);
        }
        return withholdsResponse(ruleId).toBuilder().setAction(RemoteProto.FaultAction.newBuilder().setWithholdResponse(b)).build();
    }

    private static RemoteProto.ResponseDelivery remoteDelivery(
            RemoteProto.ResponseDeliveryOutcome outcome, RemoteProto.PeerCloseKind peerClose, RemoteProto.WriteAttempt attempt,
            String errorClass) {
        RemoteProto.ResponseDelivery.Builder b = RemoteProto.ResponseDelivery.newBuilder().setOutcome(outcome).setAttempt(attempt);
        if (peerClose != null) {
            b.setPeerClose(peerClose);
        }
        if (errorClass != null) {
            b.setErrorClass(errorClass);
        }
        return b.build();
    }

    @Test
    void c206_aResponseIsRetainedAcrossThePeersCloseOnlyWithABoundInRangeAndNoReleaseBoundOrReplacementAndOnlyWhereTheSessionAdvertisesItNamingTheCell() {
        String id = openWithHolds("k1");
        assertThat(principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList())
                .contains("fault.hold.retain.v1");

        assertThat(stateOf(arm(id, "a1", retaining("w1", 5000, null, null)))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(stateOf(arm(id, "a2", retaining("w2", 60000, null, null)))).as("the longest bound").isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(stateOf(arm(id, "a3", retaining("w3", null, null, null)))).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
        assertThat(backend.last().ruleOf("w1").action())
                .isEqualTo(studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.WithholdResponse.retainingOnPeerClose(java.time.Duration.ofSeconds(5)));
        assertThat(backend.last().ruleOf("w2").action())
                .isEqualTo(studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.WithholdResponse.retainingOnPeerClose(java.time.Duration.ofSeconds(60)));
        assertThat(backend.last().ruleOf("w3").action()).as("not set is the default policy: a lost connection discards")
                .isEqualTo(new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.WithholdResponse());
        assertThat(arm(id, "a1", retaining("w1", 5000, null, null))).as("a retried arm returns the record").isNotNull();
        assertThat(refusedWith(() -> arm(id, "a1", retaining("w1", 6000, null, null)))).as("the bound is part of the request")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
        for (int bad : new int[] {0, 60001, -1}) {
            assertThat(refusedWith(() -> arm(id, "b" + bad, retaining("w9", bad, null, null)))).as("retention bound " + bad + " ms")
                    .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
            assertNoRecord(id, "b" + bad);
        }
        assertThat(refusedWith(() -> arm(id, "c1", retaining("w8", 5000, 1000, null))))
                .as("a retained response is released on signal: it has no release bound").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertNoRecord(id, "c1");
        assertThat(refusedWith(() -> arm(id, "c2", retaining("w7", 5000, null, "snapshot"))))
                .as("a retained response is not replaced by a snapshot").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertNoRecord(id, "c2");

        backend.notAdvertised = Set.of("fault.before-send.withhold.api-0.survive-peer-close");
        String lacking = open("k2").getSessionId();
        try {
            arm(lacking, "a1", retaining("w4", 5000, null, null));
            throw new AssertionError("a retention the backend lacks was armed");
        } catch (StatusRuntimeException refused) {
            assertThat(RemoteClient.kindOf(refused)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
            assertThat(RemoteClient.detailOf(refused).getMissingCapabilityIdsList())
                    .containsExactly("fault.before-send.withhold.api-0.survive-peer-close");
        }
        assertNoRecord(lacking, "a1");
        assertThat(stateOf(arm(lacking, "a2", withholdsResponse("w5")))).as("the default withhold is still honoured")
                .isEqualTo(RemoteProto.OperationState.SUCCEEDED);
    }

    @Test
    void c207_aReleaseOfARetainedResponseReportsWhatBecameOfItsWriteTheEventAgreesAndNothingIsClaimedAfterThePeerClosedOrWhenTheBoundDroppedIt() {
        RemoteReader reader = new RemoteReader();
        Object[][] cases = {
            {studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery.Outcome.WRITTEN, null,
                    studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery.Attempt.ACCEPTED, null,
                    remoteDelivery(RemoteProto.ResponseDeliveryOutcome.RESPONSE_DELIVERY_OUTCOME_WRITTEN, null,
                            RemoteProto.WriteAttempt.WRITE_ATTEMPT_ACCEPTED, null),
                    RemoteReader.DeliveryReading.WRITTEN},
            {studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery.Outcome.PEER_CLOSED,
                    studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery.PeerClose.FIN,
                    studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery.Attempt.ACCEPTED, null,
                    remoteDelivery(RemoteProto.ResponseDeliveryOutcome.RESPONSE_DELIVERY_OUTCOME_PEER_CLOSED,
                            RemoteProto.PeerCloseKind.PEER_CLOSE_KIND_FIN, RemoteProto.WriteAttempt.WRITE_ATTEMPT_ACCEPTED, null),
                    RemoteReader.DeliveryReading.PEER_CLOSED},
            {studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery.Outcome.PEER_CLOSED,
                    studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery.PeerClose.RST,
                    studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery.Attempt.NOT_ATTEMPTED, null,
                    remoteDelivery(RemoteProto.ResponseDeliveryOutcome.RESPONSE_DELIVERY_OUTCOME_PEER_CLOSED,
                            RemoteProto.PeerCloseKind.PEER_CLOSE_KIND_RST, RemoteProto.WriteAttempt.WRITE_ATTEMPT_NOT_ATTEMPTED, null),
                    RemoteReader.DeliveryReading.PEER_CLOSED},
            {studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery.Outcome.WRITE_FAILED, null,
                    studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery.Attempt.FAILED, "closed",
                    remoteDelivery(RemoteProto.ResponseDeliveryOutcome.RESPONSE_DELIVERY_OUTCOME_WRITE_FAILED, null,
                            RemoteProto.WriteAttempt.WRITE_ATTEMPT_FAILED, "closed"),
                    RemoteReader.DeliveryReading.WRITE_FAILED},
        };
        int n = 0;
        for (Object[] c : cases) {
            n++;
            String id = openWithHolds("k" + n);
            arm(id, "a1", retaining("w1", 5000, null, null));
            studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery onRelease = new studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery(
                    (studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery.Outcome) c[0],
                    java.util.Optional.ofNullable((studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery.PeerClose) c[1]),
                    (studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery.Attempt) c[2], java.util.Optional.ofNullable((String) c[3]));
            backend.last().retainResponse("w1", onRelease);
            waitFor(id, "w1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_FIRED, 10_000);
            backend.last().loseConnections();
            assertThat(waitFor(id, "w1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_RESOLVED, 200).getResultCase())
                    .as("a close of the peer resolves nothing for a retained response")
                    .isEqualTo(RemoteProto.WaitFaultResponse.ResultCase.TIMED_OUT);

            RemoteProto.Operation released = release(id, "x1", "w1");
            RemoteProto.Operation again = release(id, "x2", "w1");
            RemoteProto.ObservedEvent resolved = waitFor(id, "w1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_RESOLVED, 10_000).getFired();
            List<RemoteProto.ObservedEvent> events = finishedEvents(id, "f");

            RemoteProto.HoldOutcome outcome = released.getReleaseHold().getHolds(0);
            assertThat(outcome.getState()).as("released says it left the hold, never that it was delivered")
                    .isEqualTo(RemoteProto.HoldState.HOLD_STATE_RELEASED);
            assertThat(outcome.hasDelivery()).isTrue();
            assertThat(outcome.getDelivery()).as("the release reports the backend's own record exactly").isEqualTo(c[4]);
            assertThat(again.getReleaseHold()).as("a repeated release returns the established outcome with its delivery")
                    .isEqualTo(released.getReleaseHold());
            assertThat(resolved.getResponseReleased().hasDelivery()).isTrue();
            assertThat(resolved.getResponseReleased().getDelivery()).as("the event says what the release answer says").isEqualTo(c[4]);
            assertThat(events).filteredOn(RemoteProto.ObservedEvent::hasResponseReleased).singleElement()
                    .satisfies(e -> assertThat(e.getResponseReleased().getDelivery()).isEqualTo(c[4]));
            assertThat(reader.deliveryReading(outcome.hasDelivery(), outcome.getDelivery())).isEqualTo(c[5]);
            assertThat(reader.claimsWrite(outcome.hasDelivery(), outcome.getDelivery()))
                    .as("only a written outcome claims a hand-off, and never after a close of the peer")
                    .isEqualTo(c[5] == RemoteReader.DeliveryReading.WRITTEN);
        }

        // The bound drops it: a discard has no delivery, and a release after it returns the same discard.
        String id = openWithHolds("k9");
        arm(id, "a1", retaining("w1", 5000, null, null));
        backend.last().retainResponse("w1", new studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery(
                studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery.Outcome.WRITTEN, java.util.Optional.empty(),
                studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery.Attempt.ACCEPTED, java.util.Optional.empty()));
        waitFor(id, "w1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_FIRED, 10_000);
        backend.last().expireRetention();
        RemoteProto.ObservedEvent dropped = waitFor(id, "w1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_RESOLVED, 10_000).getFired();
        RemoteProto.Operation late = release(id, "x1", "w1");
        assertThat(dropped.getResponseReleased().getState()).isEqualTo(RemoteProto.HoldState.HOLD_STATE_DISCARDED);
        assertThat(dropped.getResponseReleased().getCause()).isEqualTo(RemoteProto.HoldCause.HOLD_CAUSE_RETENTION_EXPIRED);
        assertThat(dropped.getResponseReleased().hasDelivery()).as("nothing was written, so nothing is claimed").isFalse();
        assertThat(late.getReleaseHold().getHolds(0).getCause()).isEqualTo(RemoteProto.HoldCause.HOLD_CAUSE_RETENTION_EXPIRED);
        assertThat(late.getReleaseHold().getHolds(0).hasDelivery()).isFalse();
        assertThat(reader.isReleased(late)).as("a discard is never read as a release").isFalse();

        // A response that was not retained claims nothing about its write.
        String plain = openWithHolds("k10");
        arm(plain, "a1", withholdsResponse("w1"));
        backend.last().withholdResponse("w1");
        waitFor(plain, "w1", RemoteProto.FaultWaitKind.FAULT_WAIT_KIND_FIRED, 10_000);
        RemoteProto.HoldOutcome ordinary = release(plain, "x1", "w1").getReleaseHold().getHolds(0);
        assertThat(ordinary.hasDelivery()).isFalse();
        assertThat(reader.deliveryReading(ordinary.hasDelivery(), ordinary.getDelivery())).isEqualTo(RemoteReader.DeliveryReading.NOT_RETAINED);
    }

    @Test
    void c208_aReaderNeverTakesAnUnsetOrUnknownDeliveryOrOneThatContradictsItselfOrAnAttemptAfterACloseAsAWriteTheBackendClaims() {
        RemoteReader reader = new RemoteReader();
        RemoteProto.ResponseDelivery written = remoteDelivery(RemoteProto.ResponseDeliveryOutcome.RESPONSE_DELIVERY_OUTCOME_WRITTEN, null,
                RemoteProto.WriteAttempt.WRITE_ATTEMPT_ACCEPTED, null);
        RemoteProto.ResponseDelivery failed = remoteDelivery(RemoteProto.ResponseDeliveryOutcome.RESPONSE_DELIVERY_OUTCOME_WRITE_FAILED, null,
                RemoteProto.WriteAttempt.WRITE_ATTEMPT_FAILED, "reset");
        RemoteProto.ResponseDelivery fin = remoteDelivery(RemoteProto.ResponseDeliveryOutcome.RESPONSE_DELIVERY_OUTCOME_PEER_CLOSED,
                RemoteProto.PeerCloseKind.PEER_CLOSE_KIND_FIN, RemoteProto.WriteAttempt.WRITE_ATTEMPT_ACCEPTED, null);
        RemoteProto.ResponseDelivery rst = remoteDelivery(RemoteProto.ResponseDeliveryOutcome.RESPONSE_DELIVERY_OUTCOME_PEER_CLOSED,
                RemoteProto.PeerCloseKind.PEER_CLOSE_KIND_RST, RemoteProto.WriteAttempt.WRITE_ATTEMPT_NOT_ATTEMPTED, null);
        assertThat(reader.deliveryReading(true, written)).isEqualTo(RemoteReader.DeliveryReading.WRITTEN);
        assertThat(reader.deliveryReading(true, failed)).isEqualTo(RemoteReader.DeliveryReading.WRITE_FAILED);
        assertThat(reader.deliveryReading(true, fin)).as("an attempt the socket accepted after a close is not a delivery")
                .isEqualTo(RemoteReader.DeliveryReading.PEER_CLOSED);
        assertThat(reader.deliveryReading(true, rst)).isEqualTo(RemoteReader.DeliveryReading.PEER_CLOSED);
        assertThat(reader.deliveryReading(true, fin.toBuilder().setAttempt(RemoteProto.WriteAttempt.WRITE_ATTEMPT_FAILED).setErrorClass("closed").build()))
                .isEqualTo(RemoteReader.DeliveryReading.PEER_CLOSED);
        assertThat(reader.deliveryReading(false, RemoteProto.ResponseDelivery.getDefaultInstance()))
                .as("absent is not retained, never written").isEqualTo(RemoteReader.DeliveryReading.NOT_RETAINED);

        for (RemoteProto.ResponseDelivery bad : List.of(
                RemoteProto.ResponseDelivery.getDefaultInstance(),
                written.toBuilder().setOutcomeValue(77).build(),
                written.toBuilder().setOutcome(RemoteProto.ResponseDeliveryOutcome.RESPONSE_DELIVERY_OUTCOME_UNSPECIFIED).build(),
                written.toBuilder().setAttemptValue(77).build(),
                written.toBuilder().setAttempt(RemoteProto.WriteAttempt.WRITE_ATTEMPT_UNSPECIFIED).build(),
                written.toBuilder().setAttempt(RemoteProto.WriteAttempt.WRITE_ATTEMPT_FAILED).build(),
                written.toBuilder().setPeerClose(RemoteProto.PeerCloseKind.PEER_CLOSE_KIND_FIN).build(),
                written.toBuilder().setErrorClass("closed").build(),
                failed.toBuilder().clearErrorClass().build(),
                failed.toBuilder().setAttempt(RemoteProto.WriteAttempt.WRITE_ATTEMPT_ACCEPTED).build(),
                failed.toBuilder().setPeerClose(RemoteProto.PeerCloseKind.PEER_CLOSE_KIND_RST).build(),
                fin.toBuilder().clearPeerClose().build(),
                fin.toBuilder().setPeerCloseValue(77).build(),
                fin.toBuilder().setPeerClose(RemoteProto.PeerCloseKind.PEER_CLOSE_KIND_UNSPECIFIED).build(),
                fin.toBuilder().setErrorClass("closed").build(),
                fin.toBuilder().setAttempt(RemoteProto.WriteAttempt.WRITE_ATTEMPT_FAILED).build())) {
            assertThat(reader.deliveryReading(true, bad)).as("%s", bad).isEqualTo(RemoteReader.DeliveryReading.UNRECOGNISED);
            assertThat(reader.claimsWrite(true, bad)).as("%s is never a delivery the backend claims", bad).isFalse();
        }
        assertThat(reader.claimsWrite(true, fin)).isFalse();
        assertThat(reader.claimsWrite(true, rst)).isFalse();
        assertThat(reader.claimsWrite(true, failed)).isFalse();
        assertThat(reader.claimsWrite(true, written)).isTrue();

        // An expired retention is a discard whose cause this reader knows; a release by it is not a release.
        assertThat(reader.holdReading(RemoteProto.HoldState.HOLD_STATE_DISCARDED, RemoteProto.HoldCause.HOLD_CAUSE_RETENTION_EXPIRED))
                .isEqualTo(RemoteReader.HoldReading.DISCARDED);
        assertThat(reader.holdReading(RemoteProto.HoldState.HOLD_STATE_RELEASED, RemoteProto.HoldCause.HOLD_CAUSE_RETENTION_EXPIRED))
                .isEqualTo(RemoteReader.HoldReading.UNRECOGNISED);
        assertThat(reader.holdReading(RemoteProto.HoldState.HOLD_STATE_DISCARDED, RemoteProto.HoldCause.UNRECOGNIZED))
                .isEqualTo(RemoteReader.HoldReading.UNRECOGNISED);
    }

    // ---- C227 .. C234: remote signals and preflight (#525, S4; features scenario.signals.v1 and scenario.preflight.v1) --------------

    private static final String PREFLIGHT_FEATURE = "scenario.preflight.v1";

    private List<String> hostFeatures() {
        return principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList();
    }

    /** A preflight request that lists everything the host offers, so only what the test varies decides the answer. */
    private RemoteProto.PreflightRunRequest.Builder preflightOf(RemoteProto.ScenarioDefinition d) {
        return RemoteProto.PreflightRunRequest.newBuilder().setDefinition(d).addRequiredFeatures("scenario.workload-contract.v1").addAllRequiredFeatures(hostFeatures());
    }

    private static RemoteProto.PreflightRunRequest.Builder external(RemoteProto.PreflightRunRequest.Builder request) {
        return request.setExternal(RemoteProto.ActorBinding.getDefaultInstance());
    }

    private static RemoteProto.PreflightCheck check(RemoteProto.PreflightRunResponse response, RemoteProto.PreflightPart part) {
        return response.getChecksList().stream().filter(c -> c.getPart() == part).findFirst().orElseThrow();
    }

    /** A provider that is installed but executes no plan: enough to exercise the managed lane's admission and its creation identity. */
    private static studio.goodlabs.kafka.kestrel.api.ActorExecutorProvider refusingProvider() {
        var reference = new studio.goodlabs.kafka.kestrel.api.ActorExecutorProvider.Reference("refusing-test", "1");
        var client = studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile.undeclared();
        var descriptor = new studio.goodlabs.kafka.kestrel.api.ActorExecutorProvider.Descriptor(reference, "installed, executes nothing", client);
        return new studio.goodlabs.kafka.kestrel.api.ActorExecutorProvider() {
            @Override public Descriptor descriptor() { return descriptor; }
            @Override public studio.goodlabs.kafka.kestrel.api.OperationBinding create() {
                return new studio.goodlabs.kafka.kestrel.api.OperationBinding() {
                    @Override public Capabilities capabilities() { return Capabilities.OPERATIONS_ONLY; }
                    @Override public studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile clientProfile() { return client; }
                    @Override public java.util.Optional<String> unsupported(studio.goodlabs.kafka.kestrel.domain.scenario.OperationRequest request,
                            studio.goodlabs.kafka.kestrel.api.ExecutionTarget target) { return java.util.Optional.of("this test executor runs no plan"); }
                    @Override public Session open(studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload plan,
                            studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints endpoints, BindingContext context) { throw new AssertionError("never opened"); }
                };
            }
        };
    }

    /** The host again, with the refusing provider installed; the principal's client is re-pointed at it. */
    private void startManaged() throws IOException {
        stop();
        registry = BackendRegistry.of(List.of(backend, capable));
        host = KestrelHost.start(HostOptions.of(registry, RemoteClient.verifierText(PRINCIPAL)).withLimits(HostLimits.defaults())
                .withScenarios(true).withRunLimits(runLimits), List.of(refusingProvider()));
        channel = Grpc.newChannelBuilder(host.address(), InsecureChannelCredentials.create()).build();
        principal = new RemoteClient(channel, PRINCIPAL);
        session = new RemoteClient(channel, SESSION);
    }

    private static RemoteProto.ManagedExecutorReference refusingReference() {
        return RemoteProto.ManagedExecutorReference.newBuilder().setId("refusing-test").setRevision("1").build();
    }

    @Test
    void c227_aRunIsJudgedBeforeItExistsPartByPartWithStatusDiagnosticsAndTheFeaturesItNeedsAndNothingIsStartedOrRecorded() {
        var d = definition("c227").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build();
        var structural = principal.scenarios.preflightRun(external(preflightOf(d)).build());
        assertThat(structural.getStatus()).as("structural depth never establishes the target").isEqualTo(RemoteProto.PreflightStatus.PREFLIGHT_STATUS_UNDETERMINABLE);
        assertThat(structural.getDepth()).as("no target was sent, so no backend was asked").isEqualTo(RemoteProto.PreflightDepth.PREFLIGHT_DEPTH_STRUCTURAL);
        assertThat(structural.getChecksList()).extracting(RemoteProto.PreflightCheck::getPart).containsExactly(
                RemoteProto.PreflightPart.PREFLIGHT_PART_DEFINITION, RemoteProto.PreflightPart.PREFLIGHT_PART_BINDING,
                RemoteProto.PreflightPart.PREFLIGHT_PART_EXECUTOR, RemoteProto.PreflightPart.PREFLIGHT_PART_TARGET);
        assertThat(check(structural, RemoteProto.PreflightPart.PREFLIGHT_PART_DEFINITION).getStatus()).isEqualTo(RemoteProto.PreflightStatus.PREFLIGHT_STATUS_ESTABLISHED);
        assertThat(check(structural, RemoteProto.PreflightPart.PREFLIGHT_PART_BINDING).getStatus()).isEqualTo(RemoteProto.PreflightStatus.PREFLIGHT_STATUS_ESTABLISHED);
        assertThat(check(structural, RemoteProto.PreflightPart.PREFLIGHT_PART_EXECUTOR).getStatus()).isEqualTo(RemoteProto.PreflightStatus.PREFLIGHT_STATUS_ESTABLISHED);
        var targetCheck = check(structural, RemoteProto.PreflightPart.PREFLIGHT_PART_TARGET);
        assertThat(targetCheck.getStatus()).isEqualTo(RemoteProto.PreflightStatus.PREFLIGHT_STATUS_UNDETERMINABLE);
        assertThat(targetCheck.getDiagnosticsList()).extracting(RemoteProto.PreflightDiagnostic::getCode).containsExactly("target.not-asked");
        assertThat(structural.hasRefusal()).isFalse();
        var validated = principal.scenarios.validateScenario(RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(d).addRequiredFeatures("scenario.workload-contract.v1").addAllRequiredFeatures(hostFeatures()).build());
        assertThat(structural.getInspection().getDefinitionDigest()).as("the digest a run of it would report").isNotBlank().isEqualTo(validated.getDefinitionDigest());
        assertThat(structural.getRequiredFeatureIdsList()).isEqualTo(validated.getRequiredFeatureIdsList());
        assertThat(backend.sessions).as("nothing was provisioned").isEmpty();

        // A well-formed request that does not fit is a normal answer naming the part: a declared workload with nothing to perform it.
        var none = principal.scenarios.preflightRun(preflightOf(d).setNone(com.google.protobuf.Empty.getDefaultInstance()).build());
        assertThat(none.getStatus()).isEqualTo(RemoteProto.PreflightStatus.PREFLIGHT_STATUS_REFUSED);
        assertThat(none.getRefusalKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
        assertThat(check(none, RemoteProto.PreflightPart.PREFLIGHT_PART_DEFINITION).getStatus()).isEqualTo(RemoteProto.PreflightStatus.PREFLIGHT_STATUS_ESTABLISHED);
        var binding = check(none, RemoteProto.PreflightPart.PREFLIGHT_PART_BINDING);
        assertThat(binding.getStatus()).isEqualTo(RemoteProto.PreflightStatus.PREFLIGHT_STATUS_REFUSED);
        assertThat(binding.getDiagnosticsList()).extracting(RemoteProto.PreflightDiagnostic::getCode).containsExactly("binding.workload-required");
        assertThat(binding.getDiagnostics(0).getSeverity()).isEqualTo(RemoteProto.PreflightSeverity.PREFLIGHT_SEVERITY_ERROR);
        for (var later : List.of(RemoteProto.PreflightPart.PREFLIGHT_PART_EXECUTOR, RemoteProto.PreflightPart.PREFLIGHT_PART_TARGET))
            assertThat(check(none, later).getStatus()).as("not evaluated after a refusal").isEqualTo(RemoteProto.PreflightStatus.PREFLIGHT_STATUS_UNDETERMINABLE);
        // It recorded nothing: the same read twice answers the same, and no run or operation came of it.
        assertThat(principal.scenarios.preflightRun(external(preflightOf(d)).build())).isEqualTo(structural);
        assertThat(backend.sessions).isEmpty();
    }

    @Test
    void c228_aPreflightWithATargetAsksTheActualBackendRegistryAndTheBackendsStaticAnswerAndNeverOpensAClusterOrClaimsQualification() {
        var d = armingDefinition("c228");
        // A backend that lacks what the definition requires: Unsupported at PREFLIGHT naming it, the answer a run for it ends with.
        var lacking = principal.scenarios.preflightRun(external(preflightOf(d)).setTarget(target("scripted")).build());
        assertThat(lacking.getDepth()).isEqualTo(RemoteProto.PreflightDepth.PREFLIGHT_DEPTH_TARGET);
        assertThat(lacking.getStatus()).isEqualTo(RemoteProto.PreflightStatus.PREFLIGHT_STATUS_REFUSED);
        var targetCheck = check(lacking, RemoteProto.PreflightPart.PREFLIGHT_PART_TARGET);
        assertThat(targetCheck.getStatus()).isEqualTo(RemoteProto.PreflightStatus.PREFLIGHT_STATUS_REFUSED);
        assertThat(targetCheck.getDiagnostics(0).getCode()).isEqualTo("target.capability-missing");
        assertThat(targetCheck.getDiagnostics(0).getMissingCapabilityIdsList()).contains("fault.arming");
        assertThat(lacking.getRefusalKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSUPPORTED);
        assertThat(lacking.getRefusal().getStage()).isEqualTo(RemoteProto.UnsupportedStage.UNSUPPORTED_STAGE_PREFLIGHT);
        assertThat(lacking.getRefusal().getMissingCapabilityIdsList()).contains("fault.arming");
        assertThat(backend.sessions).as("the backend was asked, no cluster was opened").isEmpty();
        RemoteProto.Run ended = awaitTerminal(runIdOf(createRun("k1", d, target("scripted").build())));
        assertThat(ended.getOutcome().getKind()).as("a run ends as the preflight said").isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSUPPORTED);
        assertThat(ended.getOutcome().getMissingCapabilityIdsList()).containsAll(lacking.getRefusal().getMissingCapabilityIdsList());

        // A backend that supports it: established, and it says that this is the static answer only.
        capable.faultsAdvertised = true;
        var capableAnswer = principal.scenarios.preflightRun(external(preflightOf(d)).setTarget(target("scripted-capable")).build());
        assertThat(capableAnswer.getStatus()).isEqualTo(RemoteProto.PreflightStatus.PREFLIGHT_STATUS_ESTABLISHED);
        var notice = check(capableAnswer, RemoteProto.PreflightPart.PREFLIGHT_PART_TARGET).getDiagnostics(0);
        assertThat(notice.getCode()).isEqualTo("target.static-only");
        assertThat(notice.getSeverity()).isEqualTo(RemoteProto.PreflightSeverity.PREFLIGHT_SEVERITY_NOTICE);
        assertThat(capable.sessions).as("established is not a cluster").isEmpty();

        // A backend nobody registered is the registry's answer, in the target part: invalid, not a transport error.
        var unknown = principal.scenarios.preflightRun(external(preflightOf(d)).setTarget(target("no-such-backend")).build());
        assertThat(unknown.getStatus()).isEqualTo(RemoteProto.PreflightStatus.PREFLIGHT_STATUS_REFUSED);
        assertThat(check(unknown, RemoteProto.PreflightPart.PREFLIGHT_PART_TARGET).getDiagnostics(0).getCode()).isEqualTo("target.backend-unknown");
        assertThat(unknown.getRefusalKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
        // The target is judged only when everything before it stands: a refused binding is not sent to a backend.
        backend.sessions.clear();
        var refusedBinding = principal.scenarios.preflightRun(preflightOf(d).setNone(com.google.protobuf.Empty.getDefaultInstance()).setTarget(target("scripted-capable")).build());
        assertThat(check(refusedBinding, RemoteProto.PreflightPart.PREFLIGHT_PART_TARGET).getStatus()).isEqualTo(RemoteProto.PreflightStatus.PREFLIGHT_STATUS_UNDETERMINABLE);
    }

    @Test
    void c229_aPreflightIsRefusedBeforeItAnswersWhenItNamesNoBindingCannotBeDecodedOrDoesNotAskForTheFeatureAndAnUnknownExecutorIsNotFound() throws Exception {
        var d = definition("c229").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build();
        assertThat(refusedWith(() -> principal.scenarios.preflightRun(preflightOf(d).build())))
                .as("there is no default lane").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> principal.scenarios.preflightRun(external(preflightOf(RemoteProto.ScenarioDefinition.getDefaultInstance())).build())))
                .as("a definition that cannot be decoded is refused as ValidateScenario refuses it").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> principal.scenarios.preflightRun(RemoteProto.PreflightRunRequest.newBuilder().setDefinition(d).addRequiredFeatures("scenario.workload-contract.v1")
                .setExternal(RemoteProto.ActorBinding.getDefaultInstance()).build())))
                .as("the preflight is asked for by name").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        var stated = definition("c229b").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).addStatedCapabilityIds("a.capability").build();
        assertThat(refusedWith(() -> principal.scenarios.preflightRun(RemoteProto.PreflightRunRequest.newBuilder().setDefinition(stated).addRequiredFeatures("scenario.workload-contract.v1")
                .addRequiredFeatures(PREFLIGHT_FEATURE).setExternal(RemoteProto.ActorBinding.getDefaultInstance()).build())))
                .as("an extension the definition needs and the request does not list").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(refusedWith(() -> principal.scenarios.preflightRun(preflightOf(d).setManagedExecutor(refusingReference()).build())))
                .as("a host with no installed provider does not offer the managed lane").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        startManaged();
        assertThat(refusedWith(() -> principal.scenarios.preflightRun(preflightOf(d).setManagedExecutor(
                RemoteProto.ManagedExecutorReference.newBuilder().setId("no-such").setRevision("1")).build())))
                .as("an executor nobody installed").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        // An installed executor that does not execute the plan is a normal answer in the executor part.
        var typed = actorRun("c229c", false).getDefinition();
        var refused = principal.scenarios.preflightRun(preflightOf(typed).setManagedExecutor(refusingReference()).build());
        assertThat(refused.getStatus()).isEqualTo(RemoteProto.PreflightStatus.PREFLIGHT_STATUS_REFUSED);
        assertThat(check(refused, RemoteProto.PreflightPart.PREFLIGHT_PART_EXECUTOR).getStatus()).isEqualTo(RemoteProto.PreflightStatus.PREFLIGHT_STATUS_REFUSED);
        assertThat(refused.getRefusalKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSUPPORTED);
        assertThat(refused.getRequiredFeatureIdsList()).as("the lane's own feature is among those the request needs").contains("scenario.managed-execution.v1");
        assertThat(backend.sessions).isEmpty();
    }

    @Test
    void c230_aSignalIsExactlyOneVariantAndNoneIsNeverTheWorkloadHavingFinishedAndEveryVariantStatesItsOwnLegalityAndRefusalChangesNothing() {
        backend.faultsAdvertised = true;
        var d = definition("c230").addSteps(startWorkloadStep()).addSteps(awaitSignalStep("go")).addSteps(awaitWorkloadStep()).build();
        String id = runIdOf(createRun("k1", d));
        awaitPublished(id);
        var before = getRun(id);
        java.util.List<java.util.function.Supplier<RemoteProto.SignalRunRequest>> refused = List.of(
                () -> signalOf(id).build(),
                () -> signalOf(id).setBarrier(RemoteProto.BarrierSignal.newBuilder().setName("nope")).build(),
                () -> signalOf(id).setBarrier(RemoteProto.BarrierSignal.getDefaultInstance()).build(),
                () -> signalOf(id).setCheckpointArrival(RemoteProto.CheckpointArrival.getDefaultInstance()).build(),
                () -> signalOf(id).setCheckpointArrival(RemoteProto.CheckpointArrival.newBuilder().setName("unknown")).build(),
                () -> signalOf(id).setUntypedCompletion(RemoteProto.UntypedCompletion.getDefaultInstance()).build(),
                () -> signalOf(id).setUntypedCompletion(RemoteProto.UntypedCompletion.newBuilder().setReport(RemoteProto.WorkloadReport.getDefaultInstance())).build(),
                () -> signalOf(id).setUntypedCompletion(RemoteProto.UntypedCompletion.newBuilder().setReport(report("a", 1))).build(),
                () -> signalOf(id).addRequiredFeatures(ACTOR_REPORT_FEATURE).setActorCompletion(RemoteProto.ActorCompletion.newBuilder().setReport(clientReport(false))).build(),
                () -> signalOf(id).addRequiredFeatures(ACTOR_REPORT_FEATURE).setActorCompletion(RemoteProto.ActorCompletion.getDefaultInstance()).build());
        for (var request : refused) {
            assertThat(refusedWith(() -> principal.scenarios.signalRun(request.get()))).as(request.get().toString()).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        }
        assertThat(getRun(id)).as("every refusal changed nothing").isEqualTo(before);
        cancel(id);

        // A binding that bound an intervention at the checkpoint requires its receipt with the arrival.
        var request = actorRun("c230b", true);
        String bound = runIdOf(principal.scenarios.createRun(request.build()));
        awaitPublished(bound);
        var unchanged = getRun(bound);
        assertThat(refusedWith(() -> checkpointArrival(bound, "cut"))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(getRun(bound)).isEqualTo(unchanged);
        cancel(bound);

        // A run with no external workload and a run executed by a provider accept no signal at all.
        var noWorkload = definition("c230c").setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setNone(com.google.protobuf.Empty.getDefaultInstance())).build();
        String idle = runIdOf(createRun("k3", noWorkload));
        assertThat(refusedWith(() -> signal(idle))).as("nothing to signal").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        cancel(idle);
    }

    @Test
    void c231_aSignalSaysWhetherItChangedTheRunAndEveryVariantIsAdmittedOnceAndAnExactReplayIsReplayedAndChangesNothing() {
        backend.faultsAdvertised = true;
        var admitted = RemoteProto.SignalDisposition.SIGNAL_DISPOSITION_ADMITTED;
        var replayed = RemoteProto.SignalDisposition.SIGNAL_DISPOSITION_REPLAYED;
        var d = definition("c231").addSteps(startWorkloadStep()).addSteps(checkpointStep("cp")).addSteps(resumeStep("cp"))
                .addSteps(awaitSignalStep("go")).addSteps(awaitWorkloadStep()).build();
        String id = runIdOf(createRun("k1", d));
        awaitPublished(id);
        var arrival = signalOf(id).setCheckpointArrival(RemoteProto.CheckpointArrival.newBuilder().setName("cp").setAwaitResumeMillis(60_000));
        var first = principal.scenarios.signalRun(arrival.build());
        assertThat(first.getDisposition()).isEqualTo(admitted);
        assertThat(first.getRun().getResumedWorkloadCheckpointsList()).containsExactly("cp");
        assertThat(principal.scenarios.signalRun(arrival.build()).getDisposition()).as("a checkpoint arrival replayed").isEqualTo(replayed);
        var barrier = signalOf(id).setBarrier(RemoteProto.BarrierSignal.newBuilder().setName("go"));
        assertThat(principal.scenarios.signalRun(barrier.build()).getDisposition()).isEqualTo(admitted);
        var again = principal.scenarios.signalRun(barrier.build());
        assertThat(again.getDisposition()).as("a barrier is given once and for good").isEqualTo(replayed);
        assertThat(again.getRun().getSignalledBarriersList()).containsExactly("go");
        backend.last().request();
        var bare = signalOf(id).setBareCompletion(RemoteProto.BareCompletion.getDefaultInstance());
        assertThat(principal.scenarios.signalRun(bare.build()).getDisposition()).isEqualTo(admitted);
        assertThat(principal.scenarios.signalRun(bare.build()).getDisposition()).isEqualTo(replayed);
        var done = awaitTerminal(id);
        assertThat(RUNS.isRunPass(done)).isTrue();
        // After the run ended every one of them is still a replay that returns the run unchanged, so a lost response is always reconcilable.
        for (var late : List.of(arrival, barrier, bare)) {
            var response = principal.scenarios.signalRun(late.build());
            assertThat(response.getDisposition()).isEqualTo(replayed);
            assertThat(response.getRun()).isEqualTo(done);
        }

        // A legacy completion: the first report is admitted, the same one is a replay and a different one already exists.
        var reading = definition("c231b").clearAssertions()
                .addSteps(RemoteProto.ScenarioStep.newBuilder().setArm(RemoteProto.ArmStep.newBuilder().setRule(returnsError("r1"))))
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setFaultEffectiveness(RemoteProto.FaultEffectivenessAssertion.newBuilder().addRules("r1")))
                .addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build();
        String reported = runIdOf(createRun("k2", reading));
        awaitPublished(reported);
        backend.last().request();
        var legacy = signalOf(reported).setUntypedCompletion(RemoteProto.UntypedCompletion.newBuilder().setReport(report("a", 2)));
        assertThat(principal.scenarios.signalRun(legacy.build()).getDisposition()).isEqualTo(admitted);
        assertThat(principal.scenarios.signalRun(legacy.build()).getDisposition()).isEqualTo(replayed);
        awaitTerminal(reported);
        assertThat(refusedWith(() -> signalWith(reported, report("a", 3)))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_ALREADY_EXISTS);

        // An intervention receipt rides the arrival and a completion with typed receipts follows: both admitted once, both replays after.
        var request = actorRun("c231c", true);
        var slot = request.getActorBinding().getInterventions(0);
        String typed = runIdOf(principal.scenarios.createRun(request.build()));
        awaitPublished(typed);
        backend.last().request();
        var receipt = RemoteProto.InterventionReceipt.newBuilder().setBinding(slot).build();
        var withReceipt = signalOf(typed).addRequiredFeatures(ACTOR_REPORT_FEATURE).setCheckpointArrival(
                RemoteProto.CheckpointArrival.newBuilder().setName("cut").setReceipt(receipt).setAwaitResumeMillis(60_000));
        assertThat(principal.scenarios.signalRun(withReceipt.build()).getDisposition()).isEqualTo(admitted);
        assertThat(principal.scenarios.signalRun(withReceipt.build()).getDisposition()).isEqualTo(replayed);
        var completion = signalOf(typed).addRequiredFeatures(ACTOR_REPORT_FEATURE)
                .setActorCompletion(RemoteProto.ActorCompletion.newBuilder().setReport(clientReport(true)));
        assertThat(principal.scenarios.signalRun(completion.build()).getDisposition()).isEqualTo(admitted);
        assertThat(principal.scenarios.signalRun(completion.build()).getDisposition()).isEqualTo(replayed);
        assertThat(RUNS.isRunPass(awaitTerminal(typed))).isTrue();
    }

    @Test
    void c232_aSignalThatDoesNotAskForTheFeatureIsUnsupportedAndTheOldRpcsNoLongerExistSoAnOldShapedCallCanNeverBeReadAsAFinalSignal() {
        var d = definition("c232").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build();
        String id = runIdOf(createRun("k1", d));
        awaitPublished(id);
        var before = getRun(id);
        assertThat(refusedWith(() -> principal.scenarios.signalRun(RemoteProto.SignalRunRequest.newBuilder().setRunId(id)
                .setBareCompletion(RemoteProto.BareCompletion.getDefaultInstance()).build()))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(getRun(id)).as("refused before any change").isEqualTo(before);
        // The names of the two replaced calls are gone: a client built against the old schema is answered UNIMPLEMENTED, never a different
        // meaning for the same bytes (an empty old request meant "the workload has finished").
        for (var gone : List.of("SignalWorkload", "ValidateManagedRun")) {
            var method = io.grpc.MethodDescriptor.<com.google.protobuf.Empty, com.google.protobuf.Empty>newBuilder()
                    .setType(io.grpc.MethodDescriptor.MethodType.UNARY).setFullMethodName("kestrel.remote.v1.Scenarios/" + gone)
                    .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(com.google.protobuf.Empty.getDefaultInstance()))
                    .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(com.google.protobuf.Empty.getDefaultInstance())).build();
            var call = principal.scenarios.getChannel().newCall(method, principal.scenarios.getCallOptions());
            StatusRuntimeException unimplemented = org.junit.jupiter.api.Assertions.assertThrows(StatusRuntimeException.class,
                    () -> io.grpc.stub.ClientCalls.blockingUnaryCall(call, com.google.protobuf.Empty.getDefaultInstance()));
            assertThat(unimplemented.getStatus().getCode()).as(gone).isEqualTo(io.grpc.Status.Code.UNIMPLEMENTED);
        }
        assertThat(getRun(id)).as("and the run was never finished by an old-shaped call").isEqualTo(before);
        cancel(id);
    }

    @Test
    void c233_theLanesAreSeparateRpcsSoAHostWithoutTheManagedLaneRefusesItBeforeAnyRecordAndOneKeyIsNeverTwoRunsAcrossLanesAndAManagedRunTakesNoSignal() throws Exception {
        var typed = actorRun("c233", false).getDefinition();
        var managed = RemoteProto.CreateManagedRunRequest.newBuilder().setIdempotencyKey("lane-1").setDefinition(typed).addRequiredFeatures("scenario.workload-contract.v1").setTarget(target("scripted"))
                .setExecutor(refusingReference()).addAllRequiredFeatures(hostFeatures()).build();
        // No installed provider: refused UNSUPPORTED before any record exists, naming the lane's feature.
        StatusRuntimeException noLane = refusal(() -> principal.scenarios.createManagedRun(managed));
        assertThat(RemoteClient.kindOf(noLane)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(RemoteClient.detailOf(noLane).getMissingCapabilityIdsList()).contains("scenario.managed-execution.v1");
        startManaged();
        var created = principal.scenarios.createManagedRun(managed.toBuilder().addAllRequiredFeatures(List.of()).build());
        String runId = runIdOf(created);
        // The same key on the other lane is a conflict, never a second run; a replay on the same lane is the same operation.
        var external = RemoteProto.CreateRunRequest.newBuilder().setIdempotencyKey("lane-1").setDefinition(typed).addRequiredFeatures("scenario.workload-contract.v1").setTarget(target("scripted"))
                .addAllRequiredFeatures(hostFeatures()).setActorBinding(actorRun("c233", false).getActorBinding()).build();
        assertThat(refusedWith(() -> principal.scenarios.createRun(external))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
        assertThat(principal.scenarios.createManagedRun(managed)).isEqualTo(created);
        var other = principal.scenarios.createRun(external.toBuilder().setIdempotencyKey("lane-2").build());
        assertThat(refusedWith(() -> principal.scenarios.createManagedRun(managed.toBuilder().setIdempotencyKey("lane-2").build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
        assertThat(runIdOf(other)).isNotEqualTo(runId);
        // The managed run is executed by its provider: it accepts no signal and nothing about it changes.
        var ended = awaitTerminal(runId);
        assertThat(refusedWith(() -> signal(runId))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(getRun(runId)).isEqualTo(ended);
        cancel(runIdOf(other));
    }

    @Test
    void c234_everyMutationAfterALostResponseIsReconciledWithoutADuplicateEffectCreationsByTheirKeysAndSignalsByTheirDisposition() throws Exception {
        startManaged();
        var typed = actorRun("c234", false);
        var managed = RemoteProto.CreateManagedRunRequest.newBuilder().setIdempotencyKey("m-1").setDefinition(typed.getDefinition()).addRequiredFeatures("scenario.workload-contract.v1").setTarget(target("scripted"))
                .setExecutor(refusingReference()).addAllRequiredFeatures(hostFeatures()).build();
        var external = typed.addAllRequiredFeatures(hostFeatures()).build();
        // The first response of each creation is lost: the caller replays the same key and gets the recorded operation, one run.
        var firstExternal = principal.scenarios.createRun(external);
        var firstManaged = principal.scenarios.createManagedRun(managed);
        for (int attempt = 0; attempt < 2; attempt++) {
            assertThat(principal.scenarios.createRun(external)).isEqualTo(firstExternal);
            assertThat(principal.scenarios.createManagedRun(managed)).isEqualTo(firstManaged);
        }
        // Or it reads the creation back by its scope, which never creates, reruns or evicts.
        assertThat(getRunCreation(external.getIdempotencyKey())).isEqualTo(firstExternal);
        String id = runIdOf(firstExternal);
        awaitPublished(id);
        backend.last().request();
        // The signals of the external run: each is replayed after its response is lost, and each replay says so and changes nothing.
        var completion = signalOf(id).addRequiredFeatures(ACTOR_REPORT_FEATURE)
                .setActorCompletion(RemoteProto.ActorCompletion.newBuilder().setReport(clientReport(false)));
        assertThat(principal.scenarios.signalRun(completion.build()).getDisposition()).isEqualTo(RemoteProto.SignalDisposition.SIGNAL_DISPOSITION_ADMITTED);
        var done = awaitTerminal(id);
        for (int attempt = 0; attempt < 2; attempt++) {
            var replay = principal.scenarios.signalRun(completion.build());
            assertThat(replay.getDisposition()).isEqualTo(RemoteProto.SignalDisposition.SIGNAL_DISPOSITION_REPLAYED);
            assertThat(replay.getRun()).isEqualTo(done);
        }
        assertThat(backend.sessions).as("no run was started twice").hasSize(1);
        // A replay on the wrong lane is a conflict, never a second effect.
        assertThat(refusedWith(() -> principal.scenarios.createManagedRun(managed.toBuilder().setIdempotencyKey(external.getIdempotencyKey()).build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
    }

    @Test
    void c235_identicalSignalsSentTogetherAdmitExactlyOneAndEveryOtherIsAReplayWithNoDuplicatedEffect() throws Exception {
        backend.faultsAdvertised = true;
        var d = definition("c235").addSteps(startWorkloadStep()).addSteps(checkpointStep("cp")).addSteps(resumeStep("cp"))
                .addSteps(awaitSignalStep("go")).addSteps(awaitWorkloadStep()).build();
        String id = runIdOf(createRun("k1", d));
        awaitPublished(id);
        backend.last().request();
        var signals = List.of(
                signalOf(id).setCheckpointArrival(RemoteProto.CheckpointArrival.newBuilder().setName("cp")).build(),
                signalOf(id).setBarrier(RemoteProto.BarrierSignal.newBuilder().setName("go")).build(),
                signalOf(id).setBareCompletion(RemoteProto.BareCompletion.getDefaultInstance()).build());
        for (var signal : signals) {
            int callers = 8;
            var start = new java.util.concurrent.CountDownLatch(1);
            var results = new java.util.concurrent.ConcurrentLinkedQueue<RemoteProto.SignalDisposition>();
            var pool = Executors.newFixedThreadPool(callers);
            try {
                var futures = new ArrayList<java.util.concurrent.Future<?>>();
                for (int i = 0; i < callers; i++) futures.add(pool.submit(() -> {
                    start.await();
                    results.add(principal.scenarios.signalRun(signal).getDisposition());
                    return null;
                }));
                start.countDown(); // every caller is released together, on this explicit state and not after a pause
                for (var future : futures) future.get(60, TimeUnit.SECONDS);
            } finally { pool.shutdownNow(); }
            assertThat(results).as(signal.getSignalCase().name()).hasSize(callers);
            assertThat(results.stream().filter(r -> r == RemoteProto.SignalDisposition.SIGNAL_DISPOSITION_ADMITTED).count())
                    .as("exactly one caller changed the run: " + results).isEqualTo(1);
            assertThat(results.stream().filter(r -> r == RemoteProto.SignalDisposition.SIGNAL_DISPOSITION_REPLAYED).count()).isEqualTo(callers - 1);
            if (signal.getSignalCase() == RemoteProto.SignalRunRequest.SignalCase.CHECKPOINT_ARRIVAL)
                awaitRun(id, r -> r.getResumedWorkloadCheckpointsList().contains("cp")); // the engine's own grant, before the completion
        }
        assertThat(RUNS.isRunPass(awaitTerminal(id))).isTrue();
        var events = streamAll(id, null);
        assertThat(events.stream().filter(RemoteProto.RunEvent::hasBarrierSignalled)).as("one barrier event: no duplicated effect").hasSize(1);
        assertThat(events.stream().filter(RemoteProto.RunEvent::hasCompletionAccepted)).hasSize(1);
        assertThat(events.stream().filter(e -> e.hasWorkloadCheckpointChanged() && !e.getWorkloadCheckpointChanged().getResumed())).hasSize(1);
    }

    // ---- C236 .. C239: the portable model revision (#525, S5; features scenario.workload-contract.v1 and scenario.action-ids.v1) ----

    private static RemoteProto.ActionRef idRef(String id) { return RemoteProto.ActionRef.newBuilder().setId(id).build(); }

    /** The two-action plan of {@code actorRun} (open, close) with its actions given the ids {@code open} and {@code close}. */
    private static RemoteProto.ScenarioDefinition namedPlan(RemoteProto.ScenarioDefinition legacy, String open, String close) {
        var d = legacy.toBuilder();
        var plan = d.getWorkloadBuilder().getActorPlanBuilder();
        plan.getActionsBuilder(0).setId(open);
        plan.getActionsBuilder(1).setId(close);
        return d.build();
    }

    private RemoteProto.ValidateScenarioResponse validate(RemoteProto.ScenarioDefinition d, java.util.Collection<String> features) {
        return principal.scenarios.validateScenario(RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(d).addAllRequiredFeatures(features).build());
    }

    @Test
    void c236_aPlanStatesTheIdOfEveryActionAndEveryOtherEncodingIsRefused() {
        var request = actorRun("c236", false);
        var features = request.getRequiredFeaturesList();
        var frozen = request.getDefinition();
        var named = namedPlan(frozen, "open-writer", "close-writer");

        // a plan of frozen ids (the catalogue's) and a plan of names are each valid, are two definitions with two digests, and each digest is stable
        var frozenDigest = validate(frozen, features).getDefinitionDigest();
        var namedDigest = validate(named, features).getDefinitionDigest();
        assertThat(frozenDigest).isNotEqualTo(namedDigest);
        assertThat(validate(named, features).getDefinitionDigest()).as("the digest of one encoding is stable").isEqualTo(namedDigest);

        // every other encoding is refused as invalid: an action with no identity, an id that is no name and an id used twice
        var withoutId = namedPlan(frozen, "open-writer", "close-writer").toBuilder();
        withoutId.getWorkloadBuilder().getActorPlanBuilder().getActionsBuilder(1).clearId();
        var notAName = namedPlan(frozen, "Open Writer", "close-writer");
        var duplicate = namedPlan(frozen, "same", "same");
        int n = 0;
        for (var refused : List.of(withoutId.build(), notAName, duplicate)) {
            var definition = refused;
            assertThat(refusedWith(() -> validate(definition, features))).as("validating " + definition.getWorkload().getActorPlan())
                    .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
            var key = "c236-" + n++;
            assertThat(refusedWith(() -> principal.scenarios.createRun(request.clone().setDefinition(definition).setIdempotencyKey(key).build())))
                    .as("creating " + key).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        }
        assertThat(backend.sessions).as("a refused definition provisions nothing").isEmpty();
    }

    @Test
    void c237_aDefinitionStatesItsWorkloadAsOneUnionAnAbsentOneIsNeverNoWorkloadAndAClientThatDoesNotListTheFeaturesIsRefused() {
        var typed = actorRun("c237", false);
        var features = typed.getRequiredFeaturesList();
        var untyped = definition("c237-untyped").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build();
        var none = definition("c237-none").clearSteps().setWorkload(RemoteProto.WorkloadContract.newBuilder().setNone(com.google.protobuf.Empty.getDefaultInstance())).build();

        for (var accepted : List.of(typed.getDefinition(), untyped, none)) validate(accepted, features);
        assertThat(validate(none, features).getRequiredFeatureIdsList()).contains("scenario.workload-contract.v1").doesNotContain("scenario.action-ids.v1");
        assertThat(validate(typed.getDefinition(), features).getRequiredFeatureIdsList()).contains("scenario.workload-contract.v1", "scenario.action-ids.v1");
        // unset is invalid, never "no workload": a client that forgot the field is not read as declaring none
        assertThat(refusedWith(() -> validate(untyped.toBuilder().clearWorkload().build(), features))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> validate(typed.getDefinition().toBuilder().setWorkload(RemoteProto.WorkloadContract.getDefaultInstance()).build(), features)))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        // the host derives both features from the definition, so a request that does not list them is refused before any change
        var withoutContract = features.stream().filter(x -> !x.equals("scenario.workload-contract.v1")).toList();
        var refused = refusal(() -> validate(untyped, withoutContract));
        assertThat(RemoteClient.detailOf(refused).getMissingCapabilityIdsList()).containsExactly("scenario.workload-contract.v1");
        var withoutIds = features.stream().filter(x -> !x.equals("scenario.action-ids.v1")).toList();
        assertThat(RemoteClient.detailOf(refusal(() -> validate(typed.getDefinition(), withoutIds))).getMissingCapabilityIdsList()).containsExactly("scenario.action-ids.v1");
        assertThat(refusedWith(() -> principal.scenarios.createRun(typed.clone().clearRequiredFeatures().addAllRequiredFeatures(withoutIds).build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(backend.sessions).isEmpty();
    }

    @Test
    void c238_receiptsAndCompletionAreKeyedByTheActionIdsOfThePlanAndAnyOtherIdIsRefused() {
        // a plan of names: its completion lists its ids, in plan order; the frozen ids of another plan, other ids, a wrong order or a short list are invalid
        var request = actorRun("c238", false);
        var named = request.setDefinition(namedPlan(request.getDefinition(), "open-writer", "close-writer"));
        String id = runIdOf(principal.scenarios.createRun(named.build()));
        awaitPublished(id);
        backend.last().request();
        var writer = RemoteProto.ActorObservation.newBuilder().setActor("writer");
        java.util.function.Function<List<RemoteProto.ActionRef>, RemoteProto.ActorCompletionReport> report = refs ->
                RemoteProto.ActorCompletionReport.newBuilder().addAllCompleted(refs).addActors(writer).build();
        var frozen = List.of(RemoteProto.ActionRef.newBuilder().setId("#1").build(), RemoteProto.ActionRef.newBuilder().setId("#2").build());
        var refusedReports = List.of(report.apply(frozen), report.apply(List.of(idRef("open-writer"), idRef("flush"))),
                report.apply(List.of(idRef("close-writer"), idRef("open-writer"))), report.apply(List.of(idRef("open-writer"))),
                report.apply(List.of(idRef("open-writer"), RemoteProto.ActionRef.getDefaultInstance())));
        for (var refused : refusedReports)
            assertThat(refusedWith(() -> reportActorCompletion(id, refused))).as(refused.toString()).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        var accepted = report.apply(List.of(idRef("open-writer"), idRef("close-writer")));
        reportActorCompletion(id, accepted);
        var done = awaitTerminal(id);
        assertThat(RUNS.isRunPass(done)).as(done.toString()).isTrue();
        assertThat(done.getActorReport()).as("the completion is retained as it was accepted").isEqualTo(accepted);

        // a plan of frozen ids takes its frozen ids, and refuses names
        String old = runIdOf(principal.scenarios.createRun(actorRun("c238-legacy", false).build()));
        awaitPublished(old);
        backend.last().request();
        assertThat(refusedWith(() -> reportActorCompletion(old, accepted))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        reportActorCompletion(old, report.apply(frozen));
        assertThat(RUNS.isRunPass(awaitTerminal(old))).isTrue();
    }

    @Test
    void c239_aCatalogueRevisionKeepsTheDigestItsBaselineRecordsAndStatesItsActionsByFrozenIds() throws Exception {
        var baseline = new java.util.HashMap<String, String>();
        try (var in = HostContractTest.class.getResourceAsStream("/golden/definition-digests.golden")) {
            for (String line : new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8).split("\n")) {
                if (line.isBlank() || line.startsWith("#")) continue;
                int cut = line.lastIndexOf(' ');
                baseline.put(line.substring(0, cut), line.substring(cut + 1).trim());
            }
        }
        var features = principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList();
        for (var recipe : List.of(java.util.Map.entry("produce.held-head-pipeline", "7"), java.util.Map.entry("transaction.end-commit-response-loss", "6"),
                java.util.Map.entry("consumer.cooperative-member-churn", "4"))) {
            var entry = principal.catalogue.instantiateScenario(RemoteProto.InstantiateScenarioRequest.newBuilder().addRequiredFeatures("scenario.workload-contract.v1")
                    .setId(recipe.getKey()).setRevision(recipe.getValue()).addAllRequiredFeatures(features).build());
            var golden = baseline.get("catalogue " + recipe.getKey() + " " + recipe.getValue());
            assertThat(golden).as("the baseline records " + recipe).isNotNull();
            assertThat(entry.getDefinitionDigest()).as(recipe + " digest").endsWith(golden);
            assertThat(validate(entry.getDefinition(), features).getDefinitionDigest()).as(recipe + " validated digest").endsWith(golden);
            var plan = entry.getDefinition().getWorkload().getActorPlan();
            assertThat(plan.getActionsList()).as(recipe + " states each action by its frozen id").extracting(RemoteProto.ActorAction::getId)
                    .containsExactlyElementsOf(java.util.stream.IntStream.rangeClosed(1, plan.getActionsCount()).mapToObj(i -> "#" + i).toList());
        }
    }

    // ---- C240 .. C243: composition (#525, S6; features scenario.insertion-slots.v2 and scenario.derivation.v1) ----------------------

    private static final String NOT_NEUTRAL = "cannot be established as experiment-neutral for this definition; use a derived definition";

    private static RemoteProto.InterferenceFootprint footprint(boolean time, boolean connection, int... apiKeys) {
        var f = RemoteProto.InterferenceFootprint.newBuilder().setConsumesTime(time).setOpensConnection(connection);
        for (int key : apiKeys) f.addApiKeys(key);
        return f.addTopics("t").build();
    }

    private static RemoteProto.InsertionSlot slotBefore(int ordinal, RemoteProto.InterferenceFootprint covers) {
        return RemoteProto.InsertionSlot.newBuilder().setId("before-" + ordinal).setFixture("neutrality/contract-row").setCovers(covers)
                .setAction(RemoteProto.ActionSlotAnchor.newBuilder().setPosition(RemoteProto.InsertionPosition.INSERTION_POSITION_BEFORE)
                        .setAction(RemoteProto.ActionRef.newBuilder().setId("#" + (ordinal)))).build();
    }

    /** The two-action plan of {@code actorRun} (open, close) as its author may revise it: a slot before the close. */
    private static RemoteProto.ScenarioDefinition slotted(RemoteProto.InterferenceFootprint covers) {
        return actorRun("slotted", false).getDefinition().toBuilder().addInsertionSlots(slotBefore(2, covers)).build();
    }

    private static RemoteProto.SlotInsertion insertBeforeClose(String id, RemoteProto.ActorAction.Builder action) {
        return RemoteProto.SlotInsertion.newBuilder().setSlot("before-2").addActions(action.setId(id)).build();
    }

    private static RemoteProto.ActionInsertion actionInsertBeforeClose(String id, RemoteProto.ActorAction.Builder action) {
        return RemoteProto.ActionInsertion.newBuilder().setAnchor(idRef("#2")).setPosition(RemoteProto.InsertionPosition.INSERTION_POSITION_BEFORE)
                .addActions(action.setId(id)).build();
    }

    /**
     * Lets {@code millis} of the host's real clock pass. The host measures the elapsed-time obligations of a plan on its own clock (algebra F7,
     * slice S16) and no test controls a real host's clock, so a test whose subject is not time, but whose plan declares an interval, waits it out
     * from the point at which it saw the workload activated: the intrinsic real-time behaviour under test, never a guess about another thread.
     */
    private static void outwait(long millis) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
        long left;
        while ((left = deadline - System.nanoTime()) > 0) java.util.concurrent.locks.LockSupport.parkNanos(left);
    }

    private static RemoteProto.ActorAction.Builder waitFor(int millis) {
        return RemoteProto.ActorAction.newBuilder().setWaitInterval(RemoteProto.ActorWaitInterval.newBuilder().setDurationMillis(millis));
    }

    private static RemoteProto.ActorAction.Builder readback() {
        return RemoteProto.ActorAction.newBuilder().setReadback(RemoteProto.CatalogueReadback.newBuilder()
                .setIsolation(RemoteProto.ReadIsolation.READ_ISOLATION_READ_UNCOMMITTED)
                .addExtent(RemoteProto.ReadExtent.newBuilder().setPartition(0).setRecords(1)));
    }

    /** Every feature the host supports: a composition lists what its base needs, and these tests are not about that. */
    private List<String> composeFeatures() {
        return principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList();
    }

    private RemoteProto.ComposeScenarioResponse extend(RemoteProto.ScenarioDefinition base, RemoteProto.SlotInsertion... insertions) {
        return principal.scenarios.composeScenario(RemoteProto.ComposeScenarioRequest.newBuilder().setBase(base).addAllRequiredFeatures(composeFeatures())
                .setExtension(RemoteProto.ScenarioExtension.newBuilder().setName("extended").addAllSlotInsertions(List.of(insertions))).build());
    }

    @Test
    void c240_anInsertionIsAcceptedOnlyWhereTheBaseDeclaresASlotThatCoversItsFootprintAndAReadOnlyReadWithoutOneIsRefused() {
        var covering = slotted(footprint(true, false));
        var composed = extend(covering, insertBeforeClose("settle", waitFor(50)));
        assertThat(composed.getDefinition().getWorkload().getActorPlan().getActionsList().stream().map(RemoteProto.ActorAction::getId).toList())
                .as("the inserted action is named and the base's keep their frozen ids: the id form").containsExactly("#1", "settle", "#2");
        assertThat(composed.getDefinition().getLineage().getKind()).isEqualTo(RemoteProto.LineageKind.LINEAGE_KIND_EXTENSION);

        // READ_ONLY is not enough: a read is refused without a slot, whatever it reads, and says to derive
        var noSlot = actorRun("c240", false).getDefinition();
        var refused = refusal(() -> extend(noSlot, insertBeforeClose("visible", readback())));
        assertThat(RemoteClient.detailOf(refused).getKind()).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refused.getStatus().getDescription() + " " + io.grpc.protobuf.StatusProto.fromThrowable(refused).getDetailsList()).contains("slot 'before-2' " + NOT_NEUTRAL);
        // each kind of interference is a dimension the slot must state
        for (var narrow : List.of(footprint(false, false), footprint(true, true, 3))) {
            assertThat(refusedWith(() -> extend(slotted(footprint(false, false)), insertBeforeClose("settle", waitFor(50))))).as("time").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
            var read = slotted(narrow);
            assertThat(refusedWith(() -> extend(read, insertBeforeClose("visible", readback())))).as("a read under " + narrow).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        }
        // an effectful action is never inserted by an extension, whatever slot is declared
        var produce = RemoteProto.ActorAction.newBuilder().setProduce(RemoteProto.ActorProduce.newBuilder().setActor("writer").setTimeoutMillis(1000)
                .addRecords(RemoteProto.ActorRecordInput.newBuilder().setValue("x").setPartition(RemoteProto.WorkloadPartition.newBuilder().setFixed(0))));
        assertThat(refusedWith(() -> extend(covering, insertBeforeClose("extra-write", produce)))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        // a step is held to the same rule: a witness needs a slot at its pause, and a product intervention is never neutral
        var paused = actorRun("c240-steps", true).getDefinition();
        var witness = studio.goodlabs.kafka.kestrel.domain.scenario.Step.Witness.of("w", new studio.goodlabs.kafka.kestrel.domain.state.StateQuery.PartitionOffsets(
                java.util.Set.of(new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition("t", 0))), studio.goodlabs.kafka.kestrel.domain.scenario.Step.WitnessTiming.WHEN_REACHED).step();
        java.util.function.Function<RemoteProto.CheckpointExtension.Builder, RemoteProto.ComposeScenarioRequest> at = checkpoint ->
                RemoteProto.ComposeScenarioRequest.newBuilder().setBase(paused).addAllRequiredFeatures(composeFeatures())
                        .setExtension(RemoteProto.ScenarioExtension.newBuilder().setName("extended").addCheckpoints(checkpoint)).build();
        var stepRefusal = refusal(() -> principal.scenarios.composeScenario(at.apply(RemoteProto.CheckpointExtension.newBuilder().setCheckpoint("cut")
                .addBeforeResume(studio.goodlabs.kafka.kestrel.definition.internal.DefinitionEncoder.step((studio.goodlabs.kafka.kestrel.domain.scenario.Step) witness)))));
        assertThat(RemoteClient.detailOf(stepRefusal).getKind()).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> principal.scenarios.composeScenario(at.apply(RemoteProto.CheckpointExtension.newBuilder().setCheckpoint("cut").setDeclareIntervention(true)))))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(backend.sessions).as("composition provisions nothing").isEmpty();
    }

    @Test
    void c241_aCompositionStatesExactlyOneKindListsTheFeaturesItNeedsAndADerivedDefinitionRecordsItsLineageAndInheritsNothing() {
        var base = slotted(footprint(true, false));
        var derive = RemoteProto.DeriveScenario.newBuilder().setName("derived").setRestateAllAssertions(true)
                .addActions(actionInsertBeforeClose("extra-write", RemoteProto.ActorAction.newBuilder().setProduce(RemoteProto.ActorProduce.newBuilder().setActor("writer")
                        .setTimeoutMillis(1000).addRecords(RemoteProto.ActorRecordInput.newBuilder().setValue("x").setPartition(RemoteProto.WorkloadPartition.newBuilder().setFixed(0)))))).build();
        var request = RemoteProto.ComposeScenarioRequest.newBuilder().setBase(base).addAllRequiredFeatures(composeFeatures()).setDerive(derive).build();
        var derived = principal.scenarios.composeScenario(request);
        assertThat(derived.getDefinition().getLineage().getKind()).isEqualTo(RemoteProto.LineageKind.LINEAGE_KIND_DERIVATION);
        assertThat(derived.getDefinition().getLineage().getBaseDigest()).isEqualTo(derived.getBaseDefinitionDigest());
        assertThat(derived.getInspection().getDefinitionDigest()).isNotEqualTo(derived.getBaseDefinitionDigest());
        assertThat(derived.getDefinition().getInsertionSlotsCount()).as("a slot is not inherited").isZero();
        assertThat(derived.getDefinition().getRevision()).isEmpty();
        assertThat(derived.getInspection().getRequiredFeatureIdsList()).contains("scenario.derivation.v1", "scenario.action-ids.v1");

        // exactly one kind, and a host never reads a request for less than it states
        assertThat(refusedWith(() -> principal.scenarios.composeScenario(request.toBuilder().clearDerive().build()))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> principal.scenarios.composeScenario(request.toBuilder().setExtension(RemoteProto.ScenarioExtension.newBuilder().setName("x")).build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        var withoutDerivation = request.toBuilder().clearRequiredFeatures().addAllRequiredFeatures(composeFeatures().stream().filter(f -> !f.equals("scenario.derivation.v1")).toList()).build();
        assertThat(RemoteClient.detailOf(refusal(() -> principal.scenarios.composeScenario(withoutDerivation))).getMissingCapabilityIdsList()).containsExactly("scenario.derivation.v1");
        var withoutSlots = request.toBuilder().clearRequiredFeatures().addAllRequiredFeatures(composeFeatures().stream().filter(f -> !f.equals("scenario.insertion-slots.v2")).toList()).build();
        assertThat(refusedWith(() -> principal.scenarios.composeScenario(withoutSlots))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        var extension = RemoteProto.ComposeScenarioRequest.newBuilder().setBase(base).addAllRequiredFeatures(composeFeatures())
                .setExtension(RemoteProto.ScenarioExtension.newBuilder().setName("extended").addSlotInsertions(insertBeforeClose("settle", waitFor(50)))).build();
        var withoutSlotsForActions = extension.toBuilder().clearRequiredFeatures().addAllRequiredFeatures(composeFeatures().stream().filter(f -> !f.equals("scenario.insertion-slots.v2")).toList()).build();
        assertThat(refusedWith(() -> principal.scenarios.composeScenario(withoutSlotsForActions))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        // the definition itself needs the features: slots and a lineage change its digest and cannot be submitted to a host without them
        var without = composeFeatures().stream().filter(f -> !f.equals("scenario.insertion-slots.v2")).toList();
        assertThat(RemoteClient.detailOf(refusal(() -> validate(base, without))).getMissingCapabilityIds(0)).isEqualTo("scenario.insertion-slots.v2");
        assertThat(validate(base, composeFeatures()).getDefinitionDigest()).isNotEqualTo(validate(actorRun("slotted", false).getDefinition(), composeFeatures()).getDefinitionDigest());
        assertThat(backend.sessions).isEmpty();
    }

    @Test
    void c242_aPlanOfFrozenIdsWithAnInsertedNamedActionIsOneCanonicalDefinitionWithAStableDigestAndItsSlotsFollowThePlan() {
        var base = slotted(footprint(true, false));
        var first = extend(base, insertBeforeClose("settle", waitFor(50)));
        var again = extend(base, insertBeforeClose("settle", waitFor(50)));
        assertThat(first.getDefinition()).isEqualTo(again.getDefinition());
        assertThat(first.getInspection().getDefinitionDigest()).isEqualTo(again.getInspection().getDefinitionDigest());
        // the composite validates to the digest the composition reported, and its slot still names the id it was anchored at
        assertThat(validate(first.getDefinition(), composeFeatures()).getDefinitionDigest()).isEqualTo(first.getInspection().getDefinitionDigest());
        assertThat(first.getDefinition().getInsertionSlots(0).getAction().getAction().getId()).isEqualTo("#2");
        // a composite can be extended again where its slot still allows, and each lineage names the definition before it
        var second = extend(first.getDefinition(), insertBeforeClose("settle-more", waitFor(20)));
        assertThat(second.getDefinition().getLineage().getBaseDigest()).isEqualTo(first.getInspection().getDefinitionDigest());
        assertThat(second.getDefinition().getWorkload().getActorPlan().getActionsList().stream().map(RemoteProto.ActorAction::getId).toList())
                .containsExactly("#1", "settle", "settle-more", "#2");
    }

    @Test
    void c243_aSlotIsADeclarationThatMustNotContradictTheDefinitionItIsPartOf() {
        var plain = actorRun("c243", false).getDefinition();
        var good = slotBefore(2, footprint(true, false));
        validate(plain.toBuilder().addInsertionSlots(good).build(), composeFeatures());
        // an anchor that is no action, a slot declared twice, a fixture that names nothing, and a lineage that states no kind
        var missing = slotBefore(9, footprint(true, false));
        var unnamed = good.toBuilder().setFixture("").build();
        var noId = good.toBuilder().setId("").build();
        var noAnchor = RemoteProto.InsertionSlot.newBuilder().setId("no-anchor").setFixture("neutrality/x").setCovers(footprint(true, false)).build();
        var noPosition = good.toBuilder().setAction(good.getAction().toBuilder().setPosition(RemoteProto.InsertionPosition.INSERTION_POSITION_UNSPECIFIED)).build();
        for (var bad : List.of(plain.toBuilder().addInsertionSlots(missing).build(), plain.toBuilder().addInsertionSlots(good).addInsertionSlots(good).build(),
                plain.toBuilder().addInsertionSlots(unnamed).build(), plain.toBuilder().addInsertionSlots(noId).build(), plain.toBuilder().addInsertionSlots(noAnchor).build(), plain.toBuilder().addInsertionSlots(noPosition).build(),
                plain.toBuilder().setLineage(RemoteProto.DefinitionLineage.newBuilder().setBaseDigest("sha-256:" + "a".repeat(64))).build(),
                plain.toBuilder().setLineage(RemoteProto.DefinitionLineage.newBuilder().setKind(RemoteProto.LineageKind.LINEAGE_KIND_EXTENSION).setBaseDigest("not a digest")).build()))
            assertThat(refusedWith(() -> validate(bad, composeFeatures()))).as(bad.getInsertionSlotsList() + " " + bad.getLineage()).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        // a slot over what a fault selector of the definition matches could never keep the execution contract
        var faulted = plain.toBuilder().addInsertionSlots(slotBefore(2, footprint(false, false, 0)))
                .addSteps(0, RemoteProto.ScenarioStep.newBuilder().setArm(RemoteProto.ArmStep.newBuilder().setRule(returnsError("r")))).build();
        assertThat(refusedWith(() -> validate(faulted, composeFeatures()))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(backend.sessions).isEmpty();
    }

    // ---- C300 .. C302: named catalogue extension points and extra topics of a derivation (#525, S23b) ---------------------------------

    private RemoteProto.CatalogueScenario lostResponse() {
        return principal.catalogue.instantiateScenario(RemoteProto.InstantiateScenarioRequest.newBuilder().addRequiredFeatures("scenario.workload-contract.v1")
                .setId("produce.before-apply-disconnect-idempotent").setRevision("5").putArguments("topic", "orders").addAllRequiredFeatures(composeFeatures()).build());
    }

    private static RemoteProto.SlotInsertion slotInsert(String slot, RemoteProto.ActorAction.Builder action) {
        return RemoteProto.SlotInsertion.newBuilder().setSlot(slot).addActions(action).build();
    }

    @Test
    void c300_aCatalogueRevisionListsTheNamedSlotsItsAuthorOffersAndAnExtensionAtOneComposesTheSameDefinitionAsJava() {
        var listed = principal.catalogue.listScenarioDescriptors(RemoteProto.ListScenarioDescriptorsRequest.newBuilder().addRequiredFeatures("scenario.workload-contract.v1")
                .addRequiredFeatures("scenario.catalogue.descriptors.v1").build());
        var declared = listed.getDescriptorsList().stream().filter(d -> d.getId().equals("produce.before-apply-disconnect-idempotent") && d.getRevision().equals("5"))
                .flatMap(d -> d.getSlotsList().stream()).toList();
        assertThat(declared).extracting(RemoteProto.CatalogueSlotDescriptor::getId).containsExactly("after-retry", "before-close");
        assertThat(declared).allSatisfy(slot -> assertThat(slot.getFixture()).startsWith("neutrality/"));
        var base = lostResponse();
        assertThat(base.getDefinition().getInsertionSlotsList()).extracting(RemoteProto.InsertionSlot::getId).containsExactly("after-retry", "before-close");

        var read = RemoteProto.ActorAction.newBuilder().setId("diagnostic-read").setReadback(RemoteProto.CatalogueReadback.newBuilder()
                .setIsolation(RemoteProto.ReadIsolation.READ_ISOLATION_READ_UNCOMMITTED).addExtent(RemoteProto.ReadExtent.newBuilder().setPartition(0).setRecords(2)));
        var expectedRecords = List.of(new studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue.ExpectedRecord(0, 0, null, "before"),
                new studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue.ExpectedRecord(0, 1, null, "retried"));
        var statementPlan = new studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder();
        statementPlan.operation("diagnostic-read", new studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Readback(studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.ReadExtent.of(expectedRecords)))
                .expecting(studio.goodlabs.kafka.kestrel.domain.scenario.Expect.readback(studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED, expectedRecords));
        var statement = statementPlan.assertions("orders").reads().orElseThrow();
        var composed = principal.scenarios.composeScenario(RemoteProto.ComposeScenarioRequest.newBuilder().setBase(base.getDefinition()).addAllRequiredFeatures(composeFeatures())
                .setExtension(RemoteProto.ScenarioExtension.newBuilder().setName("with-diagnostic-read").addSlotInsertions(slotInsert("after-retry", read))
                        .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setActorRead(studio.goodlabs.kafka.kestrel.definition.internal.AssertionWireCodec.actorReadAssertion(statement))))
                .build());
        assertThat(composed.getDefinition().getWorkload().getActorPlan().getActionsList().stream().map(RemoteProto.ActorAction::getId).toList())
                .as("the read sits where the slot says and the recipe's actions keep their frozen ids").containsExactly("#1", "#2", "#3", "#4", "diagnostic-read", "#5", "#6", "#7");
        assertThat(composed.getDefinition().getLineage().getKind()).isEqualTo(RemoteProto.LineageKind.LINEAGE_KIND_EXTENSION);
        assertThat(composed.getBaseDefinitionDigest()).isEqualTo(base.getDefinitionDigest());
        var entry = studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue.instantiate("produce.before-apply-disconnect-idempotent", "5", java.util.Map.of("topic", "orders"));
        var java = studio.goodlabs.kafka.kestrel.application.service.ScenarioComposition.extend(entry.definition(),
                studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioExtension.named("with-diagnostic-read").at("after-retry",
                        new studio.goodlabs.kafka.kestrel.domain.scenario.PlannedAction(studio.goodlabs.kafka.kestrel.domain.identity.ActionId.named("diagnostic-read"),
                                new studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Readback(List.of(new studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.ReadExtent(0, 2)))))
                        .assertThat(statement).build(), studio.goodlabs.kafka.kestrel.definition.DefinitionDigest.of(entry).orElseThrow());
        assertThat(composed.getDefinition()).as("one canonical definition, whoever composed it")
                .isEqualTo(studio.goodlabs.kafka.kestrel.definition.internal.DefinitionEncoder.authored(java));
        assertThat(backend.sessions).isEmpty();
    }

    @Test
    void c301_anInsertionAtASlotTheDefinitionDoesNotDeclareOrWhoseFootprintDoesNotCoverItIsRefusedAsNotExperimentNeutralAndNamesTheSlotsItDeclares() {
        var base = lostResponse().getDefinition();
        var read = waitFor(50).setId("diagnostic-wait");
        var undeclared = refusal(() -> principal.scenarios.composeScenario(RemoteProto.ComposeScenarioRequest.newBuilder().setBase(base).addAllRequiredFeatures(composeFeatures())
                .setExtension(RemoteProto.ScenarioExtension.newBuilder().setName("x").addSlotInsertions(slotInsert("before-retry", read))).build()));
        assertThat(undeclared.getStatus().getDescription() + " " + io.grpc.protobuf.StatusProto.fromThrowable(undeclared).getDetailsList())
                .contains("slot 'before-retry' " + NOT_NEUTRAL).contains("after-retry").contains("before-close");
        assertThat(refusedWith(() -> principal.scenarios.composeScenario(RemoteProto.ComposeScenarioRequest.newBuilder().setBase(base).addAllRequiredFeatures(composeFeatures())
                .setExtension(RemoteProto.ScenarioExtension.newBuilder().setName("x").addSlotInsertions(slotInsert("after-retry", waitFor(50).setId("settle")))).build())))
                .as("time is not covered by a reader slot").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> principal.scenarios.composeScenario(RemoteProto.ComposeScenarioRequest.newBuilder().setBase(base).addAllRequiredFeatures(composeFeatures())
                .setExtension(RemoteProto.ScenarioExtension.newBuilder().setName("x").addSlotInsertions(slotInsert("after-retry", waitFor(10).setId("one")))
                        .addSlotInsertions(slotInsert("after-retry", waitFor(10).setId("two")))).build())))
                .as("two insertions at one slot have an ambiguous order").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(backend.sessions).isEmpty();
    }

    @Test
    void c302_aDerivationDeclaresExtraClusterTopicsOnlyWhenTheRequestListsItsFeatureAndNeverRedefinesOneAndAnExtensionKeepsTheCluster() {
        var base = lostResponse().getDefinition();
        var derive = RemoteProto.DeriveScenario.newBuilder().setName("with-audit-topic").setRestateAllAssertions(true)
                .addExtraTopics(RemoteProto.TopicSpec.newBuilder().setName("audit").setPartitions(3));
        var derived = principal.scenarios.composeScenario(RemoteProto.ComposeScenarioRequest.newBuilder().setBase(base).addAllRequiredFeatures(composeFeatures()).setDerive(derive).build());
        assertThat(derived.getDefinition().getCluster().getTopicsList()).extracting(RemoteProto.TopicSpec::getName).containsExactly("orders", "audit");
        assertThat(derived.getDefinition().getLineage().getKind()).isEqualTo(RemoteProto.LineageKind.LINEAGE_KIND_DERIVATION);
        assertThat(derived.getInspection().getDefinitionDigest()).as("the topology is part of identity").isNotEqualTo(derived.getBaseDefinitionDigest());
        var without = composeFeatures().stream().filter(f -> !f.equals("scenario.derivation-topics.v1")).toList();
        assertThat(refusedWith(() -> principal.scenarios.composeScenario(RemoteProto.ComposeScenarioRequest.newBuilder().setBase(base).addAllRequiredFeatures(without).setDerive(derive).build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        for (var clash : List.of("orders", "audit")) {
            var redefining = RemoteProto.DeriveScenario.newBuilder().setName("clash").setRestateAllAssertions(true)
                    .addExtraTopics(RemoteProto.TopicSpec.newBuilder().setName("audit").setPartitions(1)).addExtraTopics(RemoteProto.TopicSpec.newBuilder().setName(clash).setPartitions(1));
            assertThat(refusedWith(() -> principal.scenarios.composeScenario(RemoteProto.ComposeScenarioRequest.newBuilder().setBase(base).addAllRequiredFeatures(composeFeatures())
                    .setDerive(redefining).build()))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        }
        var extended = principal.scenarios.composeScenario(RemoteProto.ComposeScenarioRequest.newBuilder().setBase(base).addAllRequiredFeatures(composeFeatures())
                .setExtension(RemoteProto.ScenarioExtension.newBuilder().setName("same-cluster")).build());
        assertThat(extended.getDefinition().getCluster()).isEqualTo(base.getCluster());
        assertThat(backend.sessions).isEmpty();
    }

    // ---- C244 .. C250: the remote operation binding (#525, S7b; feature scenario.binding-session.v1) --------------------------------

    private static final String BINDING_FEATURE = "scenario.binding-session.v1";

    private static RemoteProto.ActorAction.Builder boundAction(String id) { return RemoteProto.ActorAction.newBuilder().setId(id); }

    private static RemoteProto.ActorRef writer() { return RemoteProto.ActorRef.newBuilder().setActor("writer").build(); }

    /** The plan a consumer's registered operations perform: open, a produce, [the pause the product acts at,] a readback and close, every action named. */
    private static RemoteProto.ScenarioDefinition boundDefinition(String name, boolean intervene) {
        var actor = RemoteProto.WorkloadActor.newBuilder().setId("writer").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_PRODUCER).setMaxInflight(1);
        var plan = RemoteProto.ActorWorkload.newBuilder().setTopic("t").addActors(actor)
                .addActions(boundAction("open-writer").setOpen(writer()))
                .addActions(boundAction("produce-a").setProduce(RemoteProto.ActorProduce.newBuilder().setActor("writer").setTimeoutMillis(5000)
                        .addRecords(RemoteProto.ActorRecordInput.newBuilder().setValue("a").setPartition(RemoteProto.WorkloadPartition.newBuilder().setFixed(0)))));
        var d = definition(name).addSteps(startWorkloadStep());
        if (intervene) {
            plan.addActions(boundAction("pause").setCheckpoint(RemoteProto.AwaitWorkloadCheckpointStep.newBuilder().setName("cut"))).addInterventionCheckpoints("cut");
            d.addSteps(checkpointStep("cut")).addSteps(resumeStep("cut"));
        }
        plan.addActions(boundAction("readback").setReadback(RemoteProto.CatalogueReadback.newBuilder().setIsolation(RemoteProto.ReadIsolation.READ_ISOLATION_READ_UNCOMMITTED)
                        .addExtent(RemoteProto.ReadExtent.newBuilder().setPartition(0).setRecords(1))))
                .addActions(boundAction("close-writer").setClose(writer()));
        var judged = RemoteProto.ActorReadAssertion.newBuilder().addReads(RemoteProto.ActorReadExpectation.newBuilder().setAction(idRef("readback"))
                .setKind(RemoteProto.ActorReadKind.ACTOR_READ_KIND_READBACK).setIsolation(RemoteProto.ReadIsolation.READ_ISOLATION_READ_UNCOMMITTED)
                .addTopics(RemoteProto.ActorTopicPrefix.newBuilder().setTopic("t")
                        .addRecords(RemoteProto.CatalogueExpectedRecord.newBuilder().setPartition(0).setOffset(0).setValue("a"))));
        return d.addSteps(awaitWorkloadStep()).setWorkload(RemoteProto.WorkloadContract.newBuilder().setActorPlan(plan))
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setActorRead(judged))
                .addAssertions(sendOutcomes(MUST_ACKNOWLEDGE, idRef("produce-a"))).build();
    }

    private static RemoteProto.InterventionBinding flushChoice() {
        return RemoteProto.InterventionBinding.newBuilder().setCheckpoint("cut").setMode(RemoteProto.InterventionMode.INTERVENTION_MODE_EXTERNAL).setActionId("flush-cache").build();
    }

    /** What the consumer says it can perform: the operations of the plan above and, when asked, the one product intervention. */
    private static RemoteProto.BindingDeclaration.Builder boundDeclaration(boolean intervene) {
        var declaration = RemoteProto.BindingDeclaration.newBuilder().addOperations("open").addOperations("produce").addOperations("readback").addOperations("close")
                .setImplementationName("order-publisher").setImplementationVersion("1.2.3");
        if (intervene) declaration.addInterventions(flushChoice());
        return declaration;
    }

    private RemoteProto.CreateBoundRunRequest.Builder boundRequest(String key, RemoteProto.ScenarioDefinition d, RemoteProto.BindingDeclaration.Builder declaration) {
        return RemoteProto.CreateBoundRunRequest.newBuilder().setIdempotencyKey(key).setDefinition(d).setTarget(target("scripted")).setBinding(declaration)
                .addAllRequiredFeatures(hostFeatures());
    }

    /** What the product observed when it produced: the record the plan sends, acknowledged at the first offset of the partition. */
    private static RemoteProto.ActorCompletionReport produceReceipt(String action) {
        return RemoteProto.ActorCompletionReport.newBuilder().addOperationReceipts(RemoteProto.ActorClientOperationReceipt.newBuilder().setAction(idRef(action))
                .setProduce(RemoteProto.ActorProduceReceipt.newBuilder().setActor("writer").addRecords(RemoteProto.ActorSentRecord.newBuilder()
                        .setTopic("t").setPartition(0).setOffset(0).setValue("a")))).build();
    }

    /** What the product observed when it read back: the record the plan wrote, at the offset it landed on. */
    private static RemoteProto.ActorCompletionReport readReceipt(String action, String value) {
        return RemoteProto.ActorCompletionReport.newBuilder().addReads(RemoteProto.ActorReadObservation.newBuilder().setAction(idRef(action))
                .setKind(RemoteProto.ActorReadKind.ACTOR_READ_KIND_READBACK).setIsolation(RemoteProto.ReadIsolation.READ_ISOLATION_READ_UNCOMMITTED)
                .addRecords(RemoteProto.ActorObservedRecord.newBuilder().setTopic("t").setPartition(0).setOffset(0).setValue(value))).build();
    }

    /** The host again, with a binding session whose timers only the test moves. */
    private ManualBindingTimers startBound(java.util.function.UnaryOperator<BindingLimits> limits) throws IOException {
        var timers = new ManualBindingTimers();
        runLimits = runLimits.withBinding(limits.apply(BindingLimits.defaults().withTimers(timers)));
        startWith(HostLimits.defaults());
        return timers;
    }

    /** The run armed a timer: the session is waiting on its own bound, which is the state a test that moves the clock must wait for. */
    private void awaitArmed(ManualBindingTimers timers) {
        long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (timers.pending() == 0) {
            if (System.nanoTime() > limit) throw new AssertionError("the session armed no timer within 60s");
            java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(2));
        }
    }

    /** Reads the run's events, live, until one satisfies {@code wanted}: the explicit state transition a test waits for instead of a pause. */
    private void awaitRunEvent(String runId, java.util.function.Predicate<RemoteProto.RunEvent> wanted) {
        var events = principal.scenarios.streamRunEvents(RemoteProto.StreamRunEventsRequest.newBuilder().setRunId(runId).build());
        while (events.hasNext()) if (wanted.test(events.next())) return;
        throw new AssertionError("the run ended before the awaited event");
    }

    private String createBound(String key, RemoteProto.ScenarioDefinition d, RemoteProto.BindingDeclaration.Builder declaration) {
        return runIdOf(principal.scenarios.createBoundRun(boundRequest(key, d, declaration).build()));
    }

    private BoundConsumer attach(String run, long epoch, String instance) {
        return BoundConsumer.attach(principal, host.hostInstanceId(), run, getRun(run).getExecution().getBinding().getDigest(), epoch, instance);
    }

    /**
     * Serves a whole session as a product would: acknowledges every delivery, performs it, reports what it observed, and releases on Finish or Cancel.
     * Returns the invocations it was handed, in order. {@code product} counts what the product actually performed, by invocation.
     */
    private List<RemoteProto.BindingInvoke> serve(BoundConsumer consumer, java.util.Map<String, Integer> product,
            java.util.function.Function<RemoteProto.BindingInvoke, RemoteProto.ActorCompletionReport> observe) {
        var handed = new ArrayList<RemoteProto.BindingInvoke>();
        while (true) {
            var message = consumer.nextExceptPing();
            switch (message.getBodyCase()) {
                case ATTACHED -> { }
                case OPEN -> {
                    consumer.ack(message.getOpen().getOpenId(), message.getOpen().getDelivery());
                    // the product opens its clients against the cluster the host provisioned and sends traffic to it
                    backend.last().request();
                    consumer.opened(message.getOpen().getOpenId());
                }
                case INVOKE -> {
                    var invoke = message.getInvoke();
                    handed.add(invoke);
                    consumer.ack(invoke.getInvocationId(), invoke.getDelivery());
                    product.merge(invoke.getInvocationId(), 1, Integer::sum);
                    var report = observe.apply(invoke);
                    if (report == null) consumer.done(invoke.getInvocationId()); else consumer.receipt(invoke.getInvocationId(), report);
                }
                case INTERVENE -> {
                    consumer.ack(message.getIntervene().getInterventionId(), message.getIntervene().getDelivery());
                    product.merge(message.getIntervene().getInterventionId(), 1, Integer::sum);
                    consumer.intervened(message.getIntervene().getChoice());
                }
                case FINISH, CANCEL -> { consumer.closed(); return handed; }
                default -> throw new AssertionError("the host sent " + message);
            }
        }
    }

    private java.util.function.Function<RemoteProto.BindingInvoke, RemoteProto.ActorCompletionReport> honestly() {
        return invoke -> invoke.getRequest().hasProduce() ? produceReceipt(invoke.getAction().getId())
                : invoke.getRequest().hasReadback() ? readReceipt(invoke.getAction().getId(), "a") : null;
    }

    private static List<String> bindingStory(List<RemoteProto.RunEvent> events) {
        var story = new ArrayList<String>();
        for (var event : events) {
            switch (event.getBodyCase()) {
                case BINDING_ATTACHED -> story.add("attached@" + event.getBindingAttached().getEpoch());
                case BINDING_LOST -> story.add("lost@" + event.getBindingLost().getEpoch() + ":" + event.getBindingLost().getState());
                case BINDING_REATTACHED -> story.add("reattached@" + event.getBindingReattached().getEpoch());
                case INVOCATION_SENT -> story.add("sent:" + event.getInvocationSent().getSubjectId().replaceAll("^[^/]*/", "") + "#" + event.getInvocationSent().getDelivery());
                case DELIVERY_ACKED -> story.add("acked:" + event.getDeliveryAcked().getSubjectId().replaceAll("^[^/]*/", "") + "#" + event.getDeliveryAcked().getDelivery());
                case RECEIPT_ADMITTED -> story.add("admitted:" + event.getReceiptAdmitted().getSubjectId().replaceAll("^[^/]*/", ""));
                case RECEIPT_LATE -> story.add("late:" + event.getReceiptLate().getSubjectId().replaceAll("^[^/]*/", ""));
                case INVOCATION_UNKNOWN -> story.add("unknown:" + event.getInvocationUnknown().getSubjectId().replaceAll("^[^/]*/", ""));
                case INTERVENTION_RECORDED -> story.add("intervention:" + event.getInterventionRecorded().getCheckpoint());
                case WORKLOAD_CHECKPOINT_CHANGED -> story.add((event.getWorkloadCheckpointChanged().getResumed() ? "resumed:" : "arrived:") + event.getWorkloadCheckpointChanged().getName());
                default -> { }
            }
        }
        return story;
    }

    @Test
    void c244_theRemoteBindingIsItsOwnCreationRpcInTheSharedKeySpaceAContradictoryDeclarationIsRefusedBeforeAnyRecordAndAnUnperformablePlanIsAnUnsupportedRunWithNothingProvisioned() {
        var d = boundDefinition("c244", false);
        var request = boundRequest("lane-1", d, boundDeclaration(false)).build();
        // refused before any record exists: no declaration, an operation that is no kind of action, an extension the definition needs and the request does not list,
        // and intervention choices that are not the definition's checkpoints
        assertThat(refusedWith(() -> principal.scenarios.createBoundRun(request.toBuilder().clearBinding().build()))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> principal.scenarios.createBoundRun(request.toBuilder().setBinding(boundDeclaration(false).addOperations("teleport")).build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> principal.scenarios.createBoundRun(request.toBuilder().clearRequiredFeatures().build()))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        assertThat(refusedWith(() -> principal.scenarios.createBoundRun(request.toBuilder().setBinding(boundDeclaration(true)).build()))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(backend.sessions).isEmpty();

        // admitted and waiting for its consumer: nothing is provisioned until it attaches, and a replay is the same operation and the one run
        var created = principal.scenarios.createBoundRun(request);
        String id = runIdOf(created);
        assertThat(principal.scenarios.createBoundRun(request)).isEqualTo(created);
        assertThat(getRunCreation("lane-1")).isEqualTo(created);
        awaitRun(id, r -> RUNS.run(r) == RemoteReader.RunReading.RUNNING);
        assertThat(backend.sessions).as("a run waits for its consumer before it provisions anything").isEmpty();
        // the key space is the one every lane shares: another declaration, or another lane, under the key is a conflict and never a second run
        assertThat(refusedWith(() -> principal.scenarios.createBoundRun(request.toBuilder().setBinding(boundDeclaration(false).setImplementationVersion("9.9.9")).build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
        var external = RemoteProto.CreateRunRequest.newBuilder().setIdempotencyKey("lane-1").setDefinition(actorRun("c244", false).getDefinition()).setTarget(target("scripted"))
                .addAllRequiredFeatures(hostFeatures()).setActorBinding(actorRun("c244", false).getActorBinding()).build();
        assertThat(refusedWith(() -> principal.scenarios.createRun(external))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
        // a bound run is executed by its consumer's operations: it takes no external signal
        assertThat(refusedWith(() -> signal(id))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);

        // a plan the declaration cannot perform is a terminal UNSUPPORTED run, named by the actions it lacks, and nothing was provisioned for it
        var lacking = boundDeclaration(false).clearOperations().addOperations("open").addOperations("close");
        var refused = awaitTerminal(createBound("lane-2", d, lacking));
        assertThat(refused.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSUPPORTED);
        assertThat(refused.getOutcome().getDetail()).contains("produce-a", "readback");
        assertThat(backend.sessions).isEmpty();

        // the run still waiting for its consumer is cancelled: nothing was ever provisioned
        assertThat(cancel(id).getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_CANCELLED);
        assertThat(backend.sessions).isEmpty();
    }

    @Test
    void c245_aDeclaredRemoteBindingIsJudgedBeforeARunExistsByTheAdmissionOfAnInProcessBindingAndARecipeWithNoTypedPlanIsUnsupportedAtPreflightWhateverIsDeclared() {
        var d = boundDefinition("c245", false);
        var structural = principal.scenarios.preflightRun(preflightOf(d).setRemoteBinding(boundDeclaration(false)).build());
        assertThat(structural.getStatus()).as("structural depth does not ask the target").isEqualTo(RemoteProto.PreflightStatus.PREFLIGHT_STATUS_UNDETERMINABLE);
        assertThat(check(structural, RemoteProto.PreflightPart.PREFLIGHT_PART_TARGET).getDiagnosticsList())
                .extracting(RemoteProto.PreflightDiagnostic::getCode).containsExactly("target.not-asked");
        assertThat(structural.getRequiredFeatureIdsList()).as("the features a host needs to run it, the lane's among them").contains(BINDING_FEATURE, "scenario.action-ids.v1");
        // an operation the plan needs and the declaration does not name: Unsupported at PREFLIGHT, naming the actions
        var lacking = principal.scenarios.preflightRun(preflightOf(d).setRemoteBinding(boundDeclaration(false).clearOperations().addOperations("open").addOperations("close")).build());
        assertThat(lacking.getStatus()).isEqualTo(RemoteProto.PreflightStatus.PREFLIGHT_STATUS_REFUSED);
        assertThat(lacking.getRefusalKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSUPPORTED);
        assertThat(lacking.getRefusal().getStage()).isEqualTo(RemoteProto.UnsupportedStage.UNSUPPORTED_STAGE_PREFLIGHT);
        assertThat(check(lacking, RemoteProto.PreflightPart.PREFLIGHT_PART_EXECUTOR).getDiagnosticsList()).extracting(RemoteProto.PreflightDiagnostic::getCode).containsExactly("executor.unsupported");
        assertThat(check(lacking, RemoteProto.PreflightPart.PREFLIGHT_PART_EXECUTOR).getDiagnostics(0).getMessage()).contains("produce-a", "readback");
        // choices that are not the definition's checkpoints are a contradiction (Invalid), and an action the host cannot offer a hosted run is Unsupported
        var contradiction = principal.scenarios.preflightRun(preflightOf(d).setRemoteBinding(boundDeclaration(true)).build());
        assertThat(contradiction.getRefusalKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
        assertThat(check(contradiction, RemoteProto.PreflightPart.PREFLIGHT_PART_BINDING).getDiagnosticsList()).extracting(RemoteProto.PreflightDiagnostic::getCode).containsExactly("binding.interventions-mismatch");
        var paused = boundDefinition("c245-paused", true);
        var direct = boundDeclaration(false).addInterventions(flushChoice().toBuilder().setMode(RemoteProto.InterventionMode.INTERVENTION_MODE_DIRECT_CONTROL).clearActionId());
        var directControl = principal.scenarios.preflightRun(preflightOf(paused).setRemoteBinding(direct).build());
        assertThat(check(directControl, RemoteProto.PreflightPart.PREFLIGHT_PART_EXECUTOR).getDiagnosticsList()).extracting(RemoteProto.PreflightDiagnostic::getCode).containsExactly("executor.interventions-unsupported");
        assertThat(principal.scenarios.preflightRun(preflightOf(paused).setRemoteBinding(boundDeclaration(true)).build()).getStatus())
                .as("structural depth: admitted binding, target not asked").isEqualTo(RemoteProto.PreflightStatus.PREFLIGHT_STATUS_UNDETERMINABLE);
        // a definition with no typed actor plan (an untyped external workload) has no remote binding: the executor part is refused whatever is declared
        var untyped = definition("c245-untyped").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).build();
        var legacy = principal.scenarios.preflightRun(preflightOf(untyped).setRemoteBinding(boundDeclaration(false)).build());
        assertThat(legacy.getStatus()).isEqualTo(RemoteProto.PreflightStatus.PREFLIGHT_STATUS_REFUSED);
        assertThat(legacy.getRefusalKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSUPPORTED);
        assertThat(legacy.getRefusal().getStage()).isEqualTo(RemoteProto.UnsupportedStage.UNSUPPORTED_STAGE_PREFLIGHT);
        assertThat(check(legacy, RemoteProto.PreflightPart.PREFLIGHT_PART_EXECUTOR).getDiagnosticsList()).extracting(RemoteProto.PreflightDiagnostic::getCode).containsExactly("executor.no-typed-plan");
        assertThat(check(legacy, RemoteProto.PreflightPart.PREFLIGHT_PART_TARGET).getStatus()).as("not asked after a refusal").isEqualTo(RemoteProto.PreflightStatus.PREFLIGHT_STATUS_UNDETERMINABLE);
        // and creating one ends it the same way, with nothing provisioned
        var created = awaitTerminal(createBound("legacy-1", untyped, boundDeclaration(false)));
        assertThat(created.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSUPPORTED);
        assertThat(created.getOutcome().getDetail()).contains("no typed actor plan");
        assertThat(backend.sessions).as("a preflight and a refused run provision nothing").isEmpty();
        // the lane is asked for by name: a preflight that does not list the feature of a remote binding is still judged, which lists it for the caller, and a host that lacks the feature refuses before any answer
        assertThat(refusedWith(() -> principal.scenarios.preflightRun(preflightOf(d).setRemoteBinding(boundDeclaration(false).addOperations("teleport")).build()))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
    }

    @Test
    void c246_theHostDrivesTheConsumersOperationsOneAtATimeInThePlansOrderWithTheirInputsOnlyAndJudgesWhatItReportsOnTheBackendsEvidence() {
        var d = boundDefinition("c246", true);
        String id = createBound("drive-1", d, boundDeclaration(true));
        var admitted = getRun(id);
        assertThat(admitted.getExecution().getBinding().getKind()).isEqualTo(RemoteProto.BindingKind.BINDING_KIND_REMOTE_SESSION);
        assertThat(admitted.getExecution().getBinding().getImplementationName()).as("self-reported, recorded as such").isEqualTo("order-publisher");
        assertThat(admitted.getExecution().getBinding().getDigest()).isNotBlank();
        assertThat(backend.sessions).isEmpty();

        var consumer = attach(id, 1, "process-1");
        var attached = consumer.next(RemoteProto.BindingHostMessage.BodyCase.ATTACHED);
        assertThat(attached.getEpoch()).isEqualTo(1);
        assertThat(attached.getAttached().getHeartbeatIntervalMillis()).isPositive();
        assertThat(attached.getAttached().getReattachBoundMillis()).isPositive();
        var open = consumer.next(RemoteProto.BindingHostMessage.BodyCase.OPEN).getOpen();
        assertThat(open.getBootstrapServersList()).isNotEmpty();
        assertThat(open.getClientIdPrefix()).as("the host issues the prefix the consumer's clients are attributed by").isNotBlank();
        assertThat(open.getDelivery()).isEqualTo(1);
        consumer.ack(open.getOpenId(), 1);
        backend.last().request();
        consumer.opened(open.getOpenId());

        var product = new java.util.LinkedHashMap<String, Integer>();
        var handed = serve(consumer, product, honestly());
        var done = awaitTerminal(id);
        assertThat(RUNS.isRunPass(done)).as(done.toString()).isTrue();

        // the plan's order, one invocation at a time, and only the operations (the pause is the engine's)
        assertThat(handed).extracting(RemoteProto.BindingInvoke::getInvocationId).containsExactly(id + "/open-writer", id + "/produce-a", id + "/readback", id + "/close-writer");
        assertThat(handed).extracting(RemoteProto.BindingInvoke::getDelivery).containsOnly(1);
        // inputs only: the readback was asked for with its isolation and never told what is expected to be found
        assertThat(handed.get(2).getRequest().getReadback().getIsolation()).isEqualTo(RemoteProto.ReadIsolation.READ_ISOLATION_READ_UNCOMMITTED);
        assertThat(handed.get(2).getRequest().getReadback().getExtentList()).as("how much to read, and never what the records must be").hasSize(1);
        assertThat(handed.get(1).getRequest().getProduce().getRecords(0).getValue()).isEqualTo("a");
        assertThat(product.values()).as("every operation performed once").containsOnly(1);
        // the product action was invoked once, at the pause, and the pause was the engine's: the consumer never saw it as an action
        assertThat(product).containsKey(id + "/intervention/cut");
        assertThat(handed).extracting(i -> i.getRequest().getKindCase()).doesNotContain(RemoteProto.ActorAction.KindCase.CHECKPOINT);

        var events = streamAll(id, null);
        assertThat(bindingStory(events)).startsWith("attached@1", "sent:open#1", "acked:open#1")
                .containsSubsequence("sent:open-writer#1", "acked:open-writer#1", "admitted:open-writer", "sent:produce-a#1", "admitted:produce-a",
                        "intervention:cut", "arrived:cut", "resumed:cut", "sent:readback#1", "admitted:readback", "sent:close-writer#1", "admitted:close-writer");
        assertThat(bindingStory(events)).filteredOn(s -> s.startsWith("sent:intervention")).hasSize(1);
        assertThat(events.get(events.size() - 1).hasTerminal()).isTrue();
        // provenance names what performed the operations, and that the name is the consumer's own
        assertThat(done.getExecution().getBinding()).isEqualTo(admitted.getExecution().getBinding());
        assertThat(export(id).getDocument().toStringUtf8()).doesNotContain("expected");
    }

    @Test
    void c247_aReceiptIsAClaimTheEngineAdmitsByTheOneReceiptContractAMissingOrMisattributedOneIsInvalidAContradictedOneFailsOnTheBackendsEvidenceAndABindingFailureIsAnInfrastructureError() {
        // a receipt is required of a readback: saying only that it was performed is an omitted observation, which is Invalid and never a pass
        var missing = createBound("rcpt-1", boundDefinition("c247-missing", false), boundDeclaration(false));
        var c1 = attach(missing, 1, "process-1");
        serve(c1, new java.util.HashMap<>(), invoke -> null);
        assertThat(awaitTerminal(missing).getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);

        // a receipt for another action's read is misattributed: refused by admission, Invalid
        var foreign = createBound("rcpt-2", boundDefinition("c247-foreign", false), boundDeclaration(false));
        serve(attach(foreign, 1, "process-1"), new java.util.HashMap<>(), invoke -> invoke.getRequest().hasProduce() ? produceReceipt("produce-a")
                : invoke.getRequest().hasReadback() ? readReceipt("close-writer", "a") : null);
        assertThat(awaitTerminal(foreign).getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);

        // what the product reports it read contradicts what the experiment wrote: the engine's own obligation fails, and it is never a pass
        var contradicted = createBound("rcpt-3", boundDefinition("c247-contradicted", false), boundDeclaration(false));
        serve(attach(contradicted, 1, "process-1"), new java.util.HashMap<>(), invoke -> invoke.getRequest().hasProduce() ? produceReceipt("produce-a")
                : invoke.getRequest().hasReadback() ? readReceipt("readback", "something-else") : null);
        var failed = awaitTerminal(contradicted);
        assertThat(failed.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED);
        assertThat(failed.getOutcome().getAssertionsList()).anyMatch(a -> !a.getPassed());

        // the binding itself failing is never an observed Kafka error: it ends the run INFRASTRUCTURE_ERROR, and the action is not repeated
        var failing = createBound("rcpt-4", boundDefinition("c247-failing", false), boundDeclaration(false));
        var c4 = attach(failing, 1, "process-1");
        c4.next(RemoteProto.BindingHostMessage.BodyCase.ATTACHED);
        var open = c4.next(RemoteProto.BindingHostMessage.BodyCase.OPEN).getOpen();
        c4.ack(open.getOpenId(), 1);
        backend.last().request();
        c4.opened(open.getOpenId());
        var invoke = c4.nextExceptPing().getInvoke();
        c4.ack(invoke.getInvocationId(), 1);
        c4.failure(invoke.getInvocationId(), RemoteProto.BindingFailureKind.BINDING_FAILURE_KIND_INTERNAL, "my client library crashed");
        assertThat(c4.nextExceptPing().getBodyCase()).as("told to stop and release").isEqualTo(RemoteProto.BindingHostMessage.BodyCase.CANCEL);
        c4.closed();
        var infrastructure = awaitTerminal(failing);
        assertThat(infrastructure.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INFRASTRUCTURE_ERROR);
        assertThat(infrastructure.getOutcome().getDetail()).contains("my client library crashed");
    }

    @Test
    void c248_aLostSessionResumesWithoutASecondEffectOrEndsAsAnUnknownOutcomeAndAHigherEpochFencesTheSessionBeforeIt() {
        var d = boundDefinition("c248", false);
        // the consumer acknowledged the produce and the stream dropped while it was running: it reattaches at a higher epoch, says it started, and its receipt is admitted
        String id = createBound("loss-1", d, boundDeclaration(false));
        var first = attach(id, 1, "process-1");
        first.next(RemoteProto.BindingHostMessage.BodyCase.ATTACHED);
        var open = first.next(RemoteProto.BindingHostMessage.BodyCase.OPEN).getOpen();
        first.ack(open.getOpenId(), 1);
        backend.last().request();
        first.opened(open.getOpenId());
        var product = new java.util.LinkedHashMap<String, Integer>();
        for (var action : List.of("open-writer", "produce-a")) {
            var invoke = first.nextExceptPing().getInvoke();
            assertThat(invoke.getInvocationId()).isEqualTo(id + "/" + action);
            first.ack(invoke.getInvocationId(), 1);
            product.merge(invoke.getInvocationId(), 1, Integer::sum);
            if (action.equals("open-writer")) first.done(invoke.getInvocationId());
        }
        // the drop is made after the host has recorded the acknowledgement: two things sent on two channels are not ordered, and the test fixes the order
        awaitRunEvent(id, event -> event.hasDeliveryAcked() && event.getDeliveryAcked().getSubjectId().equals(id + "/produce-a"));
        first.drop();
        var second = attach(id, 2, "process-1");
        second.next(RemoteProto.BindingHostMessage.BodyCase.ATTACHED);
        second.resume(id + "/produce-a", RemoteProto.BindingResumeState.BINDING_RESUME_STATE_STARTED);
        second.receipt(id + "/produce-a", produceReceipt("produce-a"));
        // the session before it is fenced: it is told, and what it says is refused and never admitted
        var stale = attach(id, 1, "process-1");
        assertThat(stale.next(RemoteProto.BindingHostMessage.BodyCase.FENCE).getFence().getCurrentEpoch()).isEqualTo(2);
        var rest = serve(second, product, honestly());
        var done = awaitTerminal(id);
        assertThat(RUNS.isRunPass(done)).as(done.toString()).isTrue();
        assertThat(product).as("no operation was performed twice").allSatisfy((invocation, count) -> assertThat(count).as(invocation).isEqualTo(1));
        assertThat(rest).extracting(RemoteProto.BindingInvoke::getInvocationId).containsExactly(id + "/readback", id + "/close-writer");
        assertThat(bindingStory(streamAll(id, null))).containsSubsequence("attached@1", "lost@1:ACKED", "reattached@2", "admitted:produce-a", "sent:readback#1");

        // a different process cannot continue a session whose clients another opened: it is refused, the effect is unknown, never repeated, and the run is an infrastructure error
        String unknown = createBound("loss-2", d, boundDeclaration(false));
        var a = attach(unknown, 1, "process-A");
        a.next(RemoteProto.BindingHostMessage.BodyCase.ATTACHED);
        var open2 = a.next(RemoteProto.BindingHostMessage.BodyCase.OPEN).getOpen();
        a.ack(open2.getOpenId(), 1);
        a.opened(open2.getOpenId());
        var invoke = a.nextExceptPing().getInvoke();
        a.drop();
        // the stranger is attached only after the host has recorded the loss: the drop and the attach travel on two channels and are not ordered, and a stranger the
        // lane sees while the session still looks attached is refused and the session left alone (see the next test), which ends as 'binding lost', not unknown
        awaitRunEvent(unknown, event -> event.hasBindingLost());
        var b = attach(unknown, 2, "process-B");
        assertThat(RemoteClient.kindOf((StatusRuntimeException) ((BoundConsumer.Ended) b.nextOrEnd()).failure())).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNRESOLVED_CONFLICT);
        var ended = awaitTerminal(unknown);
        assertThat(ended.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INFRASTRUCTURE_ERROR);
        assertThat(ended.getOutcome().getDetail()).contains("unknown outcome: " + invoke.getInvocationId());
        assertThat(bindingStory(streamAll(unknown, null))).contains("unknown:open-writer").doesNotContain("sent:open-writer#2");
    }

    @Test
    void c248_aStrangerRefusedWhileTheSessionStillLooksAttachedLeavesItAloneAndItsLaterLossEndsAtTheReattachBoundAsBindingLost() throws Exception {
        var timers = startBound(limits -> limits.withHeartbeat(1_000_000, 3));
        String id = createBound("loss-3", boundDefinition("c248", false), boundDeclaration(false));
        var a = attach(id, 1, "process-A");
        a.next(RemoteProto.BindingHostMessage.BodyCase.ATTACHED);
        var open = a.next(RemoteProto.BindingHostMessage.BodyCase.OPEN).getOpen();
        a.ack(open.getOpenId(), 1);
        a.opened(open.getOpenId());
        var invoke = a.nextExceptPing().getInvoke();
        assertThat(invoke.getInvocationId()).isEqualTo(id + "/open-writer");
        // the stranger reaches the lane first, whatever the session that holds the clients does next: it is refused and that session is left alone
        var b = attach(id, 2, "process-B");
        assertThat(RemoteClient.kindOf((StatusRuntimeException) ((BoundConsumer.Ended) b.nextOrEnd()).failure())).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNRESOLVED_CONFLICT);
        a.drop();
        awaitRunEvent(id, event -> event.hasBindingLost());
        awaitArmed(timers);
        timers.advance(30_000);
        var ended = awaitTerminal(id);
        assertThat(ended.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INFRASTRUCTURE_ERROR);
        assertThat(ended.getOutcome().getDetail()).contains("binding lost").doesNotContain("unknown outcome");
    }

    @Test
    void c249_cancellingAndAnInvocationThatOverrunsItsBoundAndAConsumerThatNeverAttachesEndTheRunAsSpecifiedWithTheConsumerToldToReleaseAndNeverAdvanceTheLane() throws Exception {
        var timers = startBound(limits -> limits.withAttachMillis(10_000).withActionMillis(5_000).withHeartbeat(1_000_000, 3));
        var d = boundDefinition("c249", false);
        // a consumer that never attaches: the run ends INFRASTRUCTURE_ERROR when the attach bound lapses, and nothing was provisioned
        String never = createBound("end-1", d, boundDeclaration(false));
        awaitRun(never, r -> RUNS.run(r) == RemoteReader.RunReading.RUNNING);
        awaitArmed(timers);
        timers.advance(10_000);
        var lost = awaitTerminal(never);
        assertThat(lost.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INFRASTRUCTURE_ERROR);
        assertThat(lost.getOutcome().getDetail()).contains("binding never attached");
        assertThat(backend.sessions).isEmpty();

        // an invocation that overruns its bound: the run ends, the consumer is told to stop, and a receipt that arrives afterwards is recorded as late and never admitted
        String slow = createBound("end-2", d, boundDeclaration(false));
        var consumer = attach(slow, 1, "process-1");
        consumer.next(RemoteProto.BindingHostMessage.BodyCase.ATTACHED);
        var open = consumer.next(RemoteProto.BindingHostMessage.BodyCase.OPEN).getOpen();
        consumer.ack(open.getOpenId(), 1);
        backend.last().request();
        consumer.opened(open.getOpenId());
        var invoke = consumer.nextExceptPing().getInvoke();
        assertThat(invoke.getDeadlineMillis()).as("the bound the host will hold the consumer to").isEqualTo(5_000);
        consumer.ack(invoke.getInvocationId(), 1);
        timers.advance(5_000);
        assertThat(consumer.nextExceptPing().getBodyCase()).isEqualTo(RemoteProto.BindingHostMessage.BodyCase.CANCEL);
        consumer.done(invoke.getInvocationId());
        consumer.closed();
        var overrun = awaitTerminal(slow);
        assertThat(overrun.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INFRASTRUCTURE_ERROR);
        assertThat(overrun.getOutcome().getDetail()).contains("binding exceeded bound");
        assertThat(bindingStory(streamAll(slow, null))).contains("late:open-writer").doesNotContain("admitted:open-writer");

        // CancelRun while an invocation is outstanding: Cancelled, the consumer told to stop and release, no later action invoked
        String cancelled = createBound("end-3", d, boundDeclaration(false));
        var c3 = attach(cancelled, 1, "process-1");
        c3.next(RemoteProto.BindingHostMessage.BodyCase.ATTACHED);
        var open3 = c3.next(RemoteProto.BindingHostMessage.BodyCase.OPEN).getOpen();
        c3.ack(open3.getOpenId(), 1);
        backend.last().request();
        c3.opened(open3.getOpenId());
        var running = c3.nextExceptPing().getInvoke();
        c3.ack(running.getInvocationId(), 1);
        // CancelRun waits for the run to end, and the run ends when the consumer has released: the cancel is made on another thread
        var cancelling = threads.submit(() -> cancel(cancelled));
        var stop = c3.nextExceptPing();
        assertThat(stop.getBodyCase()).isEqualTo(RemoteProto.BindingHostMessage.BodyCase.CANCEL);
        c3.closed();
        c3.done(running.getInvocationId());
        RemoteProto.Run end = cancelling.get(60, TimeUnit.SECONDS);
        if (end.getState() != RemoteProto.RunState.RUN_STATE_TERMINAL) end = awaitTerminal(cancelled);
        assertThat(end.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_CANCELLED);
        assertThat(bindingStory(streamAll(cancelled, null))).doesNotContain("sent:produce-a#1");
    }

    @Test
    void c250_aBindingSessionStartsWithAnAttachThatNamesThisHostAndARunOfTheCallerAndItsDeclarationAndAnAttachToAnEndedRunIsTold() throws Exception {
        var d = boundDefinition("c250", false);
        String id = createBound("attach-1", d, boundDeclaration(false));
        String digest = getRun(id).getExecution().getBinding().getDigest();
        var features = List.of(BINDING_FEATURE);
        java.util.function.Function<RemoteProto.BindingAttach.Builder, BoundConsumer> attachWith = attach -> BoundConsumer.raw(principal, RemoteProto.BindingClientMessage.newBuilder().setEpoch(1)
                .setAttach(attach.addAllRequiredFeatures(features)).build());
        java.util.function.Function<BoundConsumer, RemoteProto.ErrorKind> refusedAs = c -> {
            var ended = c.nextOrEnd();
            return RemoteClient.kindOf((StatusRuntimeException) ((BoundConsumer.Ended) ended).failure());
        };
        // the first message must be an Attach
        var notAttach = BoundConsumer.raw(principal, RemoteProto.BindingClientMessage.newBuilder().setEpoch(1).setPong(RemoteProto.BindingPong.getDefaultInstance()).build());
        assertThat(refusedAs.apply(notAttach)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        // a run that is not known, another host instance, another declaration and a feature the host lacks
        assertThat(refusedAs.apply(attachWith.apply(RemoteProto.BindingAttach.newBuilder().setRunId("run-nope").setDeclarationDigest(digest)))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        assertThat(refusedAs.apply(attachWith.apply(RemoteProto.BindingAttach.newBuilder().setRunId(id).setDeclarationDigest(digest).setHostInstanceId("another-host"))))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_HOST_RESTARTED);
        assertThat(refusedAs.apply(attachWith.apply(RemoteProto.BindingAttach.newBuilder().setRunId(id).setDeclarationDigest("not-the-digest")))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedAs.apply(BoundConsumer.raw(principal, RemoteProto.BindingClientMessage.newBuilder().setEpoch(1).setAttach(RemoteProto.BindingAttach.newBuilder().setRunId(id)
                .setDeclarationDigest(digest).addRequiredFeatures("scenario.binding-session.v9")).build()))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        // a run that is not a bound run is not found (the lanes are separate), and a caller that is not the principal is not authenticated
        String external = runIdOf(principal.scenarios.createRun(actorRun("c250-external", false).addAllRequiredFeatures(hostFeatures()).build()));
        assertThat(refusedAs.apply(attachWith.apply(RemoteProto.BindingAttach.newBuilder().setRunId(external).setDeclarationDigest(digest)))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
        var stranger = BoundConsumer.raw(new RemoteClient(channel, OTHER), RemoteProto.BindingClientMessage.newBuilder().setEpoch(1).setAttach(RemoteProto.BindingAttach.newBuilder()
                .setRunId(id).setDeclarationDigest(digest)).build());
        assertThat(refusedAs.apply(stranger)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNAUTHENTICATED);
        cancel(external);

        // the same epoch of a live session is refused ALREADY_EXISTS, and a session that attached is the only one served
        var live = attach(id, 1, "process-1");
        live.next(RemoteProto.BindingHostMessage.BodyCase.ATTACHED);
        var twin = attach(id, 1, "process-1");
        assertThat(refusedAs.apply(twin)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_ALREADY_EXISTS);
        // after the run ended an attach is answered with the run itself, nothing is redelivered and the stream ends
        var cancelling = threads.submit(() -> cancel(id));
        RemoteProto.BindingHostMessage stop;
        do { stop = live.nextExceptPing(); } while (stop.getBodyCase() != RemoteProto.BindingHostMessage.BodyCase.CANCEL);
        live.closed();
        cancelling.get(60, TimeUnit.SECONDS);
        var late = attach(id, 2, "process-1");
        var told = late.next(RemoteProto.BindingHostMessage.BodyCase.ATTACHED).getAttached();
        assertThat(told.getRun().getState()).isEqualTo(RemoteProto.RunState.RUN_STATE_TERMINAL);
        assertThat(told.getRun().getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_CANCELLED);
        assertThat(late.nextOrEnd()).isInstanceOf(BoundConsumer.Ended.class);
    }

    // ---- S20: the protocol version an exact-wire action exchanges is the target's to accept ----

    private static final String EXACT_WIRE_VERSIONS_FEATURE = "scenario.exact-wire-versions.v1";

    /** A plan whose one exact-wire request is a Produce at {@code version} (actions: 1 open, 2 connect, 3 Produce, 4 close), judged to be answered without error. */
    private RemoteProto.ScenarioDefinition exactWireDefinition(String name, int version) {
        var plan = RemoteProto.ActorWorkload.newBuilder().setTopic("t")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("wire").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_WIRE))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setOpen(RemoteProto.ActorRef.newBuilder().setActor("wire")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#2").setWireConnect(RemoteProto.ActorWireConnect.newBuilder().setActor("wire").setPartition(0).setTimeoutMillis(1000)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#3").setWireProduce(RemoteProto.ActorWireProduce.newBuilder().setActor("wire").setPartition(0).setVersion(version)
                        .setValue("x").setTimeoutMillis(1000)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#4").setClose(RemoteProto.ActorRef.newBuilder().setActor("wire")));
        var declared = RemoteProto.ActorWireAssertion.newBuilder().addResponses(RemoteProto.ActorWireExpectation.newBuilder()
                .setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#3")).setKind(RemoteProto.ActorWireKind.ACTOR_WIRE_KIND_PRODUCE)
                .setMatch(RemoteProto.ActorWireMatch.ACTOR_WIRE_MATCH_EXACT).addErrorCodes(0));
        return definition(name).clearAssertions().addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep())
                .setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(plan))
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setActorWire(declared)).build();
    }

    private RemoteProto.CreateRunRequest exactWireRun(String key, int version, java.util.Collection<String> features) {
        return RemoteProto.CreateRunRequest.newBuilder().setIdempotencyKey(key).setDefinition(exactWireDefinition(key, version)).setTarget(target("scripted"))
                .addAllRequiredFeatures(features).setActorBinding(RemoteProto.ActorBinding.newBuilder().setClientProfile("scripted-native")).build();
    }

    private RemoteProto.ActorCompletionReport exactWireCompleted() {
        return RemoteProto.ActorCompletionReport.newBuilder().addAllCompleted(java.util.stream.Stream.of(1, 2, 3, 4).map(n -> studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#" + (n)).build()).toList())
                .addActors(RemoteProto.ActorObservation.newBuilder().setActor("wire"))
                .addWireResponses(responseOf(3, RemoteProto.ActorWireKind.ACTOR_WIRE_KIND_PRODUCE, -1, 0)).build();
    }

    @Test
    void c270_aDefinitionThatExchangesAnExactWireVersionRequiresTheFeatureThatMakesTheTargetTheJudgeOfThatVersion() {
        assertThat(hostFeatures()).contains(EXACT_WIRE_VERSIONS_FEATURE);
        // a client that does not list the feature cannot create the run: a host without it would hold the action to the version range of its own codec
        var without = hostFeatures().stream().filter(f -> !f.equals(EXACT_WIRE_VERSIONS_FEATURE)).toList();
        assertThat(refusedWith(() -> principal.scenarios.createRun(exactWireRun("c270-without", 7, without)))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        // a version no codec of ours ever had is no longer refused as malformed: the target is asked, and a run that lists the feature is created
        String id = runIdOf(principal.scenarios.createRun(exactWireRun("c270-listed", 9, hostFeatures())));
        assertThat(getRun(id).getState()).isNotEqualTo(RemoteProto.RunState.RUN_STATE_TERMINAL);
        // a request that cannot be a version of the protocol at all is still malformed
        var malformed = exactWireDefinition("c270-malformed", 7).toBuilder();
        malformed.getWorkloadBuilder().getActorPlanBuilder().getActionsBuilder(2).getWireProduceBuilder().setVersion(70_000);
        assertThat(refusedWith(() -> principal.scenarios.createRun(exactWireRun("c270-malformed", 7, hostFeatures()).toBuilder().setDefinition(malformed.build()).build())))
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
    }

    @Test
    void c271_aVersionTheTargetDoesNotSupportEndsTheRunInapplicableBeforeAnythingIsProvisionedAndASupportedOneRunsAtExactlyThatVersion() {
        backend.compatibilityPresented = true;
        var produce = studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds.PRODUCE;
        backend.promisedApis = java.util.Map.of(produce, studio.goodlabs.kafka.kestrel.domain.compatibility.ApiVersionRange.of(0, 9));
        backend.effectiveApis = backend.promisedApis;
        // the target presents Produce up to 9: version 10 is not supported, and nothing is provisioned to find out or substituted for it
        var refused = awaitTerminal(runIdOf(principal.scenarios.createRun(exactWireRun("c271-v10", 10, hostFeatures()))));
        assertThat(refused.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INAPPLICABLE);
        assertThat(refused.getOutcome().getDetail()).contains("Produce").contains("10");
        assertThat(backend.sessions).as("no cluster was provisioned").isEmpty();
        // version 7 is inside the range: the run starts and is judged from what the client reports it received
        String id = runIdOf(principal.scenarios.createRun(exactWireRun("c271-v7", 7, hostFeatures())));
        awaitPublished(id);
        backend.last().request();
        reportActorCompletion(id, exactWireCompleted());
        assertThat(RUNS.isRunPass(awaitTerminal(id))).isTrue();
        // a target that states nothing before it starts does not refuse on a guess, but the session that starts states what it supports
        backend.promisedApis = java.util.Map.of();
        var late = awaitTerminal(runIdOf(principal.scenarios.createRun(exactWireRun("c271-late", 10, hostFeatures()))));
        assertThat(late.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSUPPORTED);
        assertThat(late.getOutcome().getDetail()).contains("Produce").contains("10");
    }

    // ---- S13: the receipts of the operations that send records, and the exact Metadata request handed to a binding ----

    /** The assertion that states what each send of the plan must have done, by action. */
    private static RemoteProto.ScenarioAssertion sendOutcomes(RemoteProto.ClientOperationOutcome outcome, RemoteProto.ActionRef... actions) {
        var wire = RemoteProto.ClientOperationAssertion.newBuilder();
        for (var action : actions) wire.addOperations(RemoteProto.ClientOperationExpectation.newBuilder().setAction(action).setOutcome(outcome));
        return RemoteProto.ScenarioAssertion.newBuilder().setClientOperation(wire).build();
    }

    private static final RemoteProto.ClientOperationOutcome MUST_ACKNOWLEDGE = RemoteProto.ClientOperationOutcome.CLIENT_OPERATION_OUTCOME_ACKNOWLEDGED;
    private static final RemoteProto.ClientOperationOutcome MUST_FAIL = RemoteProto.ClientOperationOutcome.CLIENT_OPERATION_OUTCOME_FAILED;

    private static RemoteProto.ActionRef ordinalRef(int n) { return studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#" + (n)).build(); }

    private static RemoteProto.ActorSentRecord.Builder sent(String topic, int partition, long offset, String key, String value) {
        var record = RemoteProto.ActorSentRecord.newBuilder().setTopic(topic).setPartition(partition).setOffset(offset).setValue(value);
        if (key != null) record.setKey(key);
        return record;
    }

    private static RemoteProto.ActorClientOperationReceipt.Builder producedReceipt(int ordinal, String actor, RemoteProto.ActorSentRecord.Builder... records) {
        var produce = RemoteProto.ActorProduceReceipt.newBuilder().setActor(actor);
        for (var r : records) produce.addRecords(r);
        return RemoteProto.ActorClientOperationReceipt.newBuilder().setAction(ordinalRef(ordinal)).setProduce(produce);
    }

    private static RemoteProto.ActorClientOperationReceipt.Builder seededReceipt(int ordinal, RemoteProto.ActorSentRecord.Builder record) {
        return RemoteProto.ActorClientOperationReceipt.newBuilder().setAction(ordinalRef(ordinal)).setSeed(RemoteProto.ActorSeedReceipt.newBuilder().setRecord(record));
    }

    @Test
    void c253_theOperationsThatSendRecordsReportWhatTheClientDidAndAnOperationWithNoReceiptIsSkippedAndNeverAPass() {
        var plan = RemoteProto.ActorWorkload.newBuilder().setTopic("t")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("writer").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_PRODUCER).setMaxInflight(1))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setOpen(RemoteProto.ActorRef.newBuilder().setActor("writer")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#2").setProduce(RemoteProto.ActorProduce.newBuilder().setActor("writer")
                        .addRecords(RemoteProto.ActorRecordInput.newBuilder().setValue("a").setKey("k").setPartition(RemoteProto.WorkloadPartition.newBuilder().setFixed(0)))
                        .addRecords(RemoteProto.ActorRecordInput.newBuilder().setValue("b").setPartition(RemoteProto.WorkloadPartition.newBuilder().setFixed(0)))))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#3").setSeedRecord(RemoteProto.ActorSeedRecord.newBuilder().setTopic("t").setPartition(0).setValue("seed").setTimeoutMillis(5000)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#4").setClose(RemoteProto.ActorRef.newBuilder().setActor("writer")));
        var definition = definition("c253").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep())
                .setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(plan))
                .addAssertions(sendOutcomes(MUST_ACKNOWLEDGE, ordinalRef(2), ordinalRef(3)));
        java.util.function.Function<String, String> start = key -> {
            var request = RemoteProto.CreateRunRequest.newBuilder().setIdempotencyKey(key).setDefinition(definition).setTarget(target("scripted")).addAllRequiredFeatures(hostFeatures())
                    .setActorBinding(RemoteProto.ActorBinding.newBuilder().setClientProfile("scripted-native"));
            String id = runIdOf(principal.scenarios.createRun(request.build()));
            awaitPublished(id);
            backend.last().request();
            return id;
        };
        java.util.function.Function<RemoteProto.ActorClientOperationReceipt.Builder[], RemoteProto.ActorCompletionReport> complete = receipts -> {
            var report = RemoteProto.ActorCompletionReport.newBuilder().addAllCompleted(java.util.stream.Stream.of(1, 2, 3, 4).map(n -> ordinalRef(n)).toList())
                    .addActors(RemoteProto.ActorObservation.newBuilder().setActor("writer"));
            for (var r : receipts) report.addOperationReceipts(r);
            return report.build();
        };
        var produced = producedReceipt(2, "writer", sent("t", 0, 0, "k", "a"), sent("t", 0, 1, null, "b"));
        var seeded = seededReceipt(3, sent("t", 0, 2, null, "seed"));

        // a completion that says only that the operations were performed is a skipped operation: INVALID, never a pass
        String bare = start.apply("c253-bare");
        assertThat(refusedWith(() -> reportActorCompletion(bare, complete.apply(new RemoteProto.ActorClientOperationReceipt.Builder[0])))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(getRun(bare).getState()).as("a refused report changes nothing").isNotEqualTo(RemoteProto.RunState.RUN_STATE_TERMINAL);
        // a receipt for the Produce and none for the seed is the same
        assertThat(refusedWith(() -> reportActorCompletion(bare, complete.apply(new RemoteProto.ActorClientOperationReceipt.Builder[] {produced})))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        // a receipt that is not for exactly the records the action sent (a value, a key, a partition, a topic, a missing record, another actor, an action that sends nothing,
        // an acknowledgement that is neither an offset nor an error) is refused
        for (var bad : java.util.List.of(
                producedReceipt(2, "writer", sent("t", 0, 0, "k", "x"), sent("t", 0, 1, null, "b")),
                producedReceipt(2, "writer", sent("t", 0, 0, null, "a"), sent("t", 0, 1, null, "b")),
                producedReceipt(2, "writer", sent("t", 1, 0, "k", "a"), sent("t", 0, 1, null, "b")),
                producedReceipt(2, "writer", sent("other", 0, 0, "k", "a"), sent("t", 0, 1, null, "b")),
                producedReceipt(2, "writer", sent("t", 0, 0, "k", "a")),
                producedReceipt(2, "intruder", sent("t", 0, 0, "k", "a"), sent("t", 0, 1, null, "b")),
                producedReceipt(2, "writer", sent("t", 0, 0, "k", "a"), sent("t", 0, 1, null, "b").setError("and yet failed")),
                producedReceipt(2, "writer", sent("t", 0, 0, "k", "a"), sent("t", 0, 1, null, "b").clearOffset()))) {
            assertThat(refusedWith(() -> reportActorCompletion(bare, complete.apply(new RemoteProto.ActorClientOperationReceipt.Builder[] {bad, seeded}))))
                    .as(bad.toString()).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        }
        assertThat(refusedWith(() -> reportActorCompletion(bare, complete.apply(new RemoteProto.ActorClientOperationReceipt.Builder[] {produced, seededReceipt(3, sent("t", 1, 2, null, "seed"))}))))
                .as("the seed on another partition").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> reportActorCompletion(bare, complete.apply(new RemoteProto.ActorClientOperationReceipt.Builder[] {produced, seeded, seededReceipt(1, sent("t", 0, 2, null, "seed"))}))))
                .as("a receipt for an action that sends nothing").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        // the exact receipts are admitted, and the run, which has no other obligation, passes
        reportActorCompletion(bare, complete.apply(new RemoteProto.ActorClientOperationReceipt.Builder[] {produced, seeded}));
        assertThat(RUNS.isRunPass(awaitTerminal(bare))).isTrue();

        // a failed acknowledgement is the client's honest observation, not a malformed report: it is admitted, and what it means is judged by the evidence the definition states
        String failedAck = start.apply("c253-failed");
        var failed = producedReceipt(2, "writer", sent("t", 0, 0, "k", "a"), sent("t", 0, 1, null, "b").clearOffset().setError("the broker did not answer"));
        reportActorCompletion(failedAck, complete.apply(new RemoteProto.ActorClientOperationReceipt.Builder[] {failed, seeded}));
        // ... and, because this definition requires every send to be acknowledged, that observation is the run's FAILED (judgment), never INVALID (admission)
        assertThat(awaitTerminal(failedAck).getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED);

        // a client that does not list the feature cannot create the run: the receipts are part of what it must be able to send
        var withoutFeature = RemoteProto.CreateRunRequest.newBuilder().setIdempotencyKey("c253-nofeature").setDefinition(definition).setTarget(target("scripted"))
                .addAllRequiredFeatures(hostFeatures().stream().filter(f -> !f.equals("scenario.client-operation-receipts.v1")).toList())
                .setActorBinding(RemoteProto.ActorBinding.newBuilder().setClientProfile("scripted-native")).build();
        assertThat(refusedWith(() -> principal.scenarios.createRun(withoutFeature))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
    }

    @Test
    void c255_aDefinitionStatesWhatEachSendMustHaveDoneAndTheEngineJudgesTheReceiptAgainstItAndADefinitionThatDoesNotIsRefused() {
        var plan = RemoteProto.ActorWorkload.newBuilder().setTopic("t")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("writer").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_PRODUCER).setMaxInflight(1))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setOpen(RemoteProto.ActorRef.newBuilder().setActor("writer")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#2").setProduce(RemoteProto.ActorProduce.newBuilder().setActor("writer")
                        .addRecords(RemoteProto.ActorRecordInput.newBuilder().setValue("a").setPartition(RemoteProto.WorkloadPartition.newBuilder().setFixed(0)))))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#3").setClose(RemoteProto.ActorRef.newBuilder().setActor("writer")));
        java.util.function.Function<String, RemoteProto.ScenarioDefinition.Builder> base = name -> definition(name).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep())
                .setWorkload(RemoteProto.WorkloadContract.newBuilder().setActorPlan(plan));
        java.util.function.Function<RemoteProto.ScenarioDefinition, RemoteProto.CreateRunRequest> create = d -> RemoteProto.CreateRunRequest.newBuilder().setIdempotencyKey(d.getName())
                .setDefinition(d).setTarget(target("scripted")).addAllRequiredFeatures(hostFeatures()).setActorBinding(RemoteProto.ActorBinding.newBuilder().setClientProfile("scripted-native")).build();
        // a definition that sends records but does not say what each send must have done, says it for another action, or leaves the outcome unspecified is refused
        for (var bad : java.util.List.of(base.apply("c255-unstated").build(), base.apply("c255-misplaced").addAssertions(sendOutcomes(MUST_ACKNOWLEDGE, ordinalRef(1))).build(),
                base.apply("c255-unspecified").addAssertions(sendOutcomes(RemoteProto.ClientOperationOutcome.CLIENT_OPERATION_OUTCOME_UNSPECIFIED, ordinalRef(2))).build())) {
            assertThat(refusedWith(() -> principal.scenarios.createRun(create.apply(bad)))).as(bad.getName()).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        }
        var acknowledged = sent("t", 0, 0, null, "a");
        var lost = sent("t", 0, 0, null, "a").clearOffset().setError("the broker did not answer");
        record Case(String name, RemoteProto.ClientOperationOutcome outcome, RemoteProto.ActorSentRecord.Builder record, RemoteProto.RunOutcomeKind want) {}
        for (var c : java.util.List.of(
                new Case("c255-acknowledged-as-required", MUST_ACKNOWLEDGE, acknowledged, RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_PASSED),
                new Case("c255-failed-where-acknowledgement-was-required", MUST_ACKNOWLEDGE, lost, RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED),
                new Case("c255-failed-as-expected", MUST_FAIL, lost, RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_PASSED),
                new Case("c255-acknowledged-where-failure-was-expected", MUST_FAIL, acknowledged, RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED))) {
            String id = runIdOf(principal.scenarios.createRun(create.apply(base.apply(c.name()).addAssertions(sendOutcomes(c.outcome(), ordinalRef(2))).build())));
            awaitPublished(id);
            backend.last().request();
            reportActorCompletion(id, RemoteProto.ActorCompletionReport.newBuilder().addAllCompleted(java.util.stream.Stream.of(1, 2, 3).map(n -> ordinalRef(n)).toList())
                    .addActors(RemoteProto.ActorObservation.newBuilder().setActor("writer")).addOperationReceipts(producedReceipt(2, "writer", c.record())).build());
            assertThat(awaitTerminal(id).getOutcome().getKind()).as(c.name()).isEqualTo(c.want());
        }
    }

    /** A plan with one exact Metadata request, to a wire actor, expecting the topic to exist with its one partition. */
    private static RemoteProto.ScenarioDefinition metadataDefinition(String name) {
        var plan = RemoteProto.ActorWorkload.newBuilder().setTopic("t")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("probe").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_WIRE))
                .addActions(boundAction("open-probe").setOpen(RemoteProto.ActorRef.newBuilder().setActor("probe")))
                .addActions(boundAction("ask").setWireMetadata(RemoteProto.ActorWireMetadata.newBuilder().setActor("probe").setTopic("t").setVersion(12).setTimeoutMillis(5000)))
                .addActions(boundAction("close-probe").setClose(RemoteProto.ActorRef.newBuilder().setActor("probe")));
        // what the answer must show is the definition's statement of it, never the request's: the topic exists, without error, with its one partition
        var answer = RemoteProto.ActionAnswer.newBuilder().setAction(idRef("ask")).setMetadata(RemoteProto.MetadataAnswer.newBuilder().setTopicError(0)
                .addPartitions(RemoteProto.MetadataPartitionExpectation.newBuilder().setPartition(0).setErrorCode(0)));
        return definition(name).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep())
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setActionAnswer(RemoteProto.ActionAnswerAssertion.newBuilder().addAnswers(answer)))
                .setWorkload(RemoteProto.WorkloadContract.newBuilder().setActorPlan(plan)).build();
    }

    private static RemoteProto.ActorCompletionReport metadataAnswer(int topicError, int... partitions) {
        var answer = RemoteProto.ActorWireMetadataObservation.newBuilder().setAction(idRef("ask")).setTopic("t").setTopicError(topicError).addBrokers(0);
        for (int p : partitions) answer.addPartitions(RemoteProto.MetadataPartitionObservation.newBuilder().setPartition(p).setErrorCode(0).setLeader(0).addReplicas(0));
        return RemoteProto.ActorCompletionReport.newBuilder().addActors(RemoteProto.ActorObservation.newBuilder().setActor("probe").addWireMetadata(answer)).build();
    }

    @Test
    void c254_anExactMetadataRequestIsHandedToABindingAsInputsOnlyAndTheAnswerItReportsIsJudgedAgainstWhatTheDefinitionStatesAndAnOmittedAnswerIsNeverAPass() {
        var declaration = RemoteProto.BindingDeclaration.newBuilder().addOperations("open").addOperations("wire_metadata").addOperations("close")
                .setImplementationName("metadata-probe").setImplementationVersion("1.0.0");
        java.util.function.Function<java.util.function.Function<RemoteProto.BindingInvoke, RemoteProto.ActorCompletionReport>, RemoteProto.Run> run = observe -> {
            String id = createBound("meta-" + java.util.UUID.randomUUID(), metadataDefinition("c254"), declaration);
            var consumer = attach(id, 1, "process-1");
            serve(consumer, new java.util.HashMap<>(), observe);
            return awaitTerminal(id);
        };
        // told what to ask and never what to expect: the expectation is not on the wire at all, not even that no error is expected
        var handed = new java.util.ArrayList<RemoteProto.ActorWireMetadata>();
        var matching = run.apply(invoke -> {
            if (!invoke.getRequest().hasWireMetadata()) return null;
            handed.add(invoke.getRequest().getWireMetadata());
            return metadataAnswer(0, 0);
        });
        assertThat(RUNS.isRunPass(matching)).as(matching.toString()).isTrue();
        assertThat(handed).hasSize(1);
        assertThat(handed.get(0).getTopic()).isEqualTo("t");
        assertThat(handed.get(0).getVersion()).isEqualTo(12);
        // the answer is required: a request the engine cannot tell from a skipped one is INVALID
        assertThat(run.apply(invoke -> null).getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
        // an answer that differs from what the definition states (another error for the topic, a partition the definition names that is missing, an extra one) is an honest
        // observation that fails the experiment: it is judged by the assertion and is neither admitted as a pass nor refused as an invalid report
        for (var wrong : java.util.List.of(metadataAnswer(3), metadataAnswer(0), metadataAnswer(0, 0, 1))) {
            assertThat(run.apply(invoke -> invoke.getRequest().hasWireMetadata() ? wrong : null).getOutcome().getKind()).as(wrong.toString())
                    .isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED);
        }
    }
    /** A plan whose one interval is {@code millis} of the host's clock: open, a bare wait, close. */
    private static RemoteProto.ScenarioDefinition intervalDefinition(String name, int millis) {
        var plan = RemoteProto.ActorWorkload.newBuilder().setTopic("t")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("writer").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_PRODUCER).setMaxInflight(1))
                .addActions(boundAction("open-writer").setOpen(writer()))
                .addActions(boundAction("settle").setWaitInterval(RemoteProto.ActorWaitInterval.newBuilder().setDurationMillis(millis)))
                .addActions(boundAction("close-writer").setClose(writer()));
        return definition(name).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep())
                .setWorkload(RemoteProto.WorkloadContract.newBuilder().setActorPlan(plan)).build();
    }

    @Test
    void c256_aCompletionOfAWorkloadTheConsumerRanItselfIsRefusedUntilTheIntervalsOfItsPlanHavePassedOnTheHostsClockWhateverItReports() {
        java.util.function.BiFunction<String, RemoteProto.ScenarioDefinition, String> start = (key, definition) -> {
            var request = RemoteProto.CreateRunRequest.newBuilder().setIdempotencyKey(key).setDefinition(definition).setTarget(target("scripted")).addAllRequiredFeatures(hostFeatures())
                    .setActorBinding(RemoteProto.ActorBinding.newBuilder().setClientProfile("scripted-native"));
            String id = runIdOf(principal.scenarios.createRun(request.build()));
            awaitPublished(id);
            backend.last().request();
            return id;
        };
        var completion = RemoteProto.ActorCompletionReport.newBuilder().addAllCompleted(java.util.stream.Stream.of("open-writer", "settle", "close-writer").map(n -> idRef(n)).toList())
                .addActors(RemoteProto.ActorObservation.newBuilder().setActor("writer")).build();

        // a plan that declares a minute: the consumer says it is done at once, which no clock can make true. Refused, the run unchanged and still waiting.
        String early = start.apply("c255-early", intervalDefinition("c255-early", 60_000));
        assertThat(refusedWith(() -> reportActorCompletion(early, completion))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(getRun(early).getState()).as("a refused completion changes nothing").isNotEqualTo(RemoteProto.RunState.RUN_STATE_TERMINAL);
        assertThat(refusedWith(() -> reportActorCompletion(early, completion))).as("and the same claim is refused again").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        cancel(early);
        assertThat(awaitTerminal(early).getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_CANCELLED);

        // the same claim, once the declared time has really passed since the workload was activated, is admitted: the obligation is time, not the report
        String later = start.apply("c255-later", intervalDefinition("c255-later", 100));
        outwait(110);
        reportActorCompletion(later, completion);
        assertThat(RUNS.isRunPass(awaitTerminal(later))).isTrue();
    }

    @Test
    void c257_aBareWaitIsPerformedByTheHostAndNeverHandedToTheConsumerAndAnObservationIntervalThatTheConsumerReturnsFromEarlyIsInvalidHoweverItReportsItsElapsedTime() {
        // a wait is the engine's: the consumer declares only the operations of the plan it performs, is invoked for them alone, and the run passes
        var declaration = RemoteProto.BindingDeclaration.newBuilder().addOperations("open").addOperations("close").setImplementationName("order-publisher").setImplementationVersion("1.0.0");
        String waiting = createBound("c256-wait", intervalDefinition("c256-wait", 150), declaration);
        var handed = serve(attach(waiting, 1, "process-1"), new java.util.HashMap<>(), invoke -> null);
        assertThat(handed.stream().map(RemoteProto.BindingInvoke::getInvocationId).map(id -> id.replaceAll("^[^/]*/", "")).toList()).containsExactly("open-writer", "close-writer");
        assertThat(RUNS.isRunPass(awaitTerminal(waiting))).isTrue();

        // an observation interval is the consumer's to perform and the host's to measure: a consumer that says it observed for a minute and returned at once is INVALID
        var plan = RemoteProto.ActorWorkload.newBuilder().setTopic("t")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("writer").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_PRODUCER).setMaxInflight(1))
                .addActions(boundAction("open-writer").setOpen(writer()))
                .addActions(boundAction("queue").setQueueProduce(RemoteProto.ActorProduce.newBuilder().setActor("writer")
                        .addRecords(RemoteProto.ActorRecordInput.newBuilder().setValue("a").setPartition(RemoteProto.WorkloadPartition.newBuilder().setFixed(0)))))
                .addActions(boundAction("quiet").setNoAcks(RemoteProto.ActorWait.newBuilder().setActor("writer").setTimeoutMillis(60_000)))
                .addActions(boundAction("acks").setAwaitAcks(RemoteProto.ActorWait.newBuilder().setActor("writer").setTimeoutMillis(5_000)))
                .addActions(boundAction("close-writer").setClose(writer()));
        var definition = definition("c256-quiet").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep())
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setActionAnswer(RemoteProto.ActionAnswerAssertion.newBuilder()
                        .addAnswers(RemoteProto.ActionAnswer.newBuilder().setAction(idRef("quiet")).setNoCompletion(RemoteProto.ActionOutcomeAnswer.getDefaultInstance()))))
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setClientOperation(RemoteProto.ClientOperationAssertion.newBuilder()
                        .addOperations(RemoteProto.ClientOperationExpectation.newBuilder().setAction(idRef("acks")).setOutcome(MUST_ACKNOWLEDGE))))
                .setWorkload(RemoteProto.WorkloadContract.newBuilder().setActorPlan(plan)).build();
        var quietDeclaration = RemoteProto.BindingDeclaration.newBuilder().addOperations("open").addOperations("queue_produce").addOperations("no_acks").addOperations("await_acks")
                .addOperations("close").setImplementationName("order-publisher").setImplementationVersion("1.0.0");
        String impatient = createBound("c256-impatient", definition, quietDeclaration);
        serve(attach(impatient, 1, "process-1"), new java.util.HashMap<>(), invoke -> {
            if (!invoke.getRequest().hasNoAcks()) return null;
            // the receipt of the quiet interval, with the full minute claimed: the claim is not the obligation
            return RemoteProto.ActorCompletionReport.newBuilder().addControlReceipts(RemoteProto.ActorControlReceipt.newBuilder().setAction(idRef("quiet"))
                    .setQuiet(RemoteProto.ActorQuietCallbacks.newBuilder().setActor("writer").setElapsedNanos(60_000_000_000L).setCompletions(0))).build();
        });
        var invalid = awaitTerminal(impatient);
        assertThat(invalid.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
        assertThat(RUNS.isRunPass(invalid)).isFalse();
        assertThat(invalid.getOutcome().getDetail()).contains("an elapsed-time obligation is measured by the engine");
    }

    // ---- S14: the receipts of the transaction lifecycle, judged apart from admitting them ----

    private static final RemoteProto.WorkloadActor.Builder TX_WRITER = RemoteProto.WorkloadActor.newBuilder().setId("w")
            .setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_TRANSACTIONAL_PRODUCER).setTransactionalId("tx-c258");

    /** Open, begin, one Produce, commit (or abort), close: every action carries the id the caller gave it, or the frozen id of its position when {@code named} is false. */
    private static RemoteProto.ActorWorkload transactionPlan(boolean named, boolean commit) {
        var positions = List.of("open-w", "begin", "send", "end", "close-w");
        java.util.function.Function<String, RemoteProto.ActorAction.Builder> action = id -> named ? boundAction(id) : boundAction("#" + (positions.indexOf(id) + 1));
        var w = RemoteProto.ActorRef.newBuilder().setActor("w");
        return RemoteProto.ActorWorkload.newBuilder().setTopic("t").addActors(TX_WRITER)
                .addActions(action.apply("open-w").setOpen(w))
                .addActions(action.apply("begin").setBeginTransaction(w))
                .addActions(action.apply("send").setProduce(RemoteProto.ActorProduce.newBuilder().setActor("w").setTimeoutMillis(5000)
                        .addRecords(RemoteProto.ActorRecordInput.newBuilder().setValue("a").setPartition(RemoteProto.WorkloadPartition.newBuilder().setFixed(0)))))
                .addActions(action.apply("end").setEndTransaction(RemoteProto.ActorEndTransaction.newBuilder().setActor("w").setCommit(commit).setTimeoutMillis(5000)))
                .addActions(action.apply("close-w").setClose(w)).build();
    }

    private static RemoteProto.ActionRef txRef(boolean named, int ordinal, String id) { return named ? idRef(id) : ordinalRef(ordinal); }

    /** The one assertion that states what the plan's sends and transaction operations must have done. */
    private static RemoteProto.ScenarioAssertion txOutcomes(boolean named, RemoteProto.ClientOperationOutcome begin, RemoteProto.ClientOperationOutcome end) {
        return RemoteProto.ScenarioAssertion.newBuilder().setClientOperation(RemoteProto.ClientOperationAssertion.newBuilder()
                .addOperations(RemoteProto.ClientOperationExpectation.newBuilder().setAction(txRef(named, 2, "begin")).setOutcome(begin))
                .addOperations(RemoteProto.ClientOperationExpectation.newBuilder().setAction(txRef(named, 3, "send")).setOutcome(MUST_ACKNOWLEDGE))
                .addOperations(RemoteProto.ClientOperationExpectation.newBuilder().setAction(txRef(named, 4, "end")).setOutcome(end))).build();
    }

    private static RemoteProto.ActorHeldIdentity.Builder held(long producer, int epoch) { return RemoteProto.ActorHeldIdentity.newBuilder().setProducerId(producer).setEpoch(epoch); }

    private static RemoteProto.ActorClientOperationReceipt.Builder beganReceipt(boolean named, String actor, RemoteProto.ActorHeldIdentity.Builder identity, String error) {
        var begin = RemoteProto.ActorBeginReceipt.newBuilder().setActor(actor).setError(error);
        if (identity != null) begin.setIdentity(identity);
        return RemoteProto.ActorClientOperationReceipt.newBuilder().setAction(txRef(named, 2, "begin")).setBegin(begin);
    }

    private static RemoteProto.ActorClientOperationReceipt.Builder endedReceipt(boolean named, String actor, boolean commit, RemoteProto.ActorHeldIdentity.Builder identity, String error) {
        var end = RemoteProto.ActorEndReceipt.newBuilder().setActor(actor).setCommit(commit).setError(error);
        if (identity != null) end.setIdentity(identity);
        return RemoteProto.ActorClientOperationReceipt.newBuilder().setAction(txRef(named, 4, "end")).setEnd(end);
    }

    private static RemoteProto.ActorClientOperationReceipt.Builder sentReceipt(boolean named) {
        return producedReceipt(3, "w", sent("t", 0, 0, null, "a")).setAction(txRef(named, 3, "send"));
    }

    private RemoteProto.ScenarioDefinition.Builder transactionDefinition(String name, RemoteProto.ScenarioAssertion... assertions) {
        var definition = definition(name).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep())
                .setWorkload(RemoteProto.WorkloadContract.newBuilder().setActorPlan(transactionPlan(false, true)));
        for (var assertion : assertions) definition.addAssertions(assertion);
        return definition;
    }

    private String startTransactionRun(String key, RemoteProto.ScenarioDefinition definition, java.util.Collection<String> features) {
        var request = RemoteProto.CreateRunRequest.newBuilder().setIdempotencyKey(key).setDefinition(definition).setTarget(target("scripted")).addAllRequiredFeatures(features)
                .setActorBinding(RemoteProto.ActorBinding.newBuilder().setClientProfile("scripted-native")).build();
        String id = runIdOf(principal.scenarios.createRun(request));
        awaitPublished(id);
        backend.last().request();
        return id;
    }

    private RemoteProto.ActorCompletionReport transactionCompletion(RemoteProto.ActorClientOperationReceipt.Builder... receipts) {
        var report = RemoteProto.ActorCompletionReport.newBuilder().addAllCompleted(java.util.stream.Stream.of(1, 2, 3, 4, 5).map(n -> ordinalRef(n)).toList())
                .addActors(RemoteProto.ActorObservation.newBuilder().setActor("w"));
        for (var r : receipts) report.addOperationReceipts(r);
        return report.build();
    }

    @Test
    void c258_theOperationsThatMoveATransactionReportTheTransitionTheClientMadeAndAnOperationWithNoReceiptOrAReceiptThatContradictsThePlanIsRefusedAndNeverAPass() {
        var definition = transactionDefinition("c258", txOutcomes(false, MUST_ACKNOWLEDGE, MUST_ACKNOWLEDGE)).build();
        String id = startTransactionRun("c258-run", definition, hostFeatures());
        var began = beganReceipt(false, "w", held(7, 0), "");
        var ended = endedReceipt(false, "w", true, held(7, 0), "");
        var sentOne = sentReceipt(false);
        // a completion that says only that the operations were performed, or that omits the begin or the end, is a skipped operation
        assertThat(refusedWith(() -> reportActorCompletion(id, transactionCompletion()))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> reportActorCompletion(id, transactionCompletion(sentOne, ended)))).as("no begin").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> reportActorCompletion(id, transactionCompletion(began, sentOne)))).as("no end").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(getRun(id).getState()).as("a refused report changes nothing").isNotEqualTo(RemoteProto.RunState.RUN_STATE_TERMINAL);
        // a receipt that is not for the operation it answers, or that contradicts the order or the identity of its client
        for (var bad : java.util.List.of(
                java.util.List.of(beganReceipt(false, "intruder", held(7, 0), ""), sentOne, ended),
                java.util.List.of(began, sentOne, endedReceipt(false, "w", false, held(7, 0), "")),
                java.util.List.of(beganReceipt(false, "w", null, "the producer was fenced"), sentOne, ended),
                java.util.List.of(began, sentOne, endedReceipt(false, "w", true, held(8, 0), "")),
                java.util.List.of(beganReceipt(false, "w", held(7, 3), ""), sentOne, endedReceipt(false, "w", true, held(7, 2), "")),
                java.util.List.of(beganReceipt(false, "w", held(7, 0), "the producer was fenced"), sentOne, ended))) {
            assertThat(refusedWith(() -> reportActorCompletion(id, transactionCompletion(bad.toArray(new RemoteProto.ActorClientOperationReceipt.Builder[0])))))
                    .as(bad.toString()).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        }
        // the exact transitions are admitted, with or without an identity, and the run passes
        reportActorCompletion(id, transactionCompletion(began, sentOne, ended));
        assertThat(RUNS.isRunPass(awaitTerminal(id))).isTrue();
        String unexposed = startTransactionRun("c258-unexposed", definition, hostFeatures());
        reportActorCompletion(unexposed, transactionCompletion(beganReceipt(false, "w", null, ""), sentOne, endedReceipt(false, "w", true, null, "")));
        assertThat(RUNS.isRunPass(awaitTerminal(unexposed))).as("a client that exposes no identity reports none").isTrue();
        // a failed transition is the client's honest observation: admitted (here a commit the client saw refused, after a begin that completed)
        String refused = startTransactionRun("c258-refused", definition, hostFeatures());
        reportActorCompletion(refused, transactionCompletion(began, sentOne, endedReceipt(false, "w", true, null, "the transaction coordinator was not available")));
        assertThat(awaitTerminal(refused).getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED);
        // a client that does not list the feature cannot create the run: the receipts are part of what it must be able to send
        var withoutFeature = RemoteProto.CreateRunRequest.newBuilder().setIdempotencyKey("c258-nofeature").setDefinition(definition).setTarget(target("scripted"))
                .addAllRequiredFeatures(hostFeatures().stream().filter(f -> !f.equals("scenario.transaction-receipts.v1")).toList())
                .setActorBinding(RemoteProto.ActorBinding.newBuilder().setClientProfile("scripted-native")).build();
        assertThat(refusedWith(() -> principal.scenarios.createRun(withoutFeature))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
    }

    @Test
    void c259_aDefinitionStatesWhatEachTransactionOperationMustHaveDoneAndTheEngineJudgesTheReceiptAgainstItAndADefinitionThatDoesNotIsRefused() {
        // a definition that moves a transaction but does not say what each transaction operation must have done is refused before anything is provisioned
        var sendsOnly = RemoteProto.ScenarioAssertion.newBuilder().setClientOperation(RemoteProto.ClientOperationAssertion.newBuilder()
                .addOperations(RemoteProto.ClientOperationExpectation.newBuilder().setAction(ordinalRef(3)).setOutcome(MUST_ACKNOWLEDGE))).build();
        var naming = RemoteProto.ScenarioAssertion.newBuilder().setClientOperation(RemoteProto.ClientOperationAssertion.newBuilder()
                .addOperations(RemoteProto.ClientOperationExpectation.newBuilder().setAction(ordinalRef(1)).setOutcome(MUST_ACKNOWLEDGE))
                .addOperations(RemoteProto.ClientOperationExpectation.newBuilder().setAction(ordinalRef(2)).setOutcome(MUST_ACKNOWLEDGE))
                .addOperations(RemoteProto.ClientOperationExpectation.newBuilder().setAction(ordinalRef(3)).setOutcome(MUST_ACKNOWLEDGE))
                .addOperations(RemoteProto.ClientOperationExpectation.newBuilder().setAction(ordinalRef(4)).setOutcome(MUST_ACKNOWLEDGE))).build();
        for (var bad : java.util.List.of(transactionDefinition("c259-unstated").build(), transactionDefinition("c259-sends-only", sendsOnly).build(),
                transactionDefinition("c259-names-an-open", naming).build())) {
            var request = RemoteProto.CreateRunRequest.newBuilder().setIdempotencyKey(bad.getName()).setDefinition(bad).setTarget(target("scripted")).addAllRequiredFeatures(hostFeatures())
                    .setActorBinding(RemoteProto.ActorBinding.newBuilder().setClientProfile("scripted-native")).build();
            assertThat(refusedWith(() -> principal.scenarios.createRun(request))).as(bad.getName()).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        }
        var began = beganReceipt(false, "w", held(7, 0), "");
        var completed = endedReceipt(false, "w", true, held(7, 0), "");
        var refused = endedReceipt(false, "w", true, null, "the transaction coordinator was not available");
        record Case(String name, RemoteProto.ClientOperationOutcome end, RemoteProto.ActorClientOperationReceipt.Builder ended, RemoteProto.RunOutcomeKind want) {}
        for (var c : java.util.List.of(
                new Case("c259-completed-as-required", MUST_ACKNOWLEDGE, completed, RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_PASSED),
                new Case("c259-refused-where-completion-was-required", MUST_ACKNOWLEDGE, refused, RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED),
                new Case("c259-refused-as-expected", MUST_FAIL, refused, RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_PASSED),
                new Case("c259-completed-where-refusal-was-expected", MUST_FAIL, completed, RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED))) {
            String id = startTransactionRun(c.name(), transactionDefinition(c.name(), txOutcomes(false, MUST_ACKNOWLEDGE, c.end())).build(), hostFeatures());
            reportActorCompletion(id, transactionCompletion(began, sentReceipt(false), c.ended()));
            var terminal = awaitTerminal(id);
            assertThat(terminal.getOutcome().getKind()).as(c.name()).isEqualTo(c.want());
            if (c.want() == RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED) assertThat(terminal.getOutcome().getDetail()).as("names what the client saw or did").isNotBlank();
        }
    }

    @Test
    void c260_theOperationsThatMoveATransactionAreHandedToABindingAsInputsOnlyAndTheTransitionItReportsIsAdmittedOneActionAtATimeAndAnOmittedOrContradictingReceiptIsInvalid() {
        var declaration = RemoteProto.BindingDeclaration.newBuilder().addOperations("open").addOperations("begin_transaction").addOperations("produce").addOperations("end_transaction")
                .addOperations("close").setImplementationName("order-publisher").setImplementationVersion("1.0.0");
        var definition = definition("c260").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep())
                .setWorkload(RemoteProto.WorkloadContract.newBuilder().setActorPlan(transactionPlan(true, true))).addAssertions(txOutcomes(true, MUST_ACKNOWLEDGE, MUST_ACKNOWLEDGE)).build();
        java.util.function.Function<java.util.function.Function<RemoteProto.BindingInvoke, RemoteProto.ActorCompletionReport>, RemoteProto.Run> run = observe -> {
            String id = createBound("tx-" + java.util.UUID.randomUUID(), definition, declaration);
            serve(attach(id, 1, "process-1"), new java.util.HashMap<>(), observe);
            return awaitTerminal(id);
        };
        java.util.function.Function<RemoteProto.ActorClientOperationReceipt.Builder, RemoteProto.ActorCompletionReport> only = r -> RemoteProto.ActorCompletionReport.newBuilder().addOperationReceipts(r).build();
        java.util.function.Function<RemoteProto.BindingInvoke, RemoteProto.ActorCompletionReport> honest = invoke -> {
            var request = invoke.getRequest();
            if (request.hasBeginTransaction()) return only.apply(beganReceipt(true, "w", held(7, 0), ""));
            if (request.hasProduce()) return only.apply(sentReceipt(true));
            if (request.hasEndTransaction()) return only.apply(endedReceipt(true, "w", request.getEndTransaction().getCommit(), held(7, 1), ""));
            return null;
        };
        // handed the inputs of each transaction operation (the actor, the resolution and its bounds) and nothing to be told apart from an expectation
        var handed = new java.util.ArrayList<RemoteProto.ActorAction>();
        var passed = run.apply(invoke -> { handed.add(invoke.getRequest()); return honest.apply(invoke); });
        assertThat(RUNS.isRunPass(passed)).as(passed.toString()).isTrue();
        assertThat(handed.stream().filter(RemoteProto.ActorAction::hasBeginTransaction).map(a -> a.getBeginTransaction().getActor())).containsExactly("w");
        assertThat(handed.stream().filter(RemoteProto.ActorAction::hasEndTransaction).map(a -> a.getEndTransaction().getCommit())).containsExactly(true);
        // a begin it never reported, or a commit reported as an abort, is not the transition of the plan: INVALID, never a pass
        assertThat(run.apply(invoke -> invoke.getRequest().hasBeginTransaction() ? null : honest.apply(invoke)).getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
        assertThat(run.apply(invoke -> invoke.getRequest().hasEndTransaction() ? only.apply(endedReceipt(true, "w", false, held(7, 1), "")) : honest.apply(invoke)).getOutcome().getKind())
                .isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
        // a commit the client saw refused is admitted and judged: the definition requires it to complete, so the run is FAILED
        var refused = run.apply(invoke -> invoke.getRequest().hasEndTransaction() ? only.apply(endedReceipt(true, "w", true, null, "the transaction coordinator was not available")) : honest.apply(invoke));
        assertThat(refused.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED);
    }

    // ---- S17: addressing more than one topic ----

    /** A plan whose second send addresses {@code second} (empty is the primary topic), over a cluster that declares {@code t} and {@code audit}. */
    private RemoteProto.ScenarioDefinition.Builder multiTopicDefinition(String name, String second) {
        var plan = RemoteProto.ActorWorkload.newBuilder().setTopic("t")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("writer").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_PRODUCER).setMaxInflight(1))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setOpen(RemoteProto.ActorRef.newBuilder().setActor("writer")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#2").setProduce(RemoteProto.ActorProduce.newBuilder().setActor("writer")
                        .addRecords(RemoteProto.ActorRecordInput.newBuilder().setValue("a").setPartition(RemoteProto.WorkloadPartition.newBuilder().setFixed(0)))))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#3").setProduce(RemoteProto.ActorProduce.newBuilder().setActor("writer").setTopic(second)
                        .addRecords(RemoteProto.ActorRecordInput.newBuilder().setValue("b").setPartition(RemoteProto.WorkloadPartition.newBuilder().setFixed(1)))))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#4").setClose(RemoteProto.ActorRef.newBuilder().setActor("writer")));
        var definition = definition(name).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep())
                .setWorkload(RemoteProto.WorkloadContract.newBuilder().setActorPlan(plan)).addAssertions(sendOutcomes(MUST_ACKNOWLEDGE, ordinalRef(2), ordinalRef(3)));
        definition.getClusterBuilder().addTopics(RemoteProto.TopicSpec.newBuilder().setName("audit").setPartitions(2));
        return definition;
    }

    @Test
    void c261_aDataAddressingActionNamesItsTopicAndTheReceiptOfASendIsAdmittedOnlyForTheTopicItAddressedWhileAnUndeclaredTopicOrAnotherSpellingOfThePrimaryIsRefused() {
        assertThat(hostFeatures()).contains("scenario.topic-addressing.v1");
        java.util.function.Function<RemoteProto.ScenarioDefinition, RemoteProto.CreateRunRequest> create = d -> RemoteProto.CreateRunRequest.newBuilder().setIdempotencyKey(d.getName())
                .setDefinition(d).setTarget(target("scripted")).addAllRequiredFeatures(hostFeatures()).setActorBinding(RemoteProto.ActorBinding.newBuilder().setClientProfile("scripted-native")).build();
        // a topic the cluster does not declare is refused, and so is the primary topic under another spelling: a definition says what it addresses one way
        assertThat(refusedWith(() -> principal.scenarios.createRun(create.apply(multiTopicDefinition("c261-undeclared", "ghost").build())))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> principal.scenarios.createRun(create.apply(multiTopicDefinition("c261-primary", "t").build())))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        var definition = multiTopicDefinition("c261", "audit").build();
        java.util.function.Function<String, String> start = key -> {
            String id = runIdOf(principal.scenarios.createRun(create.apply(definition.toBuilder().setName(key).build())));
            awaitPublished(id);
            backend.last().request();
            return id;
        };
        java.util.function.BiFunction<RemoteProto.ActorSentRecord.Builder, RemoteProto.ActorSentRecord.Builder, RemoteProto.ActorCompletionReport> complete = (first, second) ->
                RemoteProto.ActorCompletionReport.newBuilder().addAllCompleted(java.util.stream.Stream.of(1, 2, 3, 4).map(n -> ordinalRef(n)).toList())
                        .addActors(RemoteProto.ActorObservation.newBuilder().setActor("writer"))
                        .addOperationReceipts(producedReceipt(2, "writer", first)).addOperationReceipts(producedReceipt(3, "writer", second)).build();
        String run = start.apply("c261-wrong-topic");
        // the audit send reported as acknowledged on the primary topic is another topic's evidence: refused, and the run is unchanged
        assertThat(refusedWith(() -> reportActorCompletion(run, complete.apply(sent("t", 0, 0, null, "a"), sent("t", 1, 0, null, "b"))))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        // ... and so is the primary send reported on the audit topic
        assertThat(refusedWith(() -> reportActorCompletion(run, complete.apply(sent("audit", 0, 0, null, "a"), sent("audit", 1, 0, null, "b"))))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(getRun(run).getState()).as("a refused report changes nothing").isNotEqualTo(RemoteProto.RunState.RUN_STATE_TERMINAL);
        // each send reported on its own topic is admitted and the run passes
        reportActorCompletion(run, complete.apply(sent("t", 0, 0, null, "a"), sent("audit", 1, 0, null, "b")));
        assertThat(RUNS.isRunPass(awaitTerminal(run))).isTrue();
        // a client that does not list the feature cannot create the run: a host without it would send to the wrong topic
        var withoutFeature = create.apply(definition.toBuilder().setName("c261-nofeature").build()).toBuilder().clearRequiredFeatures()
                .addAllRequiredFeatures(hostFeatures().stream().filter(f -> !f.equals("scenario.topic-addressing.v1")).toList()).build();
        assertThat(refusedWith(() -> principal.scenarios.createRun(withoutFeature))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
    }

    // ---- S23: one acknowledgement receipt for a synchronous and a queued send ----

    /**
     * A plan that queues one record to the primary topic and one to {@code second} (empty is the primary topic), drains both with one await ({@code #4}) and states what the
     * await must have shown with {@code statedFor} (by default the await itself), over a cluster that declares {@code t} and {@code audit}.
     */
    private RemoteProto.ScenarioDefinition.Builder queuedDefinition(String name, String second, RemoteProto.ActionRef statedFor) {
        var plan = RemoteProto.ActorWorkload.newBuilder().setTopic("t")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("writer").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_PRODUCER).setMaxInflight(1))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setOpen(RemoteProto.ActorRef.newBuilder().setActor("writer")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#2").setQueueProduce(RemoteProto.ActorProduce.newBuilder().setActor("writer")
                        .addRecords(RemoteProto.ActorRecordInput.newBuilder().setValue("a").setPartition(RemoteProto.WorkloadPartition.newBuilder().setFixed(0)))))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#3").setQueueProduce(RemoteProto.ActorProduce.newBuilder().setActor("writer").setTopic(second)
                        .addRecords(RemoteProto.ActorRecordInput.newBuilder().setValue("b").setPartition(RemoteProto.WorkloadPartition.newBuilder().setFixed(1)))))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#4").setAwaitAcks(RemoteProto.ActorWait.newBuilder().setActor("writer").setTimeoutMillis(5_000)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#5").setClose(RemoteProto.ActorRef.newBuilder().setActor("writer")));
        var definition = definition(name).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).setWorkload(RemoteProto.WorkloadContract.newBuilder().setActorPlan(plan));
        if (statedFor != null) definition.addAssertions(sendOutcomes(MUST_ACKNOWLEDGE, statedFor));
        definition.getClusterBuilder().addTopics(RemoteProto.TopicSpec.newBuilder().setName("audit").setPartitions(2));
        return definition;
    }

    /**
     * #525, S23: the records a queue holds are acknowledged by the receipt of the await that drains them, the one receipt every send has, and the outcome the experiment
     * requires of them is the definition's own statement about the await. A definition that omits the statement, or states it for the queue operation, is refused before any
     * run; a queue names its topic like a Produce; and a receipt is admitted only when it answers exactly the records queued, in the order queued, each on its own topic.
     */
    @Test
    void c293_theRecordsAQueueHoldsAreAcknowledgedByTheReceiptOfTheAwaitThatDrainsThemAndAnOmittedPartialOrMisattributedReceiptIsRefusedNeverAPass() {
        assertThat(hostFeatures()).contains("scenario.client-operation-receipts.v1", "scenario.topic-addressing.v1");
        java.util.function.Function<RemoteProto.ScenarioDefinition, RemoteProto.CreateRunRequest> create = d -> RemoteProto.CreateRunRequest.newBuilder().setIdempotencyKey(d.getName())
                .setDefinition(d).setTarget(target("scripted")).addAllRequiredFeatures(hostFeatures()).setActorBinding(RemoteProto.ActorBinding.newBuilder().setClientProfile("scripted-native")).build();
        // the definition-time refusals: a topic the cluster does not declare, the primary topic under a second spelling, no statement of what the drain must have shown, and a
        // statement about the operation that queued instead of the one that drains
        assertThat(refusedWith(() -> principal.scenarios.createRun(create.apply(queuedDefinition("c293-undeclared", "ghost", ordinalRef(4)).build())))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> principal.scenarios.createRun(create.apply(queuedDefinition("c293-primary", "t", ordinalRef(4)).build())))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> principal.scenarios.createRun(create.apply(queuedDefinition("c293-omitted", "audit", null).build())))).as("the drain's outcome is not stated")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        assertThat(refusedWith(() -> principal.scenarios.createRun(create.apply(queuedDefinition("c293-queue", "audit", ordinalRef(2)).build())))).as("the statement names the queue operation")
                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);

        java.util.function.Function<String, String> start = key -> {
            String id = runIdOf(principal.scenarios.createRun(create.apply(queuedDefinition(key, "audit", ordinalRef(4)).build())));
            awaitPublished(id);
            backend.last().request();
            return id;
        };
        java.util.function.Function<RemoteProto.ActorClientOperationReceipt.Builder[], RemoteProto.ActorCompletionReport> complete = receipts -> {
            var report = RemoteProto.ActorCompletionReport.newBuilder().addAllCompleted(java.util.stream.Stream.of(1, 2, 3, 4, 5).map(n -> ordinalRef(n)).toList())
                    .addActors(RemoteProto.ActorObservation.newBuilder().setActor("writer"));
            for (var r : receipts) report.addOperationReceipts(r);
            return report.build();
        };
        var orders = sent("t", 0, 0, null, "a");
        var audit = sent("audit", 1, 0, null, "b");
        String run = start.apply("c293-run");
        java.util.function.Consumer<RemoteProto.ActorClientOperationReceipt.Builder[]> refused = receipts ->
                assertThat(refusedWith(() -> reportActorCompletion(run, complete.apply(receipts)))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        // an omitted drain (no receipt at all), a partial one, one with an extra record, and the drain reported for the queue operation, are refused and change nothing
        refused.accept(new RemoteProto.ActorClientOperationReceipt.Builder[0]);
        refused.accept(new RemoteProto.ActorClientOperationReceipt.Builder[] {producedReceipt(4, "writer", orders)});
        refused.accept(new RemoteProto.ActorClientOperationReceipt.Builder[] {producedReceipt(4, "writer", orders, audit, audit)});
        refused.accept(new RemoteProto.ActorClientOperationReceipt.Builder[] {producedReceipt(2, "writer", orders, audit)});
        // the audit record acknowledged on the primary topic, the records out of the order they were queued in, the wrong actor, and a duplicate receipt are refused
        refused.accept(new RemoteProto.ActorClientOperationReceipt.Builder[] {producedReceipt(4, "writer", orders, sent("t", 1, 0, null, "b"))});
        refused.accept(new RemoteProto.ActorClientOperationReceipt.Builder[] {producedReceipt(4, "writer", audit, orders)});
        refused.accept(new RemoteProto.ActorClientOperationReceipt.Builder[] {producedReceipt(4, "other", orders, audit)});
        refused.accept(new RemoteProto.ActorClientOperationReceipt.Builder[] {producedReceipt(4, "writer", orders, audit), producedReceipt(4, "writer", orders, audit)});
        // a record that was never attempted cannot claim the offset it was acknowledged at, and cannot have failed with no error
        refused.accept(new RemoteProto.ActorClientOperationReceipt.Builder[] {producedReceipt(4, "writer", orders, audit.clone().setNotAttempted(true))});
        refused.accept(new RemoteProto.ActorClientOperationReceipt.Builder[] {producedReceipt(4, "writer", orders, sent("audit", 1, 0, null, "b").clearOffset().setNotAttempted(true))});
        assertThat(getRun(run).getState()).as("a refused report changes nothing").isNotEqualTo(RemoteProto.RunState.RUN_STATE_TERMINAL);
        // the drain of both topics, each record on its own topic, is admitted and the run passes
        reportActorCompletion(run, complete.apply(new RemoteProto.ActorClientOperationReceipt.Builder[] {producedReceipt(4, "writer", orders, audit)}));
        assertThat(RUNS.isRunPass(awaitTerminal(run))).isTrue();
        // a record the client saw refused is an honest observation: admitted, and judged by the statement the definition made (it required the acknowledgement), so the run FAILS
        String failing = start.apply("c293-failed");
        var refusedSend = RemoteProto.ActorSentRecord.newBuilder().setTopic("t").setPartition(0).setValue("a").setError("org.apache.kafka.common.errors.TimeoutException");
        var skipped = RemoteProto.ActorSentRecord.newBuilder().setTopic("audit").setPartition(1).setValue("b").setError("org.apache.kafka.common.errors.TimeoutException").setNotAttempted(true);
        reportActorCompletion(failing, complete.apply(new RemoteProto.ActorClientOperationReceipt.Builder[] {producedReceipt(4, "writer", refusedSend, skipped)}));
        assertThat(awaitTerminal(failing).getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED);
    }

    @Test
    void c277_aRemoteBindingPerformsAPollAndItsReceiptIsAdmittedForThatPollAloneAndNeverAsAnotherPollsOrAsNoneAtAll() {
        var declaration = RemoteProto.BindingDeclaration.newBuilder().addOperations("open").addOperations("produce").addOperations("close").addOperations("open_direct_consumer")
                .addOperations("poll_records").setImplementationName("poller").setImplementationVersion("1.0.0");
        var partitionZero = RemoteProto.WorkloadPartition.newBuilder().setFixed(0);
        var plan = RemoteProto.ActorWorkload.newBuilder().setTopic("t")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("writer").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_PRODUCER).setMaxInflight(1))
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("reader").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_DIRECT_CONSUMER))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setOpen(RemoteProto.ActorRef.newBuilder().setActor("writer")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#2").setProduce(RemoteProto.ActorProduce.newBuilder().setActor("writer")
                        .addRecords(RemoteProto.ActorRecordInput.newBuilder().setValue("a").setPartition(partitionZero))))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#3").setOpenDirectConsumer(RemoteProto.ActorOpenDirectConsumer.newBuilder().setActor("reader")
                        .addPartitions(RemoteProto.DirectPartitionPosition.newBuilder().setPartition(0).setOffset(0)).setReset(RemoteProto.DirectResetPolicy.DIRECT_RESET_POLICY_EARLIEST)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#4").setPollRecords(RemoteProto.ActorPollRecords.newBuilder().setActor("reader").setStopAfterRecords(1).setTimeoutMillis(30000)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#5").setClose(RemoteProto.ActorRef.newBuilder().setActor("reader")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#6").setClose(RemoteProto.ActorRef.newBuilder().setActor("writer")));
        var polled = RemoteProto.ScenarioAssertion.newBuilder().setActionAnswer(RemoteProto.ActionAnswerAssertion.newBuilder().addAnswers(RemoteProto.ActionAnswer.newBuilder()
                .setAction(ordinalRef(4)).setPolled(RemoteProto.PolledAnswer.newBuilder().setExact(RemoteProto.PolledRecords.newBuilder()
                        .addRecords(RemoteProto.DirectOffsetValue.newBuilder().setPartition(0).setOffset(0).setValue("a")))))).build();
        var definition = definition("c277").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep())
                .setWorkload(RemoteProto.WorkloadContract.newBuilder().setActorPlan(plan)).addAssertions(sendOutcomes(MUST_ACKNOWLEDGE, ordinalRef(2))).addAssertions(polled).build();
        java.util.function.Function<java.util.function.Function<RemoteProto.BindingInvoke, RemoteProto.ActorCompletionReport>, RemoteProto.Run> run = observe -> {
            String id = createBound("poll-" + java.util.UUID.randomUUID(), definition, declaration);
            serve(attach(id, 1, "process-1"), new java.util.HashMap<>(), observe);
            return awaitTerminal(id);
        };
        java.util.function.BiFunction<RemoteProto.BindingInvoke, String, RemoteProto.ActorCompletionReport> observed = (invoke, pollReceiptFor) -> {
            if (invoke.getRequest().hasProduce())
                return RemoteProto.ActorCompletionReport.newBuilder().addOperationReceipts(producedReceipt(0, "writer", sent("t", 0, 0, null, "a")).setAction(invoke.getAction())).build();
            if (!invoke.getRequest().hasPollRecords()) return null;
            var poll = RemoteProto.ActorNativePollObservation.newBuilder().setAction(pollReceiptFor == null ? invoke.getAction() : ordinalRef(2))
                    .addRecords(RemoteProto.ActorRecordObservation.newBuilder().setPartition(0).setOffset(0).setValue("a"));
            return RemoteProto.ActorCompletionReport.newBuilder().addActors(RemoteProto.ActorObservation.newBuilder().setActor("reader").addNativePolls(poll)).build();
        };
        // the poll is handed as a request (when to stop, never what it must return) and its receipt, for that poll, passes
        var handed = new ArrayList<RemoteProto.BindingInvoke>();
        var passed = run.apply(invoke -> { handed.add(invoke); return observed.apply(invoke, null); });
        assertThat(RUNS.isRunPass(passed)).as(passed.toString()).isTrue();
        var request = handed.stream().filter(i -> i.getRequest().hasPollRecords()).findFirst().orElseThrow().getRequest().getPollRecords();
        assertThat(request.getStopAfterRecords()).isEqualTo(1);
        assertThat(RemoteProto.ActorPollRecords.getDescriptor().getFields()).extracting(com.google.protobuf.Descriptors.FieldDescriptor::getName)
                .as("the request holds no record, value or error the poll must return").doesNotContain("records", "expected_error", "values");
        // a receipt that answers another action than the poll it was reported for is misattributed: refused, and the run is Invalid
        assertThat(run.apply(invoke -> observed.apply(invoke, "another")).getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
        // no receipt for the poll is a poll that was skipped, whatever the rest says
        assertThat(run.apply(invoke -> invoke.getRequest().hasPollRecords() ? null : observed.apply(invoke, null)).getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
    }

    @Test
    void c281_aRemoteBindingPerformsANativeProduceAttemptAndItsOutcomeIsAdmittedForThatAttemptAloneAndNeverAsAnotherAttemptsOrAsNoneAtAll() {
        var declaration = RemoteProto.BindingDeclaration.newBuilder().addOperations("open").addOperations("produce_attempt").addOperations("close")
                .setImplementationName("attempter").setImplementationVersion("1.0.0");
        var partitionZero = RemoteProto.WorkloadPartition.newBuilder().setFixed(0);
        var plan = RemoteProto.ActorWorkload.newBuilder().setTopic("t")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("writer").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_PRODUCER).setMaxInflight(1))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setOpen(RemoteProto.ActorRef.newBuilder().setActor("writer")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#2").setProduceAttempt(RemoteProto.ActorProduceAttempt.newBuilder().setActor("writer")
                        .setRecord(RemoteProto.ActorRecordInput.newBuilder().setValue("a").setPartition(partitionZero)).setTimeoutMillis(30000)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#3").setClose(RemoteProto.ActorRef.newBuilder().setActor("writer")));
        var attempted = RemoteProto.ScenarioAssertion.newBuilder().setActionAnswer(RemoteProto.ActionAnswerAssertion.newBuilder().addAnswers(RemoteProto.ActionAnswer.newBuilder()
                .setAction(ordinalRef(2)).setProduceAttempt(RemoteProto.ProduceAttemptAnswer.newBuilder().setOutcome(RemoteProto.ProducerAttemptOutcome.PRODUCER_ATTEMPT_OUTCOME_SUCCESS)))).build();
        var definition = definition("c281").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep())
                .setWorkload(RemoteProto.WorkloadContract.newBuilder().setActorPlan(plan)).addAssertions(attempted).build();
        java.util.function.Function<java.util.function.Function<RemoteProto.BindingInvoke, RemoteProto.ActorCompletionReport>, RemoteProto.Run> run = observe -> {
            String id = createBound("attempt-" + java.util.UUID.randomUUID(), definition, declaration);
            serve(attach(id, 1, "process-1"), new java.util.HashMap<>(), observe);
            return awaitTerminal(id);
        };
        java.util.function.BiFunction<RemoteProto.BindingInvoke, String, RemoteProto.ActorCompletionReport> observed = (invoke, outcomeFor) -> {
            if (!invoke.getRequest().hasProduceAttempt()) return null;
            var attempt = RemoteProto.ActorProduceAttemptObservation.newBuilder().setAction(outcomeFor == null ? invoke.getAction() : ordinalRef(1)).setTopic("t").setPartition(0).setSucceeded(true);
            return RemoteProto.ActorCompletionReport.newBuilder().addActors(RemoteProto.ActorObservation.newBuilder().setActor("writer").addProduceAttempts(attempt)).build();
        };
        // the attempt is handed as a request (the record to send, never what became of it) and its outcome, for that attempt, passes
        var passed = run.apply(invoke -> observed.apply(invoke, null));
        assertThat(RUNS.isRunPass(passed)).as(passed.toString()).isTrue();
        assertThat(RemoteProto.ActorProduceAttempt.getDescriptor().getFields()).extracting(com.google.protobuf.Descriptors.FieldDescriptor::getName)
                .as("the request holds no outcome or error code the attempt must end with").doesNotContain("outcome", "error_codes");
        // an outcome that answers another action than the attempt it was reported for is misattributed: refused, and the run is Invalid
        assertThat(run.apply(invoke -> observed.apply(invoke, "another")).getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
        // no outcome for the attempt is an attempt that was skipped, whatever the rest says
        assertThat(run.apply(invoke -> null).getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
    }

    @Test
    void c282_theReceiptOfAFirstFetchReadinessAndOfAnApiVersionProbeIsAdmittedForThatActionAloneAndNeverAsAnotherActionsOrAsNoneAtAll() {
        // readiness of a first Fetch (one of the windows and readiness receipts admitted one action at a time) and an exact ApiVersions probe (a family that used to be held for the whole completion)
        var declaration = RemoteProto.BindingDeclaration.newBuilder().addOperations("open").addOperations("close").addOperations("open_direct_consumer").addOperations("await_direct_fetch")
                .addOperations("probe_api_versions").setImplementationName("readiness").setImplementationVersion("1.0.0");
        var plan = RemoteProto.ActorWorkload.newBuilder().setTopic("t")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("reader").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_DIRECT_CONSUMER))
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("probe").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_WIRE))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setOpenDirectConsumer(RemoteProto.ActorOpenDirectConsumer.newBuilder().setActor("reader")
                        .addPartitions(RemoteProto.DirectPartitionPosition.newBuilder().setPartition(0).setOffset(0)).setReset(RemoteProto.DirectResetPolicy.DIRECT_RESET_POLICY_EARLIEST)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#2").setAwaitDirectFetch(RemoteProto.ActorWait.newBuilder().setActor("reader").setTimeoutMillis(30000)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#3").setOpen(RemoteProto.ActorRef.newBuilder().setActor("probe")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#4").setProbeApiVersions(RemoteProto.ActorProbeApiVersions.newBuilder().setActor("probe").addApis(0).setTimeoutMillis(30000)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#5").setClose(RemoteProto.ActorRef.newBuilder().setActor("probe")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#6").setClose(RemoteProto.ActorRef.newBuilder().setActor("reader")));
        var definition = definition("c282").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep())
                .setWorkload(RemoteProto.WorkloadContract.newBuilder().setActorPlan(plan)).build();
        java.util.function.Function<java.util.function.Function<RemoteProto.BindingInvoke, RemoteProto.ActorCompletionReport>, RemoteProto.Run> run = observe -> {
            String id = createBound("readiness-" + java.util.UUID.randomUUID(), definition, declaration);
            serve(attach(id, 1, "process-1"), new java.util.HashMap<>(), observe);
            return awaitTerminal(id);
        };
        // receiptFor names the action a receipt answers: null is the invoked action itself, otherwise the ordinal given
        java.util.function.BiFunction<RemoteProto.BindingInvoke, Integer, RemoteProto.ActorCompletionReport> observed = (invoke, receiptFor) -> {
            var named = receiptFor == null ? invoke.getAction() : ordinalRef(receiptFor);
            if (invoke.getRequest().hasAwaitDirectFetch())
                return RemoteProto.ActorCompletionReport.newBuilder().addActors(RemoteProto.ActorObservation.newBuilder().setActor("reader")
                        .addFetchStarts(RemoteProto.ActorFetchStartObservation.newBuilder().setAction(named).setWritten(true).setPollCalls(1))).build();
            if (invoke.getRequest().hasProbeApiVersions())
                return RemoteProto.ActorCompletionReport.newBuilder().addActors(RemoteProto.ActorObservation.newBuilder().setActor("probe")
                        .addApiVersions(RemoteProto.ActorApiVersionsObservation.newBuilder().setAction(named)
                                .addRanges(RemoteProto.ApiVersionRangeObservation.newBuilder().setApi(0).setMinimum(0).setMaximum(9)))).build();
            return null;
        };
        var passed = run.apply(invoke -> observed.apply(invoke, null));
        assertThat(RUNS.isRunPass(passed)).as(passed.toString()).isTrue();
        // each receipt reported for the other action is misattributed: refused, and the run is Invalid
        assertThat(run.apply(invoke -> invoke.getRequest().hasAwaitDirectFetch() ? observed.apply(invoke, 4) : observed.apply(invoke, null)).getOutcome().getKind())
                .isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
        assertThat(run.apply(invoke -> invoke.getRequest().hasProbeApiVersions() ? observed.apply(invoke, 2) : observed.apply(invoke, null)).getOutcome().getKind())
                .isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
        // an action with no receipt is an action that was skipped
        assertThat(run.apply(invoke -> invoke.getRequest().hasAwaitDirectFetch() ? null : observed.apply(invoke, null)).getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
        assertThat(run.apply(invoke -> invoke.getRequest().hasProbeApiVersions() ? null : observed.apply(invoke, null)).getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
    }

    /** One exact throttle probe on a retained wire route: Produce v7 sends a record, Fetch v12 and Metadata v12 send none. */
    private static RemoteProto.ActorWireThrottleProbe.Builder throttleProbe(RemoteProto.ThrottleApi api, int version, String value) {
        return RemoteProto.ActorWireThrottleProbe.newBuilder().setActor("probe").setApi(api).setPartition(0).setVersion(version).setValue(value).setTimeoutMillis(30000);
    }

    private static RemoteProto.ActorWorkload.Builder throttleProbePlan(RemoteProto.ActorWireThrottleProbe.Builder probe) {
        return RemoteProto.ActorWorkload.newBuilder().setTopic("t")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("probe").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_WIRE))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setOpen(RemoteProto.ActorRef.newBuilder().setActor("probe")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#2").setWireConnect(RemoteProto.ActorWireConnect.newBuilder().setActor("probe").setPartition(0).setTimeoutMillis(30000)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#3").setWireThrottleProbe(probe))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#4").setClose(RemoteProto.ActorRef.newBuilder().setActor("probe")));
    }

    /**
     * #525, S24a: the exact throttle probe is stated at one version per API (Produce v7, Fetch v12, Metadata v12), and the receipt of each is judged from the throttle the response
     * carried. A definition at another version, or one that gives Fetch or Metadata a record to send, is refused before any run; at the exact versions the receipt that states the
     * throttle stated passes, another throttle is FAILED, a receipt for another action and none at all are INVALID.
     */
    @Test
    void c303_theExactThrottleProbeIsOneVersionPerApiAndItsReceiptIsJudgedFromTheThrottleTheResponseCarried() {
        var apis = java.util.Map.of(RemoteProto.ThrottleApi.THROTTLE_API_PRODUCE, 7, RemoteProto.ThrottleApi.THROTTLE_API_FETCH, 12, RemoteProto.ThrottleApi.THROTTLE_API_METADATA, 12);
        var answered = RemoteProto.ScenarioAssertion.newBuilder().setActionAnswer(RemoteProto.ActionAnswerAssertion.newBuilder().addAnswers(RemoteProto.ActionAnswer.newBuilder()
                .setAction(ordinalRef(3)).setThrottle(RemoteProto.ThrottleAnswer.newBuilder().setMillis(1234)))).build();
        java.util.function.BiFunction<String, RemoteProto.ActorWireThrottleProbe.Builder, RemoteProto.ScenarioDefinition> defined = (name, probe) ->
                definition(name).addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).setWorkload(RemoteProto.WorkloadContract.newBuilder().setActorPlan(throttleProbePlan(probe))).addAssertions(answered).build();
        for (var api : apis.entrySet()) {
            String value = api.getKey() == RemoteProto.ThrottleApi.THROTTLE_API_PRODUCE ? "v" : "";
            var valid = RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(defined.apply("c303-valid", throttleProbe(api.getKey(), api.getValue(), value))).addAllRequiredFeatures(hostFeatures()).build();
            principal.scenarios.validateScenario(valid);
            for (int wrong : new int[] {api.getValue() - 1, api.getValue() + 1, 19 - api.getValue()}) {
                var refused = RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(defined.apply("c303-version", throttleProbe(api.getKey(), wrong, value))).addAllRequiredFeatures(hostFeatures()).build();
                assertThat(refusedWith(() -> principal.scenarios.validateScenario(refused))).as("%s at version %d", api.getKey(), wrong).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
            }
            if (api.getKey() != RemoteProto.ThrottleApi.THROTTLE_API_PRODUCE) {
                var record = RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(defined.apply("c303-record", throttleProbe(api.getKey(), api.getValue(), "a record"))).addAllRequiredFeatures(hostFeatures()).build();
                assertThat(refusedWith(() -> principal.scenarios.validateScenario(record))).as("%s sends no record", api.getKey()).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
            }
        }
        var declaration = RemoteProto.BindingDeclaration.newBuilder().addOperations("open").addOperations("wire_connect").addOperations("wire_throttle_probe").addOperations("close")
                .setImplementationName("throttle-probe").setImplementationVersion("1.0.0");
        for (var api : List.of(RemoteProto.ThrottleApi.THROTTLE_API_FETCH, RemoteProto.ThrottleApi.THROTTLE_API_METADATA)) {
            var definition = defined.apply("c303-run", throttleProbe(api, 12, ""));
            java.util.function.Function<java.util.function.Function<RemoteProto.BindingInvoke, RemoteProto.ActorCompletionReport>, RemoteProto.Run> run = observe -> {
                String id = createBound("throttle-" + java.util.UUID.randomUUID(), definition, declaration);
                serve(attach(id, 1, "process-1"), new java.util.HashMap<>(), observe);
                return awaitTerminal(id);
            };
            // millis and receiptFor: the throttle the response carried and the action the receipt answers (null is the invoked action itself)
            java.util.function.BiFunction<Integer, Integer, java.util.function.Function<RemoteProto.BindingInvoke, RemoteProto.ActorCompletionReport>> receipt = (millis, receiptFor) -> invoke -> {
                if (!invoke.getRequest().hasWireThrottleProbe()) return null;
                var named = receiptFor == null ? invoke.getAction() : ordinalRef(receiptFor);
                return RemoteProto.ActorCompletionReport.newBuilder().addActors(RemoteProto.ActorObservation.newBuilder().setActor("probe")
                        .addThrottleProbes(RemoteProto.ActorThrottleObservation.newBuilder().setAction(named).setMillis(millis))).build();
            };
            var handed = new ArrayList<RemoteProto.BindingInvoke>();
            var passed = run.apply(invoke -> { handed.add(invoke); return receipt.apply(1234, null).apply(invoke); });
            assertThat(RUNS.isRunPass(passed)).as("%s: %s", api, passed).isTrue();
            var request = handed.stream().filter(i -> i.getRequest().hasWireThrottleProbe()).findFirst().orElseThrow().getRequest().getWireThrottleProbe();
            assertThat(request.getApi()).isEqualTo(api);
            assertThat(request.getVersion()).isEqualTo(12);
            assertThat(RemoteProto.ActorWireThrottleProbe.getDescriptor().getFields()).extracting(com.google.protobuf.Descriptors.FieldDescriptor::getName)
                    .as("the request holds no throttle it must answer").doesNotContain("expected_millis", "millis");
            // another throttle than the one the definition states is a failed claim, never invalid and never a pass
            assertThat(run.apply(receipt.apply(0, null)).getOutcome().getKind()).as(api.toString()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED);
            // a receipt that answers another action is misattributed, and none at all is a probe that was skipped: both are Invalid
            assertThat(run.apply(receipt.apply(1234, 2)).getOutcome().getKind()).as(api.toString()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
            assertThat(run.apply(invoke -> null).getOutcome().getKind()).as(api.toString()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
        }
    }

    /**
     * #525, S23g: the duplicate and loss obligations read the typed receipts of the operations that sent the records and a complete log witness, so a typed catalogue entry can
     * state them by composition. The composed definition holds each with the witnesses it names and the entry's own obligations unchanged; an empty witness list is refused.
     */
    @Test
    void c305_theDuplicateAndLossObligationsAreStatedOverTheTypedReceiptsOfTheSendsAndALogWitnessAndComposeLosslessly() {
        var base = lostResponse().getDefinition();
        var witness = base.getAssertionsList().stream().filter(RemoteProto.ScenarioAssertion::hasExactLog).map(a -> a.getExactLog().getWitness()).findFirst().orElseThrow();
        var duplicates = RemoteProto.ScenarioAssertion.newBuilder().setNoUnjustifiedDuplicates(RemoteProto.NoUnjustifiedDuplicatesAssertion.newBuilder().addLogWitnesses(witness)).build();
        var loss = RemoteProto.ScenarioAssertion.newBuilder().setNoLoss(RemoteProto.NoLossAssertion.newBuilder().addLogWitnesses(witness)).build();
        var composed = principal.scenarios.composeScenario(RemoteProto.ComposeScenarioRequest.newBuilder().setBase(base).addAllRequiredFeatures(composeFeatures())
                .setExtension(RemoteProto.ScenarioExtension.newBuilder().setName("duplicates-and-loss").addAssertions(duplicates).addAssertions(loss)).build()).getDefinition();
        assertThat(composed.getAssertionsList()).as("the entry's own obligations are kept, in order, and the two are added").startsWith(base.getAssertionsList().toArray(RemoteProto.ScenarioAssertion[]::new))
                .endsWith(duplicates, loss);
        for (var empty : List.of(RemoteProto.ScenarioAssertion.newBuilder().setNoUnjustifiedDuplicates(RemoteProto.NoUnjustifiedDuplicatesAssertion.getDefaultInstance()).build(),
                RemoteProto.ScenarioAssertion.newBuilder().setNoLoss(RemoteProto.NoLossAssertion.getDefaultInstance()).build())) {
            assertThat(refusedWith(() -> principal.scenarios.composeScenario(RemoteProto.ComposeScenarioRequest.newBuilder().setBase(base).addAllRequiredFeatures(composeFeatures())
                    .setExtension(RemoteProto.ScenarioExtension.newBuilder().setName("empty").addAssertions(empty)).build())))
                    .as("an oracle that reads no log witness reads nothing").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        }
        assertThat(backend.sessions).isEmpty();
    }

    @Test
    void c276_aRemoteBindingIsToldTheConfigurationOfTheActorsItPerformsForAsInputsAndNeverWhatTheExperimentExpects() {
        var declaration = RemoteProto.BindingDeclaration.newBuilder().addOperations("open").addOperations("produce").addOperations("close")
                .setImplementationName("group-client").setImplementationVersion("1.0.0");
        var definition = multiTopicDefinition("c276", "audit");
        var plan = definition.getWorkloadBuilder().getActorPlanBuilder();
        plan.addActors(RemoteProto.WorkloadActor.newBuilder().setId("committer").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_CLASSIC_GROUP_WIRE).setGroup("billing"));
        plan.addActors(RemoteProto.WorkloadActor.newBuilder().setId("ledger").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_TRANSACTIONAL_PRODUCER).setMaxInflight(1).setTransactionalId("billing-txn"));
        for (var other : List.of("committer", "ledger")) {
            plan.addActions(RemoteProto.ActorAction.newBuilder().setId("#" + (plan.getActionsCount() + 1)).setOpen(RemoteProto.ActorRef.newBuilder().setActor(other)));
            plan.addActions(RemoteProto.ActorAction.newBuilder().setId("#" + (plan.getActionsCount() + 1)).setClose(RemoteProto.ActorRef.newBuilder().setActor(other)));
        }
        String id = createBound("actors-" + java.util.UUID.randomUUID(), definition.build(), declaration);
        var consumer = attach(id, 1, "process-1");
        consumer.next(RemoteProto.BindingHostMessage.BodyCase.ATTACHED);
        var open = consumer.next(RemoteProto.BindingHostMessage.BodyCase.OPEN).getOpen();
        // the same configuration an in-process binding is handed in its actor plan: the group an actor commits for and its transactional identity, in the plan's order
        assertThat(open.getActorsList()).extracting(RemoteProto.BindingActor::getId).containsExactly("writer", "committer", "ledger");
        assertThat(open.getActors(0).getGroup()).as("a setting the definition does not declare is absent").isEmpty();
        assertThat(open.getActors(1).getGroup()).isEqualTo("billing");
        assertThat(open.getActors(2).getTransactionalId()).isEqualTo("billing-txn");
        consumer.ack(open.getOpenId(), 1);
        backend.last().request();
        consumer.opened(open.getOpenId());
        // the message carries configuration only: no field of it states an answer, a record or an offset the experiment expects
        assertThat(RemoteProto.BindingActor.getDescriptor().getFields()).extracting(com.google.protobuf.Descriptors.FieldDescriptor::getName)
                .containsExactlyInAnyOrder("id", "group", "transactional_id", "input_topic", "instance_id", "role", "cooperative", "transaction_timeout_millis", "max_inflight");
        // the run is performed to its end by a consumer that acknowledges what it was handed, so the open is not left dangling
        serve(consumer, new java.util.HashMap<>(), invoke -> {
            if (!invoke.getRequest().hasProduce()) return null;
            var produce = invoke.getRequest().getProduce();
            boolean second = produce.getRecords(0).getValue().equals("b");
            var record = second ? sent("audit", 1, 0, null, "b") : sent("t", 0, 0, null, "a");
            return RemoteProto.ActorCompletionReport.newBuilder().addOperationReceipts(producedReceipt(0, "writer", record).setAction(invoke.getAction())).build();
        });
        assertThat(RUNS.isRunPass(awaitTerminal(id))).isTrue();
    }

    @Test
    void c280_aRemoteBindingIsToldWhichKindOfClientEachActorIsSoThatOpenAndCloseNameNothingItMustGuess() {
        var declaration = RemoteProto.BindingDeclaration.newBuilder().addOperations("open").addOperations("produce").addOperations("close")
                .setImplementationName("consumer-client").setImplementationVersion("1.0.0");
        var definition = multiTopicDefinition("c280", "audit");
        var plan = definition.getWorkloadBuilder().getActorPlanBuilder();
        plan.addActors(RemoteProto.WorkloadActor.newBuilder().setId("member").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_CONSUMER).setGroup("billing"));
        plan.addActors(RemoteProto.WorkloadActor.newBuilder().setId("lookup").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_WIRE));
        for (var other : List.of("member", "lookup")) {
            plan.addActions(RemoteProto.ActorAction.newBuilder().setId("#" + (plan.getActionsCount() + 1)).setOpen(RemoteProto.ActorRef.newBuilder().setActor(other)));
            plan.addActions(RemoteProto.ActorAction.newBuilder().setId("#" + (plan.getActionsCount() + 1)).setClose(RemoteProto.ActorRef.newBuilder().setActor(other)));
        }
        String id = createBound("roles-" + java.util.UUID.randomUUID(), definition.build(), declaration);
        var consumer = attach(id, 1, "process-1");
        consumer.next(RemoteProto.BindingHostMessage.BodyCase.ATTACHED);
        var open = consumer.next(RemoteProto.BindingHostMessage.BodyCase.OPEN).getOpen();
        // the kind of client the definition declares for each actor, in the plan's order: the writer the fixture declares, then the two added here
        assertThat(open.getActorsList()).extracting(RemoteProto.BindingActor::getId).containsExactly("writer", "member", "lookup");
        assertThat(open.getActorsList()).extracting(RemoteProto.BindingActor::getRole).containsExactly(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_PRODUCER,
                RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_CONSUMER, RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_WIRE);
        consumer.ack(open.getOpenId(), 1);
        backend.last().request();
        consumer.opened(open.getOpenId());
        serve(consumer, new java.util.HashMap<>(), invoke -> {
            if (!invoke.getRequest().hasProduce()) return null;
            var produce = invoke.getRequest().getProduce();
            boolean second = produce.getRecords(0).getValue().equals("b");
            var record = second ? sent("audit", 1, 0, null, "b") : sent("t", 0, 0, null, "a");
            return RemoteProto.ActorCompletionReport.newBuilder().addOperationReceipts(producedReceipt(0, "writer", record).setAction(invoke.getAction())).build();
        });
        assertThat(RUNS.isRunPass(awaitTerminal(id))).isTrue();
    }

    @Test
    void c283_aRemoteBindingIsToldWhetherEachMemberRebalancesCooperativelySoThatItCreatesTheMemberThePlanDeclares() {
        var declaration = RemoteProto.BindingDeclaration.newBuilder().addOperations("open").addOperations("produce").addOperations("close")
                .setImplementationName("consumer-client").setImplementationVersion("1.0.0");
        var definition = multiTopicDefinition("c283", "audit");
        var plan = definition.getWorkloadBuilder().getActorPlanBuilder();
        plan.addActors(RemoteProto.WorkloadActor.newBuilder().setId("eager").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_CONSUMER).setGroup("billing"));
        plan.addActors(RemoteProto.WorkloadActor.newBuilder().setId("cooperative").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_CONSUMER).setGroup("billing").setCooperative(true));
        for (var other : List.of("eager", "cooperative")) {
            plan.addActions(RemoteProto.ActorAction.newBuilder().setId("#" + (plan.getActionsCount() + 1)).setOpen(RemoteProto.ActorRef.newBuilder().setActor(other)));
            plan.addActions(RemoteProto.ActorAction.newBuilder().setId("#" + (plan.getActionsCount() + 1)).setClose(RemoteProto.ActorRef.newBuilder().setActor(other)));
        }
        String id = createBound("cooperative-" + java.util.UUID.randomUUID(), definition.build(), declaration);
        var consumer = attach(id, 1, "process-1");
        consumer.next(RemoteProto.BindingHostMessage.BodyCase.ATTACHED);
        var open = consumer.next(RemoteProto.BindingHostMessage.BodyCase.OPEN).getOpen();
        assertThat(open.getActorsList()).extracting(RemoteProto.BindingActor::getCooperative).containsExactly(false, false, true);
        consumer.ack(open.getOpenId(), 1);
        backend.last().request();
        consumer.opened(open.getOpenId());
        serve(consumer, new java.util.HashMap<>(), invoke -> {
            if (!invoke.getRequest().hasProduce()) return null;
            var produce = invoke.getRequest().getProduce();
            boolean second = produce.getRecords(0).getValue().equals("b");
            var record = second ? sent("audit", 1, 0, null, "b") : sent("t", 0, 0, null, "a");
            return RemoteProto.ActorCompletionReport.newBuilder().addOperationReceipts(producedReceipt(0, "writer", record).setAction(invoke.getAction())).build();
        });
        assertThat(RUNS.isRunPass(awaitTerminal(id))).isTrue();
    }

    /**
     * #525, S21, owner review of the ninth tranche: an observed-only statement does not make the receipt of its operation optional. The remote counterpart of the Java
     * negative control: the receipt removed is a skipped operation and the run is Invalid, never a pass.
     */
    @Test
    void c284_anObservedOnlyStatementStillRequiresTheReceiptOfTheOperationAndARunThatRemovedItIsInvalidNeverAPass() {
        var declaration = RemoteProto.BindingDeclaration.newBuilder().addOperations("open").addOperations("produce_attempt").addOperations("close")
                .setImplementationName("attempter").setImplementationVersion("1.0.0");
        var partitionZero = RemoteProto.WorkloadPartition.newBuilder().setFixed(0);
        var plan = RemoteProto.ActorWorkload.newBuilder().setTopic("t")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("writer").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_PRODUCER).setMaxInflight(1))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setOpen(RemoteProto.ActorRef.newBuilder().setActor("writer")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#2").setProduceAttempt(RemoteProto.ActorProduceAttempt.newBuilder().setActor("writer")
                        .setRecord(RemoteProto.ActorRecordInput.newBuilder().setValue("a").setPartition(partitionZero)).setTimeoutMillis(30000)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#3").setClose(RemoteProto.ActorRef.newBuilder().setActor("writer")));
        var observedOnly = RemoteProto.ScenarioAssertion.newBuilder().setActionAnswer(RemoteProto.ActionAnswerAssertion.newBuilder().addAnswers(RemoteProto.ActionAnswer.newBuilder()
                .setAction(ordinalRef(2)).setObservedOnly(RemoteProto.ObservedOnlyAnswer.getDefaultInstance()))).build();
        var definition = definition("c284").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep())
                .setWorkload(RemoteProto.WorkloadContract.newBuilder().setActorPlan(plan)).addAssertions(observedOnly).build();
        java.util.function.Function<java.util.function.Function<RemoteProto.BindingInvoke, RemoteProto.ActorCompletionReport>, RemoteProto.Run> run = observe -> {
            String id = createBound("observed-only-" + java.util.UUID.randomUUID(), definition, declaration);
            serve(attach(id, 1, "process-1"), new java.util.HashMap<>(), observe);
            return awaitTerminal(id);
        };
        java.util.function.BiFunction<RemoteProto.BindingInvoke, Boolean, RemoteProto.ActorCompletionReport> observed = (invoke, unused) -> {
            if (!invoke.getRequest().hasProduceAttempt()) return null;
            var attempt = RemoteProto.ActorProduceAttemptObservation.newBuilder().setAction(invoke.getAction()).setTopic("t").setPartition(0).setSucceeded(true);
            return RemoteProto.ActorCompletionReport.newBuilder().addActors(RemoteProto.ActorObservation.newBuilder().setActor("writer").addProduceAttempts(attempt)).build();
        };
        // the attempt is performed and its receipt reported: the statement requires nothing of what it answered
        var succeeded = run.apply(invoke -> observed.apply(invoke, false));
        assertThat(RUNS.isRunPass(succeeded)).as(succeeded.toString()).isTrue();
        // the receipt removed is an operation that was skipped, whatever the statement says
        assertThat(run.apply(invoke -> null).getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
    }

    /** A plan whose one administration exchange addresses the controller directly (validate-only CreateTopics v7), the answer it must have stated. */
    private static RemoteProto.ScenarioDefinition directControllerDefinition(String name) {
        var admin = RemoteProto.ActorTopicAdmin.newBuilder().setActor("admin").setOperation(RemoteProto.TopicAdminKind.TOPIC_ADMIN_KIND_CREATE).setValidateOnly(true)
                .setRoute(RemoteProto.AdminRoute.ADMIN_ROUTE_DIRECT_CONTROLLER).setVersion(7).setTimeoutMillis(20000)
                .addResources(RemoteProto.ActorTopicAdminResource.newBuilder().setTopic("fresh").setPartitions(1));
        var plan = RemoteProto.ActorWorkload.newBuilder().setTopic("t")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("admin").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_WIRE))
                .addActions(boundAction("open-admin").setOpen(RemoteProto.ActorRef.newBuilder().setActor("admin")))
                .addActions(boundAction("create").setTopicAdmin(admin))
                .addActions(boundAction("close-admin").setClose(RemoteProto.ActorRef.newBuilder().setActor("admin")));
        var verdict = RemoteProto.ScenarioAssertion.newBuilder().setActionAnswer(RemoteProto.ActionAnswerAssertion.newBuilder().addAnswers(RemoteProto.ActionAnswer.newBuilder().setAction(idRef("create"))
                .setTopicVerdicts(RemoteProto.TopicVerdictsAnswer.newBuilder().addVerdicts(RemoteProto.TopicVerdictAnswer.newBuilder().setTopic("fresh").setError(0))))).build();
        return definition(name).clearAssertions().addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep())
                .setWorkload(RemoteProto.WorkloadContract.newBuilder().setActorPlan(plan)).addAssertions(verdict).build();
    }

    /**
     * #525, S21, the controller endpoint (feature binding.controller-endpoint.v1): a plan whose exchange addresses the controller directly needs a consumer that declares it uses the
     * endpoint the target presents and a target that presents one. Either missing is Unsupported at PREFLIGHT with its own code and nothing is provisioned; both present, the endpoint
     * is handed to the consumer in the open request and only then. A consumer that declares the route must list the feature, or is refused naming it.
     */
    @Test
    void c286_aPlanThatAddressesTheControllerDirectlyNeedsAConsumerThatDeclaresTheEndpointAndATargetThatPresentsOneAndIsHandedItOnlyThen() {
        var definition = directControllerDefinition("c286");
        var declares = RemoteProto.BindingDeclaration.newBuilder().addOperations("open").addOperations("topic_admin").addOperations("close").setControllerEndpoint(true)
                .setImplementationName("controller-client").setImplementationVersion("1.0.0");
        var silent = declares.clone().setControllerEndpoint(false);
        // the consumer does not declare the route: refused before anything is provisioned, whatever the target presents
        backend.controllerAddresses = List.of("controller:9093");
        var undeclared = principal.scenarios.preflightRun(preflightOf(definition).setRemoteBinding(silent).build());
        assertThat(undeclared.getRefusalKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSUPPORTED);
        assertThat(undeclared.getRefusal().getStage()).isEqualTo(RemoteProto.UnsupportedStage.UNSUPPORTED_STAGE_PREFLIGHT);
        assertThat(check(undeclared, RemoteProto.PreflightPart.PREFLIGHT_PART_EXECUTOR).getDiagnosticsList()).extracting(RemoteProto.PreflightDiagnostic::getCode).containsExactly("executor.controller-endpoint-unsupported");
        var refused = awaitTerminal(createBound("c286-undeclared", definition, silent));
        assertThat(refused.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSUPPORTED);
        assertThat(backend.sessions).isEmpty();
        // the target presents none: refused with the capability the backend lacks named
        backend.controllerAddresses = List.of();
        var absent = principal.scenarios.preflightRun(preflightOf(definition).setTarget(target("scripted")).setRemoteBinding(declares).build());
        assertThat(absent.getRefusalKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSUPPORTED);
        assertThat(check(absent, RemoteProto.PreflightPart.PREFLIGHT_PART_TARGET).getDiagnosticsList()).extracting(RemoteProto.PreflightDiagnostic::getCode).containsExactly("target.controller-endpoint-unavailable");
        // the target is asked when the run starts, which is when its consumer has attached: the run ends Unsupported before any session is started
        String absentRun = createBound("c286-absent", definition, declares);
        attach(absentRun, 1, "process-1").next(RemoteProto.BindingHostMessage.BodyCase.ATTACHED);
        var unserved = awaitTerminal(absentRun);
        assertThat(unserved.getOutcome().getKind()).as(unserved.getOutcome().getDetail()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSUPPORTED);
        assertThat(unserved.getOutcome().getMissingCapabilityIdsList()).containsExactly("session.controller-endpoint");
        assertThat(backend.sessions).as("no session was started for a plan the target cannot serve").isEmpty();
        // a consumer that declares the route must list the feature
        assertThat(refusedWith(() -> principal.scenarios.createBoundRun(RemoteProto.CreateBoundRunRequest.newBuilder().setIdempotencyKey("c286-unlisted").setDefinition(definition)
                .setTarget(target("scripted")).setBinding(declares).addRequiredFeatures(BINDING_FEATURE).build()))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        // the target presents one and the consumer declares the route: the open request carries it
        backend.controllerAddresses = List.of("controller:9093");
        assertThat(principal.scenarios.preflightRun(preflightOf(definition).setTarget(target("scripted")).setRemoteBinding(declares).build()).getStatus()).isEqualTo(RemoteProto.PreflightStatus.PREFLIGHT_STATUS_ESTABLISHED);
        String id = createBound("c286-served-" + java.util.UUID.randomUUID(), definition, declares);
        var consumer = attach(id, 1, "process-1");
        consumer.next(RemoteProto.BindingHostMessage.BodyCase.ATTACHED);
        var open = consumer.next(RemoteProto.BindingHostMessage.BodyCase.OPEN).getOpen();
        assertThat(open.getControllerBootstrapServersList()).containsExactly("controller:9093");
        assertThat(open.getBootstrapServersList()).as("the controller endpoint is not one of the bootstrap addresses the consumer's own clients use").doesNotContain("controller:9093");
        cancel(id);
    }

    /**
     * #525, S21, owner review of the ninth tranche: the record a recovery that reprocesses the input consumed is the definition's judgment (processed_input) and no longer an
     * admission rule. The definition must state it; a receipt that honestly reports another record is Failed, none where one is due is Invalid, the required record passes.
     */
    private static final String ABSENT = "\u0000absent";

    @Test
    void c285_aRecoveryThatReprocessesTheInputIsJudgedByTheRecordItConsumedAndAnotherRecordIsFailedNeverInvalid() {
        var declaration = RemoteProto.BindingDeclaration.newBuilder().addOperations("open").addOperations("begin_transaction").addOperations("resolve_transaction").addOperations("recover_transaction").addOperations("close")
                .setImplementationName("recoverer").setImplementationVersion("1.0.0");
        var plan = RemoteProto.ActorWorkload.newBuilder().setTopic("t")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("writer").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_GROUP_TRANSACTION).setGroup("g").setTransactionalId("txn").setInputTopic("in"))
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("next").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_GROUP_TRANSACTION).setGroup("g").setTransactionalId("txn").setInputTopic("in"))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setOpen(RemoteProto.ActorRef.newBuilder().setActor("writer")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#2").setBeginTransaction(RemoteProto.ActorRef.newBuilder().setActor("writer")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#3").setResolveTransaction(RemoteProto.ActorResolveTransaction.newBuilder().setActor("writer").setCommitMillis(30000).setRetryCommit(false)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#4").setClose(RemoteProto.ActorRef.newBuilder().setActor("writer")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#5").setRecoverTransaction(RemoteProto.ActorRecoverTransaction.newBuilder().setActor("next").setPriorActor("writer").setPrior(ordinalRef(3))
                        .setOutput("processed").setTimeoutMillis(30000)));
        var begin = RemoteProto.ActionAnswer.newBuilder().setAction(ordinalRef(2)).setObservedOnly(RemoteProto.ObservedOnlyAnswer.getDefaultInstance());
        var resolution = RemoteProto.ActionAnswer.newBuilder().setAction(ordinalRef(3)).setResolutionAbort(RemoteProto.ResolutionAbortAnswer.getDefaultInstance());
        var recovery = RemoteProto.ActionAnswer.newBuilder().setAction(ordinalRef(5)).setProcessedInput(RemoteProto.ProcessedInputAnswer.newBuilder().setInput("to-process"));
        java.util.function.Function<java.util.List<RemoteProto.ActionAnswer.Builder>, RemoteProto.ScenarioDefinition> definitionStating = answers -> {
            var statement = RemoteProto.ActionAnswerAssertion.newBuilder();
            answers.forEach(statement::addAnswers);
            var built = definition("c285");
            built.getClusterBuilder().addTopics(RemoteProto.TopicSpec.newBuilder().setName("in").setPartitions(1));
            return built.addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).setWorkload(RemoteProto.WorkloadContract.newBuilder().setActorPlan(plan))
                    .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setActionAnswer(statement)).build();
        };
        // a recovery that reprocesses the input and states nothing about it is refused: omission never means unrestricted
        var features = principal.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList();
        var unstated = RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(definitionStating.apply(java.util.List.of(begin, resolution))).addRequiredFeatures("scenario.workload-contract.v1")
                .addAllRequiredFeatures(features).addRequiredFeatures("scenario.action-answers.v1").build();
        assertThat(refusedWith(() -> principal.scenarios.validateScenario(unstated))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        var definition = definitionStating.apply(java.util.List.of(begin, resolution, recovery));
        java.util.function.Function<java.util.function.Function<RemoteProto.BindingInvoke, RemoteProto.ActorCompletionReport>, RemoteProto.Run> run = observe -> {
            String id = createBound("recovery-" + java.util.UUID.randomUUID(), definition, declaration);
            serve(attach(id, 1, "process-1"), new java.util.HashMap<>(), observe);
            return awaitTerminal(id);
        };
        java.util.function.Function<String, java.util.function.Function<RemoteProto.BindingInvoke, RemoteProto.ActorCompletionReport>> consuming = consumed -> invoke -> {
            if (invoke.getRequest().hasBeginTransaction())
                return RemoteProto.ActorCompletionReport.newBuilder().addOperationReceipts(RemoteProto.ActorClientOperationReceipt.newBuilder().setAction(invoke.getAction())
                        .setBegin(RemoteProto.ActorBeginReceipt.newBuilder().setActor("writer").setIdentity(RemoteProto.ActorHeldIdentity.newBuilder().setProducerId(7).setEpoch(0)))).build();
            if (invoke.getRequest().hasResolveTransaction())
                return RemoteProto.ActorCompletionReport.newBuilder().addActors(RemoteProto.ActorObservation.newBuilder().setActor("writer").addTransactionResolutions(
                        RemoteProto.ActorTransactionResolutionObservation.newBuilder().setAction(invoke.getAction()).setProduced(false).setCommitAttempted(true).setCommitted(false)
                                .setCommitError("refused").setAbortAttempted(false))).build();
            if (invoke.getRequest().hasRecoverTransaction() && consumed != null) {
                var observation = RemoteProto.ActorTransactionRecoveryObservation.newBuilder().setAction(invoke.getAction()).setPrior(ordinalRef(3)).setSkipped(false).setCommitted(true);
                if (!consumed.equals(ABSENT)) observation.setConsumed(consumed);
                return RemoteProto.ActorCompletionReport.newBuilder().addActors(RemoteProto.ActorObservation.newBuilder().setActor("next").addTransactionRecoveries(observation)).build();
            }
            return null;
        };
        var passed = run.apply(consuming.apply("to-process"));
        assertThat(RUNS.isRunPass(passed)).as(passed.toString()).isTrue();
        assertThat(run.apply(consuming.apply("another-record")).getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED);
        // an empty and a whitespace-only value are observations, and not the required one: FAILED, never read as an omitted observation
        assertThat(run.apply(consuming.apply("")).getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED);
        assertThat(run.apply(consuming.apply("   ")).getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED);
        // the receipt without the observation (the field absent) is an omitted observation
        assertThat(run.apply(consuming.apply(ABSENT)).getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
        assertThat(run.apply(consuming.apply(null)).getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
    }

    /**
     * #525, S24b: a transactional group client reports the resolution of its transaction at the resolve_transaction invocation itself (no settlement follows it) and the recovery
     * at the recover_transaction invocation, and each receipt is admitted as it is reported: a receipt that contradicts the request it answers (a final record that was never
     * asked for, an abort that was never asked for) or the branch the recovery takes (a recovery that acts after the original committed, one that is skipped after it did not)
     * is INVALID, never a pass, and a recovery that is skipped because the original committed consumed none and holds.
     */
    @Test
    void c304_theResolutionAndRecoveryOfAGroupTransactionAreAdmittedAsTheClientReportsThemAndAReceiptThatContradictsTheRequestOrTheBranchIsInvalid() {
        var declaration = RemoteProto.BindingDeclaration.newBuilder().addOperations("open").addOperations("begin_transaction").addOperations("resolve_transaction").addOperations("recover_transaction").addOperations("close")
                .setImplementationName("group-transaction").setImplementationVersion("1.0.0");
        var plan = RemoteProto.ActorWorkload.newBuilder().setTopic("t")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("writer").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_GROUP_TRANSACTION).setGroup("g").setTransactionalId("txn").setInputTopic("in"))
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("next").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_GROUP_TRANSACTION).setGroup("g").setTransactionalId("txn").setInputTopic("in"))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setOpen(RemoteProto.ActorRef.newBuilder().setActor("writer")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#2").setBeginTransaction(RemoteProto.ActorRef.newBuilder().setActor("writer")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#3").setResolveTransaction(RemoteProto.ActorResolveTransaction.newBuilder().setActor("writer").setCommitMillis(30000).setRetryCommit(false)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#4").setClose(RemoteProto.ActorRef.newBuilder().setActor("writer")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#5").setRecoverTransaction(RemoteProto.ActorRecoverTransaction.newBuilder().setActor("next").setPriorActor("writer").setPrior(ordinalRef(3))
                        .setOutput("processed").setTimeoutMillis(30000)));
        var statement = RemoteProto.ActionAnswerAssertion.newBuilder()
                .addAnswers(RemoteProto.ActionAnswer.newBuilder().setAction(ordinalRef(2)).setObservedOnly(RemoteProto.ObservedOnlyAnswer.getDefaultInstance()))
                .addAnswers(RemoteProto.ActionAnswer.newBuilder().setAction(ordinalRef(3)).setObservedOnly(RemoteProto.ObservedOnlyAnswer.getDefaultInstance()))
                .addAnswers(RemoteProto.ActionAnswer.newBuilder().setAction(ordinalRef(5)).setProcessedInput(RemoteProto.ProcessedInputAnswer.newBuilder().setInput("to-process")));
        var built = definition("c304");
        built.getClusterBuilder().addTopics(RemoteProto.TopicSpec.newBuilder().setName("in").setPartitions(1));
        var definition = built.addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).setWorkload(RemoteProto.WorkloadContract.newBuilder().setActorPlan(plan))
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setActionAnswer(statement)).build();
        // the resolution the client reports (committed, and what it claims besides) and the recovery it reports (skipped, and the value it consumed when it acted)
        record Report(boolean committed, boolean produced, boolean abortAttempted, boolean skipped) {}
        java.util.function.Function<Report, RemoteProto.Run> run = report -> {
            String id = createBound("group-transaction-" + java.util.UUID.randomUUID(), definition, declaration);
            serve(attach(id, 1, "process-1"), new java.util.HashMap<>(), invoke -> {
                if (invoke.getRequest().hasBeginTransaction())
                    return RemoteProto.ActorCompletionReport.newBuilder().addOperationReceipts(RemoteProto.ActorClientOperationReceipt.newBuilder().setAction(invoke.getAction())
                            .setBegin(RemoteProto.ActorBeginReceipt.newBuilder().setActor("writer"))).build();
                if (invoke.getRequest().hasResolveTransaction()) {
                    var resolution = RemoteProto.ActorTransactionResolutionObservation.newBuilder().setAction(invoke.getAction()).setProduced(report.produced()).setCommitAttempted(true).setCommitted(report.committed())
                            .setAbortAttempted(report.abortAttempted());
                    if (!report.committed()) resolution.setCommitError("refused");
                    return RemoteProto.ActorCompletionReport.newBuilder().addActors(RemoteProto.ActorObservation.newBuilder().setActor("writer").addTransactionResolutions(resolution)).build();
                }
                if (invoke.getRequest().hasRecoverTransaction()) {
                    var recovery = RemoteProto.ActorTransactionRecoveryObservation.newBuilder().setAction(invoke.getAction()).setPrior(ordinalRef(3)).setSkipped(report.skipped()).setCommitted(!report.skipped());
                    if (!report.skipped()) recovery.setConsumed("to-process");
                    return RemoteProto.ActorCompletionReport.newBuilder().addActors(RemoteProto.ActorObservation.newBuilder().setActor("next").addTransactionRecoveries(recovery)).build();
                }
                return null;
            });
            return awaitTerminal(id);
        };
        // the original did not commit and the fresh session acts; the original committed and the recovery is skipped: both pass
        assertThat(RUNS.isRunPass(run.apply(new Report(false, false, false, false)))).isTrue();
        assertThat(RUNS.isRunPass(run.apply(new Report(true, false, false, true)))).isTrue();
        // a recovery that acts after the original committed, and one that is skipped after it did not, disagree with the resolution they answer
        assertThat(run.apply(new Report(true, false, false, false)).getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
        assertThat(run.apply(new Report(false, false, false, true)).getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
        // a resolution that reports a final record the request never asked for, or an abort it never asked for, contradicts its request
        assertThat(run.apply(new Report(false, true, false, false)).getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
        assertThat(run.apply(new Report(false, false, true, false)).getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
    }

    @Test
    void c306_theResolutionOfATransactionalProducerIsReportedByItsSettlementAndAReceiptThatContradictsTheRequestOrTheBranchIsInvalid() {
        var declaration = RemoteProto.BindingDeclaration.newBuilder().addOperations("open").addOperations("begin_transaction").addOperations("resolve_transaction").addOperations("settle_transaction")
                .addOperations("recover_transaction").addOperations("close").setImplementationName("producer-transaction").setImplementationVersion("1.0.0");
        var partitionZero = RemoteProto.WorkloadPartition.newBuilder().setFixed(0);
        var plan = RemoteProto.ActorWorkload.newBuilder().setTopic("t")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("writer").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_TRANSACTIONAL_PRODUCER).setTransactionalId("txn"))
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("next").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_TRANSACTIONAL_PRODUCER).setTransactionalId("txn"))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setOpen(RemoteProto.ActorRef.newBuilder().setActor("writer")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#2").setBeginTransaction(RemoteProto.ActorRef.newBuilder().setActor("writer")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#3").setResolveTransaction(RemoteProto.ActorResolveTransaction.newBuilder().setActor("writer")
                        .setLastRecord(RemoteProto.ActorRecordInput.newBuilder().setPartition(partitionZero).setValue("last")).setProduceMillis(20000).setCommitMillis(30000).setRetryCommit(false).setAbortMillis(15000)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#4").setSettleTransaction(RemoteProto.ActorSettleTransaction.newBuilder().setActor("writer").setPrior(ordinalRef(3))))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#5").setClose(RemoteProto.ActorRef.newBuilder().setActor("writer")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#6").setRecoverTransaction(RemoteProto.ActorRecoverTransaction.newBuilder().setActor("next").setPriorActor("writer").setPrior(ordinalRef(3))
                        .setRecord(RemoteProto.ActorRecordInput.newBuilder().setPartition(partitionZero).setValue("again")).setTimeoutMillis(30000)));
        var statement = RemoteProto.ActionAnswerAssertion.newBuilder()
                .addAnswers(RemoteProto.ActionAnswer.newBuilder().setAction(ordinalRef(2)).setObservedOnly(RemoteProto.ObservedOnlyAnswer.getDefaultInstance()))
                .addAnswers(RemoteProto.ActionAnswer.newBuilder().setAction(ordinalRef(3)).setObservedOnly(RemoteProto.ObservedOnlyAnswer.getDefaultInstance()));
        var definition = definition("c306").addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).setWorkload(RemoteProto.WorkloadContract.newBuilder().setActorPlan(plan))
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setActionAnswer(statement)).build();
        // what the client reports: the resolution (whether it committed, what it claims besides and where it reports it) and the recovery (whether it was skipped, and a value it claims to have consumed)
        record Report(boolean committed, boolean abortAttempted, boolean skipped, boolean denyFinalRecord, boolean atResolve, boolean noResolution, boolean consumed) {}
        java.util.function.Function<Report, RemoteProto.Run> run = report -> {
            String id = createBound("producer-transaction-" + java.util.UUID.randomUUID(), definition, declaration);
            java.util.function.Function<RemoteProto.ActionRef, RemoteProto.ActorCompletionReport> resolution = action -> {
                var observation = RemoteProto.ActorTransactionResolutionObservation.newBuilder().setAction(action).setProduced(!report.denyFinalRecord()).setCommitAttempted(true).setCommitted(report.committed())
                        .setAbortAttempted(report.abortAttempted());
                if (!report.committed()) observation.setCommitError("refused");
                return RemoteProto.ActorCompletionReport.newBuilder().addActors(RemoteProto.ActorObservation.newBuilder().setActor("writer").addTransactionResolutions(observation)).build();
            };
            serve(attach(id, 1, "process-1"), new java.util.HashMap<>(), invoke -> {
                if (invoke.getRequest().hasBeginTransaction())
                    return RemoteProto.ActorCompletionReport.newBuilder().addOperationReceipts(RemoteProto.ActorClientOperationReceipt.newBuilder().setAction(invoke.getAction())
                            .setBegin(RemoteProto.ActorBeginReceipt.newBuilder().setActor("writer"))).build();
                if (invoke.getRequest().hasResolveTransaction() && report.atResolve()) return resolution.apply(invoke.getAction());
                if (invoke.getRequest().hasSettleTransaction() && !report.atResolve() && !report.noResolution()) return resolution.apply(invoke.getRequest().getSettleTransaction().getPrior());
                if (invoke.getRequest().hasRecoverTransaction()) {
                    var recovery = RemoteProto.ActorTransactionRecoveryObservation.newBuilder().setAction(invoke.getAction()).setPrior(ordinalRef(3)).setSkipped(report.skipped()).setCommitted(!report.skipped());
                    if (report.consumed()) recovery.setConsumed("something");
                    return RemoteProto.ActorCompletionReport.newBuilder().addActors(RemoteProto.ActorObservation.newBuilder().setActor("next").addTransactionRecoveries(recovery)).build();
                }
                return null;
            });
            return awaitTerminal(id);
        };
        // the original committed and the settlement attempted no abort, the recovery is skipped; the original did not commit, the settlement aborted and the fresh producer acts: both pass
        assertThat(RUNS.isRunPass(run.apply(new Report(true, false, true, false, false, false, false)))).isTrue();
        assertThat(RUNS.isRunPass(run.apply(new Report(false, true, false, false, false, false, false)))).isTrue();
        var invalid = RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID;
        // a resolution reported where it stands, and none reported at all
        assertThat(run.apply(new Report(true, false, true, false, true, false, false)).getOutcome().getKind()).isEqualTo(invalid);
        assertThat(run.apply(new Report(true, false, true, false, false, true, false)).getOutcome().getKind()).isEqualTo(invalid);
        // an abort claimed after the transaction committed, and no abort after it did not
        assertThat(run.apply(new Report(true, true, true, false, false, false, false)).getOutcome().getKind()).isEqualTo(invalid);
        assertThat(run.apply(new Report(false, false, false, false, false, false, false)).getOutcome().getKind()).isEqualTo(invalid);
        // a final record the request stated that the resolution denies sending
        assertThat(run.apply(new Report(true, false, true, true, false, false, false)).getOutcome().getKind()).isEqualTo(invalid);
        // a recovery that acts after the original committed, one that is skipped after it did not, and one that claims a value it consumed though it sent a record of its own
        assertThat(run.apply(new Report(true, false, false, false, false, false, false)).getOutcome().getKind()).isEqualTo(invalid);
        assertThat(run.apply(new Report(false, true, true, false, false, false, false)).getOutcome().getKind()).isEqualTo(invalid);
        assertThat(run.apply(new Report(false, true, false, false, false, false, true)).getOutcome().getKind()).isEqualTo(invalid);
    }

    @Test
    void c307_aPartitionedOffsetRequestThatNamesATopicIsHandedItAndItsReceiptMustNameThatTopicOrTheRunIsInvalid() {
        backend.statesAdvertised = true;
        backend.stateScript = request -> snapshot(request.query(), new StateValue.TopologyValue(List.of(0), List.of(), List.of(new StateValue.GroupCoordinator("g", 0)), List.of()),
                OptionalLong.of(1), ConsistencyGuarantee.AT_LEAST_FRONTIER);
        var declaration = RemoteProto.BindingDeclaration.newBuilder().addOperations("open").addOperations("group_exchange").addOperations("partitioned_offset_commit").addOperations("partitioned_offset_fetch").addOperations("close")
                .setImplementationName("group-tool").setImplementationVersion("1.0.0");
        var plan = RemoteProto.ActorWorkload.newBuilder().setTopic("t")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("committer").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_CLASSIC_GROUP_WIRE).setGroup("g"))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setOpen(RemoteProto.ActorRef.newBuilder().setActor("committer")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#2").setCheckpoint(RemoteProto.AwaitWorkloadCheckpointStep.newBuilder().setName("ready")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#3").setGroupExchange(RemoteProto.ActorGroupExchange.newBuilder().setActor("committer")
                        .setOperation(RemoteProto.ClassicGroupOperation.CLASSIC_GROUP_OPERATION_DISCOVER).setTimeoutMillis(30000).setCoordinatorWitness("coordinator-start")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#4").setPartitionedOffsetCommit(RemoteProto.ActorPartitionedOffsetCommit.newBuilder().setActor("committer").setTimeoutMillis(30000).setTopic("audit")
                        .addOffsets(RemoteProto.ActorCommitOffset.newBuilder().setPartition(0).setOffset(5))))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#5").setPartitionedOffsetFetch(RemoteProto.ActorPartitionedOffsetFetch.newBuilder().setActor("committer").setTimeoutMillis(30000).addPartitions(0)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#6").setClose(RemoteProto.ActorRef.newBuilder().setActor("committer")));
        var built = definition("c307");
        built.getClusterBuilder().addTopics(RemoteProto.TopicSpec.newBuilder().setName("audit").setPartitions(1));
        var definition = built.addSteps(startWorkloadStep()).addSteps(checkpointStep("ready"))
                .addSteps(RemoteProto.ScenarioStep.newBuilder().setWitness(RemoteProto.WitnessStep.newBuilder().setName("coordinator-start").setTiming(RemoteProto.WitnessTiming.WITNESS_TIMING_WHEN_REACHED)
                        .setMinimum(RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER)
                        .setQuery(RemoteProto.StateQuery.newBuilder().setTopology(RemoteProto.TopologyQuery.newBuilder().addGroups("g")))))
                .addSteps(resumeStep("ready")).addSteps(awaitWorkloadStep()).setWorkload(RemoteProto.WorkloadContract.newBuilder().setActorPlan(plan))
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setActorWire(RemoteProto.ActorWireAssertion.newBuilder().addResponses(RemoteProto.ActorWireExpectation.newBuilder().setAction(ordinalRef(3))
                        .setKind(RemoteProto.ActorWireKind.ACTOR_WIRE_KIND_GROUP).setMatch(RemoteProto.ActorWireMatch.ACTOR_WIRE_MATCH_EXACT).addErrorCodes(0))))
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setPartitionedOffset(RemoteProto.PartitionedOffsetAssertion.newBuilder().setActor("committer").setAction(ordinalRef(4))
                        .addExpected(RemoteProto.ActorPartitionOffset.newBuilder().setPartition(0).setOffset(5))))
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setPartitionedOffset(RemoteProto.PartitionedOffsetAssertion.newBuilder().setActor("committer").setAction(ordinalRef(5))
                        .addExpected(RemoteProto.ActorPartitionOffset.newBuilder().setPartition(0).setAbsent(true)))).build();
        // what the tool reports as the topic of each receipt: for the commit (which addressed audit) and for the fetch (which addressed the primary topic)
        java.util.function.BiFunction<String, String, RemoteProto.Run> run = (commitTopic, fetchTopic) -> {
            String id = createBound("group-tool-" + java.util.UUID.randomUUID(), definition, declaration);
            serve(attach(id, 1, "process-1"), new java.util.HashMap<>(), invoke -> {
                if (invoke.getRequest().hasGroupExchange())
                    return RemoteProto.ActorCompletionReport.newBuilder().addWireResponses(RemoteProto.ActorWireObservation.newBuilder().setAction(invoke.getAction())
                            .setKind(RemoteProto.ActorWireKind.ACTOR_WIRE_KIND_GROUP).addErrorCodes(0)).build();
                if (invoke.getRequest().hasPartitionedOffsetCommit()) {
                    assertThat(invoke.getRequest().getPartitionedOffsetCommit().getTopic()).as("the commit is handed the topic it addresses").isEqualTo("audit");
                    return RemoteProto.ActorCompletionReport.newBuilder().addActors(RemoteProto.ActorObservation.newBuilder().setActor("committer").addPartitionedOffsets(
                            RemoteProto.ActorPartitionedOffsetObservation.newBuilder().setAction(invoke.getAction()).setTopic(commitTopic)
                                    .addResults(RemoteProto.ActorPartitionOffset.newBuilder().setPartition(0).setOffset(5)))).build();
                }
                if (invoke.getRequest().hasPartitionedOffsetFetch()) {
                    assertThat(invoke.getRequest().getPartitionedOffsetFetch().getTopic()).as("a fetch that names no topic addresses the primary topic").isEmpty();
                    return RemoteProto.ActorCompletionReport.newBuilder().addActors(RemoteProto.ActorObservation.newBuilder().setActor("committer").addPartitionedOffsets(
                            RemoteProto.ActorPartitionedOffsetObservation.newBuilder().setAction(invoke.getAction()).setTopic(fetchTopic)
                                    .addResults(RemoteProto.ActorPartitionOffset.newBuilder().setPartition(0).setAbsent(true)))).build();
                }
                return null;
            });
            return awaitTerminal(id);
        };
        var honest = run.apply("audit", "t");
        assertThat(RUNS.isRunPass(honest)).as("receipts that name the topic each request addressed pass: %s", honest.getOutcome()).isTrue();
        var invalid = RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID;
        assertThat(run.apply("t", "t").getOutcome().getKind()).as("the primary topic's answer for a request that named the second").isEqualTo(invalid);
        assertThat(run.apply("other", "t").getOutcome().getKind()).as("an unrelated topic").isEqualTo(invalid);
        assertThat(run.apply("", "t").getOutcome().getKind()).as("no topic").isEqualTo(invalid);
        assertThat(run.apply("audit", "audit").getOutcome().getKind()).as("the second topic's answer for a request that named none").isEqualTo(invalid);
    }

    @Test
    void c308_aNativeOffsetLookupThatNamesATopicIsHandedItAndItsReceiptMustNameThatTopicOrTheRunIsInvalid() {
        var declaration = RemoteProto.BindingDeclaration.newBuilder().addOperations("open").addOperations("open_direct_consumer").addOperations("native_list_offset").addOperations("close")
                .setImplementationName("lister").setImplementationVersion("1.0.0");
        var plan = RemoteProto.ActorWorkload.newBuilder().setTopic("t")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("reader").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_DIRECT_CONSUMER))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setOpenDirectConsumer(RemoteProto.ActorOpenDirectConsumer.newBuilder().setActor("reader")
                        .addPartitions(RemoteProto.DirectPartitionPosition.newBuilder().setPartition(0).setOffset(0)).setReset(RemoteProto.DirectResetPolicy.DIRECT_RESET_POLICY_EARLIEST)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#2").setNativeListOffset(RemoteProto.ActorNativeListOffset.newBuilder().setActor("reader").setPartition(0).setTimestamp(-1).setTimeoutMillis(30000).setTopic("audit")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#3").setNativeListOffset(RemoteProto.ActorNativeListOffset.newBuilder().setActor("reader").setPartition(0).setTimestamp(-1).setTimeoutMillis(30000)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#4").setClose(RemoteProto.ActorRef.newBuilder().setActor("reader")));
        var built = definition("c308");
        built.getClusterBuilder().addTopics(RemoteProto.TopicSpec.newBuilder().setName("audit").setPartitions(1));
        var definition = built.addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).setWorkload(RemoteProto.WorkloadContract.newBuilder().setActorPlan(plan))
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setActionAnswer(RemoteProto.ActionAnswerAssertion.newBuilder()
                        .addAnswers(RemoteProto.ActionAnswer.newBuilder().setAction(ordinalRef(2)).setListOffset(0))
                        .addAnswers(RemoteProto.ActionAnswer.newBuilder().setAction(ordinalRef(3)).setListOffset(0)))).build();
        // what the tool reports as the topic of each receipt: for the lookup that addressed audit and for the one that addressed the primary topic
        java.util.function.BiFunction<String, String, RemoteProto.Run> run = (auditTopic, primaryTopic) -> {
            String id = createBound("lister-" + java.util.UUID.randomUUID(), definition, declaration);
            serve(attach(id, 1, "process-1"), new java.util.HashMap<>(), invoke -> {
                if (!invoke.getRequest().hasNativeListOffset()) return null;
                var asked = invoke.getRequest().getNativeListOffset().getTopic();
                var reported = asked.equals("audit") ? auditTopic : primaryTopic;
                if (asked.equals("audit")) assertThat(asked).as("the lookup is handed the topic it addresses").isEqualTo("audit");
                return RemoteProto.ActorCompletionReport.newBuilder().addActors(RemoteProto.ActorObservation.newBuilder().setActor("reader").addNativeListOffsets(
                        RemoteProto.ActorListOffsetObservation.newBuilder().setAction(invoke.getAction()).setTopic(reported).setPartition(0).setOffset(0))).build();
            });
            return awaitTerminal(id);
        };
        var honest = run.apply("audit", "t");
        assertThat(RUNS.isRunPass(honest)).as("receipts that name the topic each lookup addressed pass: %s", honest.getOutcome()).isTrue();
        var invalid = RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID;
        assertThat(run.apply("t", "t").getOutcome().getKind()).as("the primary topic's answer for a lookup that named the second").isEqualTo(invalid);
        assertThat(run.apply("other", "t").getOutcome().getKind()).as("an unrelated topic").isEqualTo(invalid);
        assertThat(run.apply("", "t").getOutcome().getKind()).as("no topic").isEqualTo(invalid);
        assertThat(run.apply("audit", "audit").getOutcome().getKind()).as("the second topic's answer for a lookup that named none").isEqualTo(invalid);
    }

    @Test
    void c309_aLeaderEpochCaptureThatNamesATopicIsHandedItAndItsReceiptMustNameThatTopicOrTheRunIsInvalid() {
        var declaration = RemoteProto.BindingDeclaration.newBuilder().addOperations("open").addOperations("capture_leader_epoch").addOperations("wire_connect").addOperations("epoch_end_offset").addOperations("close")
                .setImplementationName("epoch-reader").setImplementationVersion("1.0.0");
        var plan = RemoteProto.ActorWorkload.newBuilder().setTopic("t")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("probe").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_WIRE))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setOpen(RemoteProto.ActorRef.newBuilder().setActor("probe")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#2").setCaptureLeaderEpoch(RemoteProto.ActorCaptureLeaderEpoch.newBuilder().setActor("probe").setPartition(0).setTimeoutMillis(30000).setTopic("audit")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#3").setCaptureLeaderEpoch(RemoteProto.ActorCaptureLeaderEpoch.newBuilder().setActor("probe").setPartition(0).setTimeoutMillis(30000)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#4").setWireConnect(RemoteProto.ActorWireConnect.newBuilder().setActor("probe").setPartition(0).setTimeoutMillis(30000).setRouteTopic("audit")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#5").setEpochEndOffset(RemoteProto.ActorEpochEndOffset.newBuilder().setActor("probe").setPartition(0).setTimeoutMillis(30000)
                        .setCurrent(ordinalRef(2)).setRequested(ordinalRef(2))))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#6").setClose(RemoteProto.ActorRef.newBuilder().setActor("probe")));
        var built = definition("c309");
        built.getClusterBuilder().addTopics(RemoteProto.TopicSpec.newBuilder().setName("audit").setPartitions(1));
        var definition = built.addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).setWorkload(RemoteProto.WorkloadContract.newBuilder().setActorPlan(plan))
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setActionAnswer(RemoteProto.ActionAnswerAssertion.newBuilder()
                        .addAnswers(RemoteProto.ActionAnswer.newBuilder().setAction(ordinalRef(5)).setEpochEndOffset(0)))).build();
        // what the tool reports as the topic of each capture: for the capture that addressed audit and for the one that addressed the primary topic
        java.util.function.BiFunction<String, String, RemoteProto.Run> run = (auditTopic, primaryTopic) -> {
            String id = createBound("epoch-reader-" + java.util.UUID.randomUUID(), definition, declaration);
            serve(attach(id, 1, "process-1"), new java.util.HashMap<>(), invoke -> {
                var request = invoke.getRequest();
                if (request.hasCaptureLeaderEpoch()) {
                    var asked = request.getCaptureLeaderEpoch().getTopic();
                    var reported = asked.equals("audit") ? auditTopic : primaryTopic;
                    return RemoteProto.ActorCompletionReport.newBuilder().addActors(RemoteProto.ActorObservation.newBuilder().setActor("probe").addLeaderEpochs(
                            RemoteProto.ActorLeaderEpochCapture.newBuilder().setAction(invoke.getAction()).setTopic(reported).setPartition(0).setBroker(0).setEpoch(5)
                                    .setTopicId(asked.equals("audit") ? "1".repeat(32) : "2".repeat(32)))).build();
                }
                if (request.hasEpochEndOffset()) {
                    var result = RemoteProto.EpochEndOffsetResult.newBuilder().setErrorCode(0).setEpoch(5).setEndOffset(0);
                    return RemoteProto.ActorCompletionReport.newBuilder().addActors(RemoteProto.ActorObservation.newBuilder().setActor("probe").addEpochEndOffsets(
                            RemoteProto.ActorEpochEndOffsetObservation.newBuilder().setAction(invoke.getAction()).setCurrentEpoch(5).setRequestedEpoch(5).setSelected(result).setDirect(result))).build();
                }
                return null;
            });
            return awaitTerminal(id);
        };
        var honest = run.apply("audit", "t");
        assertThat(RUNS.isRunPass(honest)).as("receipts that name the topic each capture addressed pass: %s", honest.getOutcome()).isTrue();
        var invalid = RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID;
        assertThat(run.apply("t", "t").getOutcome().getKind()).as("the primary topic's capture for a request that named the second").isEqualTo(invalid);
        assertThat(run.apply("other", "t").getOutcome().getKind()).as("an unrelated topic").isEqualTo(invalid);
        assertThat(run.apply("", "t").getOutcome().getKind()).as("no topic").isEqualTo(invalid);
        assertThat(run.apply("audit", "audit").getOutcome().getKind()).as("the second topic's capture for a request that named none").isEqualTo(invalid);
    }

    @Test
    void c310_aKeyedProduceThatNamesATopicIsHandedItAndItsReceiptMustNameThatTopicOrTheRunIsInvalid() {
        var declaration = RemoteProto.BindingDeclaration.newBuilder().addOperations("open_keyed_producer").addOperations("produce_keyed").addOperations("close")
                .setImplementationName("keyed-writer").setImplementationVersion("1.0.0");
        java.util.function.Function<String, RemoteProto.ActorKeyedBatchObservation.Builder> batchOf = topic -> RemoteProto.ActorKeyedBatchObservation.newBuilder().setTopic(topic);
        var plan = RemoteProto.ActorWorkload.newBuilder().setTopic("t")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("writer").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_PRODUCER).setMaxInflight(1))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setOpenKeyedProducer(RemoteProto.ActorOpenKeyedProducer.newBuilder().setActor("writer")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#2").setProduceKeyed(RemoteProto.ActorProduceKeyed.newBuilder().setActor("writer").setBatchSize(2).setPartitionLimit(2).setTimeoutMillis(30000).setTopic("audit")
                        .addRecords(RemoteProto.KeyedInputRecord.newBuilder().setKey("a").setValue("a")).addRecords(RemoteProto.KeyedInputRecord.newBuilder().setKey("b").setValue("b"))))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#3").setProduceKeyed(RemoteProto.ActorProduceKeyed.newBuilder().setActor("writer").setBatchSize(2).setPartitionLimit(1).setTimeoutMillis(30000)
                        .addRecords(RemoteProto.KeyedInputRecord.newBuilder().setKey("c").setValue("c")).addRecords(RemoteProto.KeyedInputRecord.newBuilder().setKey("d").setValue("d"))))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#4").setClose(RemoteProto.ActorRef.newBuilder().setActor("writer")));
        var built = definition("c310");
        built.getClusterBuilder().addTopics(RemoteProto.TopicSpec.newBuilder().setName("audit").setPartitions(2));
        // each batch is judged on the complete logs of its own topic, which the scripted state returns as the honest client's records would have left them
        var definition = built.addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep())
                .addSteps(witnessQuery("log-audit-0", logQuery("audit", 0), RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED))
                .addSteps(witnessQuery("log-audit-1", logQuery("audit", 1), RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED))
                .addSteps(witnessQuery("log-t-0", logQuery("t", 0), RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED))
                .setWorkload(RemoteProto.WorkloadContract.newBuilder().setActorPlan(plan))
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setActionAnswer(RemoteProto.ActionAnswerAssertion.newBuilder()
                        .addAnswers(RemoteProto.ActionAnswer.newBuilder().setAction(ordinalRef(2)).setKeyedDestinations(RemoteProto.KeyedDestinationsAnswer.getDefaultInstance()))
                        .addAnswers(RemoteProto.ActionAnswer.newBuilder().setAction(ordinalRef(3)).setKeyedDestinations(RemoteProto.KeyedDestinationsAnswer.getDefaultInstance()))))
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setKeyedLog(RemoteProto.KeyedLogAssertion.newBuilder().setActor("writer").addProduce(ordinalRef(2)).setTopic("audit")
                        .addLogWitnesses("log-audit-0").addLogWitnesses("log-audit-1")))
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setKeyedLog(RemoteProto.KeyedLogAssertion.newBuilder().setActor("writer").addProduce(ordinalRef(3)).setTopic("t")
                        .addLogWitnesses("log-t-0")))
                .build();
        backend.statesAdvertised = true;
        backend.logsAdvertised = true;
        backend.stateScript = request -> {
            var read = (StateQuery.LogRead) request.query();
            var records = read.partition().partition() != 0 ? List.<StateValue.LogRecord>of()
                    : read.partition().topic().equals("audit") ? List.of(new StateValue.LogRecord(0, "a".getBytes(), "a".getBytes()), new StateValue.LogRecord(1, "b".getBytes(), "b".getBytes()))
                    : List.of(new StateValue.LogRecord(0, "c".getBytes(), "c".getBytes()), new StateValue.LogRecord(1, "d".getBytes(), "d".getBytes()));
            return snapshot(read, new StateValue.LogValue(0, records.size(), records, true), OptionalLong.empty(), ConsistencyGuarantee.UNORDERED);
        };
        // what the tool reports as the topic of each batch: for the batch that addressed audit and for the one that addressed the primary topic
        java.util.function.BiFunction<String, String, RemoteProto.Run> run = (auditTopic, primaryTopic) -> {
            String id = createBound("keyed-writer-" + java.util.UUID.randomUUID(), definition, declaration);
            serve(attach(id, 1, "process-1"), new java.util.HashMap<>(), invoke -> {
                if (!invoke.getRequest().hasProduceKeyed()) return null;
                var asked = invoke.getRequest().getProduceKeyed().getTopic();
                var batch = batchOf.apply(asked.equals("audit") ? auditTopic : primaryTopic).setAction(invoke.getAction());
                if (!asked.equals("audit") && !asked.isEmpty()) throw new AssertionError("a batch that names no second topic is handed none, got " + asked);
                int partition = 0;
                long offset = 0;
                for (var record : invoke.getRequest().getProduceKeyed().getRecordsList())
                    batch.addRecords(RemoteProto.KeyedRecordObservation.newBuilder().setPartition(partition).setOffset(offset++).setKey(record.getKey()).setValue(record.getValue()));
                return RemoteProto.ActorCompletionReport.newBuilder().addActors(RemoteProto.ActorObservation.newBuilder().setActor("writer").addKeyedBatches(batch)).build();
            });
            return awaitTerminal(id);
        };
        var honest = run.apply("audit", "t");
        assertThat(RUNS.isRunPass(honest)).as("receipts that name the topic each batch addressed pass: %s", honest.getOutcome()).isTrue();
        var invalid = RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID;
        assertThat(run.apply("t", "t").getOutcome().getKind()).as("the primary topic's batch for a request that named the second").isEqualTo(invalid);
        assertThat(run.apply("other", "t").getOutcome().getKind()).as("an unrelated topic").isEqualTo(invalid);
        assertThat(run.apply("", "t").getOutcome().getKind()).as("no topic").isEqualTo(invalid);
        assertThat(run.apply("audit", "audit").getOutcome().getKind()).as("the second topic's batch for a request that named none").isEqualTo(invalid);
    }

    @Test
    void c311_aFetchAddressedByAnIdentityTheApplicationFoundItselfIsAnsweredByAReceiptThatNamesThatIdentityAndCarriesNoExtentOrTheRunIsInvalid() {
        var declaration = RemoteProto.BindingDeclaration.newBuilder().addOperations("open").addOperations("wire_connect").addOperations("wire_partition_read").addOperations("close")
                .setImplementationName("fetching-application").setImplementationVersion("1.0.0");
        var fetch = RemoteProto.ActorWirePartitionRead.newBuilder().setActor("wire").setPartition(0).setOperation(RemoteProto.PartitionReadOperation.PARTITION_READ_OPERATION_FETCH).setVersion(16).setCurrentEpoch(-1).setTimeoutMillis(5000);
        var plan = RemoteProto.ActorWorkload.newBuilder().setTopic("t")
                .addActors(RemoteProto.WorkloadActor.newBuilder().setId("wire").setRole(RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_WIRE))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setOpen(RemoteProto.ActorRef.newBuilder().setActor("wire")))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#2").setWireConnect(RemoteProto.ActorWireConnect.newBuilder().setActor("wire").setPartition(0).setTimeoutMillis(5000)))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#3").setWirePartitionRead(fetch))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#4").setWirePartitionRead(fetch))
                .addActions(RemoteProto.ActorAction.newBuilder().setId("#5").setClose(RemoteProto.ActorRef.newBuilder().setActor("wire")));
        java.util.function.IntFunction<RemoteProto.ActorWireExpectation.Builder> expected = n -> RemoteProto.ActorWireExpectation.newBuilder().setAction(ordinalRef(n))
                .setKind(RemoteProto.ActorWireKind.ACTOR_WIRE_KIND_PARTITION_READ).setMatch(RemoteProto.ActorWireMatch.ACTOR_WIRE_MATCH_EXACT).addErrorCodes(0);
        var definition = definition("c311").clearAssertions().addSteps(startWorkloadStep()).addSteps(awaitWorkloadStep()).setWorkload(RemoteProto.WorkloadContract.newBuilder().setActorPlan(plan))
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setActorWire(RemoteProto.ActorWireAssertion.newBuilder().addResponses(expected.apply(3)).addResponses(expected.apply(4)))).build();
        java.util.function.IntFunction<com.google.protobuf.ByteString> identity = b -> com.google.protobuf.ByteString.copyFrom(new byte[] {(byte) b, (byte) b, (byte) b, (byte) b, (byte) b, (byte) b, (byte) b, (byte) b,
                (byte) b, (byte) b, (byte) b, (byte) b, (byte) b, (byte) b, (byte) b, (byte) b});
        // the receipt the application reports for its n-th Fetch (1 or 2) is the honest one, edited; an edit that returns false reports none
        java.util.function.BiFunction<String, java.util.function.BiPredicate<Integer, RemoteProto.ActorWireFetchObservation.Builder>, RemoteProto.Run> run = (key, edit) -> {
            String id = createBound(key + "-" + java.util.UUID.randomUUID(), definition, declaration);
            int[] n = {0};
            serve(attach(id, 1, "process-1"), new java.util.HashMap<>(), invoke -> {
                var asked = invoke.getRequest().getWirePartitionRead();
                if (!invoke.getRequest().hasWirePartitionRead()) return null;
                if (!asked.getTopic().isEmpty() || asked.getVersion() != 16 || asked.getFetchOffset() != 0 || asked.hasMetadata()) throw new AssertionError("a Fetch v16 names no topic of its own, no explicit Metadata and no offset: " + asked);
                var receipt = RemoteProto.ActorWireFetchObservation.newBuilder().setAction(invoke.getAction()).setPartition(0).setTopicId(identity.apply(0x11)).setErrorCode(0);
                if (!edit.test(++n[0], receipt)) return null;
                return RemoteProto.ActorCompletionReport.newBuilder().addActors(RemoteProto.ActorObservation.newBuilder().setActor("wire").addWireFetches(receipt)).build();
            });
            return awaitTerminal(id);
        };
        var honest = run.apply("c311-honest", (n, receipt) -> true);
        assertThat(RUNS.isRunPass(honest)).as("receipts that name the identity the application found and carry no extent pass: %s", honest.getOutcome()).isTrue();
        var invalid = RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID;
        assertThat(run.apply("c311-extent", (n, receipt) -> { if (n == 1) receipt.setHighWatermark(3).setRecordBytes(60); return true; }).getOutcome().getKind()).as("an extent a Fetch v16 does not answer").isEqualTo(invalid);
        assertThat(run.apply("c311-changed", (n, receipt) -> { if (n == 2) receipt.setTopicId(identity.apply(0x22)); return true; }).getOutcome().getKind()).as("another identity for the actor's second Fetch").isEqualTo(invalid);
        assertThat(run.apply("c311-none", (n, receipt) -> { receipt.clearTopicId(); return true; }).getOutcome().getKind()).as("no identity").isEqualTo(invalid);
        assertThat(run.apply("c311-empty", (n, receipt) -> { receipt.setTopicId(identity.apply(0)); return true; }).getOutcome().getKind()).as("the empty identity").isEqualTo(invalid);
        assertThat(run.apply("c311-missing", (n, receipt) -> n == 1).getOutcome().getKind()).as("a Fetch with no receipt").isEqualTo(invalid);
        assertThat(run.apply("c311-error", (n, receipt) -> { if (n == 2) receipt.setErrorCode(6); return true; }).getOutcome().getKind()).as("an error other than the stated one").isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED);
    }

    @Test
    void c262_aRemoteBindingIsHandedTheTopicEachSendAddressesAndAReceiptForAnotherTopicOrNoReceiptOfItsOwnIsInvalidNeverAPass() {
        var declaration = RemoteProto.BindingDeclaration.newBuilder().addOperations("open").addOperations("produce").addOperations("close")
                .setImplementationName("order-publisher").setImplementationVersion("1.0.0");
        var definition = multiTopicDefinition("c262", "audit").build();
        java.util.function.Function<java.util.function.Function<RemoteProto.BindingInvoke, RemoteProto.ActorCompletionReport>, RemoteProto.Run> run = observe -> {
            String id = createBound("topics-" + java.util.UUID.randomUUID(), definition, declaration);
            serve(attach(id, 1, "process-1"), new java.util.HashMap<>(), observe);
            return awaitTerminal(id);
        };
        java.util.function.BiFunction<RemoteProto.BindingInvoke, String, RemoteProto.ActorCompletionReport> acknowledge = (invoke, topicOfSecond) -> {
            var produce = invoke.getRequest().getProduce();
            boolean second = produce.getRecords(0).getValue().equals("b");
            var record = second ? sent(topicOfSecond, 1, 0, null, "b") : sent("t", 0, 0, null, "a");
            return RemoteProto.ActorCompletionReport.newBuilder().addOperationReceipts(producedReceipt(0, "writer", record).setAction(invoke.getAction())).build();
        };
        // handed what each send addresses, as an input, and the receipts of each topic pass
        var handed = new java.util.ArrayList<String>();
        var passed = run.apply(invoke -> {
            if (!invoke.getRequest().hasProduce()) return null;
            handed.add(invoke.getRequest().getProduce().getTopic());
            return acknowledge.apply(invoke, "audit");
        });
        assertThat(RUNS.isRunPass(passed)).as(passed.toString()).isTrue();
        assertThat(handed).containsExactly("", "audit");
        // the second send acknowledged on the primary topic is another topic's evidence: INVALID, never a pass
        assertThat(run.apply(invoke -> invoke.getRequest().hasProduce() ? acknowledge.apply(invoke, "t") : null).getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
        // no receipt for the second send is a send that was skipped, whatever the first one's receipt says
        assertThat(run.apply(invoke -> invoke.getRequest().hasProduce() && invoke.getRequest().getProduce().getTopic().isEmpty() ? acknowledge.apply(invoke, "audit") : null).getOutcome().getKind())
                .isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID);
    }
}
