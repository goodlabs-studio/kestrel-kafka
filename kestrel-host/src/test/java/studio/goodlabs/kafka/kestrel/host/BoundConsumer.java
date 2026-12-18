// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host;

import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientResponseObserver;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * A remote consumer of a bound run as a test writes one: the plain generated stream, one message at a time, nothing of KESTREL's. It holds no recipe and
 * decides nothing; the test says what the consumer does and when, which is how every state of the session is reached and every race fixed.
 */
final class BoundConsumer {

    /** The end of the host's stream, in the inbox: clean or with the failure that ended it. */
    record Ended(Throwable failure) {}

    private final BlockingQueue<Object> inbox = new LinkedBlockingQueue<>();
    private final java.util.concurrent.atomic.AtomicReference<ClientCallStreamObserver<RemoteProto.BindingClientMessage>> call = new java.util.concurrent.atomic.AtomicReference<>();
    final String instance;
    long epoch;

    private BoundConsumer(RemoteClient client, String instance, long epoch) {
        this.instance = instance;
        this.epoch = epoch;
        client.scenariosAsync.openBindingSession(new ClientResponseObserver<RemoteProto.BindingClientMessage, RemoteProto.BindingHostMessage>() {
            @Override public void beforeStart(ClientCallStreamObserver<RemoteProto.BindingClientMessage> requestStream) { call.set(requestStream); }
            @Override public void onNext(RemoteProto.BindingHostMessage message) { inbox.add(message); }
            @Override public void onError(Throwable t) { inbox.add(new Ended(t)); }
            @Override public void onCompleted() { inbox.add(new Ended(null)); }
        });
    }

    /** Opens a stream and sends Attach for {@code runId}; the host's first answer is {@link #next}. */
    static BoundConsumer attach(RemoteClient client, String hostInstance, String runId, String digest, long epoch, String instance) {
        var consumer = new BoundConsumer(client, instance, epoch);
        consumer.send(RemoteProto.BindingClientMessage.newBuilder().setEpoch(epoch).setAttach(RemoteProto.BindingAttach.newBuilder()
                .setRunId(runId).setHostInstanceId(hostInstance).setDeclarationDigest(digest).setConsumerInstanceId(instance)
                .addRequiredFeatures("scenario.binding-session.v1")).build());
        return consumer;
    }

    /** A stream whose first message is not an Attach, or that names no run: for the refusals of the first message. */
    static BoundConsumer raw(RemoteClient client, RemoteProto.BindingClientMessage first) {
        var consumer = new BoundConsumer(client, "raw", first.getEpoch());
        consumer.send(first);
        return consumer;
    }

    void send(RemoteProto.BindingClientMessage message) { call.get().onNext(message); }

    private RemoteProto.BindingClientMessage.Builder message() { return RemoteProto.BindingClientMessage.newBuilder().setEpoch(epoch); }

    /** The host's next message, or the end of the stream; a test that expects nothing more checks {@link #nothingPending}. */
    Object nextOrEnd() {
        try {
            var next = inbox.poll(60, TimeUnit.SECONDS);
            if (next == null) throw new AssertionError("the host sent nothing within 60s");
            return next;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError(interrupted);
        }
    }

    RemoteProto.BindingHostMessage next() {
        var next = nextOrEnd();
        if (next instanceof Ended ended) throw new AssertionError("the host ended the stream: " + (ended.failure() == null ? "cleanly" : ended.failure().toString()));
        return (RemoteProto.BindingHostMessage) next;
    }

    /** The host's next message, which must be of {@code kind}. */
    RemoteProto.BindingHostMessage next(RemoteProto.BindingHostMessage.BodyCase kind) {
        var message = next();
        if (message.getBodyCase() != kind) throw new AssertionError("expected " + kind + " and the host sent " + message);
        return message;
    }

    /** The next message that is not a heartbeat ping (which a consumer answers and a test about something else does not care for). */
    RemoteProto.BindingHostMessage nextExceptPing() {
        while (true) {
            var message = next();
            if (message.getBodyCase() == RemoteProto.BindingHostMessage.BodyCase.PING) { pong(message.getPing().getNonce()); continue; }
            return message;
        }
    }

    boolean nothingPending() { return inbox.isEmpty(); }

    // ---- what a consumer says ----

    void ack(String subject, int delivery) { send(message().setDeliveryAck(RemoteProto.BindingDeliveryAck.newBuilder().setSubjectId(subject).setDelivery(delivery)).build()); }

    void opened(String openId) { send(message().setOpened(RemoteProto.BindingOpened.newBuilder().setOpenId(openId)).build()); }

    void receipt(String invocation, RemoteProto.ActorCompletionReport report) {
        send(message().setReceipt(RemoteProto.BindingReceipt.newBuilder().setInvocationId(invocation).setReport(report)).build());
    }

    void done(String invocation) {
        send(message().setReceipt(RemoteProto.BindingReceipt.newBuilder().setInvocationId(invocation).setDone(RemoteProto.BindingDone.getDefaultInstance())).build());
    }

    void intervened(RemoteProto.InterventionBinding choice) {
        send(message().setInterventionReceipt(RemoteProto.InterventionReceipt.newBuilder().setBinding(choice)).build());
    }

    void failure(String invocation, RemoteProto.BindingFailureKind kind, String detail) {
        send(message().setFailure(RemoteProto.BindingFailure.newBuilder().setInvocationId(invocation).setKind(kind).setDetail(detail)).build());
    }

    void pong(long nonce) { send(message().setPong(RemoteProto.BindingPong.newBuilder().setNonce(nonce)).build()); }

    void closed() { send(message().setClosed(RemoteProto.BindingClosed.getDefaultInstance()).build()); }

    void resume(String subject, RemoteProto.BindingResumeState state) {
        send(message().setResume(RemoteProto.BindingResume.newBuilder().setSubjectId(subject).setState(state)).build());
    }

    void resume(String subject, RemoteProto.BindingResumeState state, RemoteProto.BindingReceipt receipt) {
        send(message().setResume(RemoteProto.BindingResume.newBuilder().setSubjectId(subject).setState(state).setReceipt(receipt)).build());
    }

    /** The connection drops: the consumer's side cancels the call, as a crashed or disconnected process does. */
    void drop() { call.get().cancel("the connection dropped", null); }

    /** The consumer ends its stream cleanly. */
    void complete() { call.get().onCompleted(); }
}
