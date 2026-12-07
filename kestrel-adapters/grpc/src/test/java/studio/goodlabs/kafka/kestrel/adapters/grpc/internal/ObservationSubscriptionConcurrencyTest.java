// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.grpc.internal;

import static org.assertj.core.api.Assertions.assertThat;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.GrpcBackendOptions;
import studio.goodlabs.kafka.kestrel.adapters.grpc.wire.ControlProto;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSessionId;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;

/** Force reentry and concurrent admission at the actual generated stub's ClientCall boundary. */
class ObservationSubscriptionConcurrencyTest {
    private static final long WATCHDOG_SECONDS = 10;

    @Test
    void initialCreditCannotReenterTheStartWrite() {
        ScriptedCall call = new ScriptedCall();
        Subscriber subscriber = new Subscriber();
        subscriber.onEstablished = () -> subscriber.subscription.request(1);
        start(call, subscriber);
        assertThat(call.trace).containsExactly("START_ENTER", "START_EXIT", "CREDIT_ENTER", "CREDIT_EXIT");
        assertThat(subscriber.errors).isEmpty();
    }

    @Test
    void concurrentCancelCannotOverlapAnAdmittedCreditWrite() throws Exception {
        ScriptedCall call = new ScriptedCall();
        Subscriber subscriber = new Subscriber();
        start(call, subscriber);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        call.onCredit = () -> {
            entered.countDown();
            await(release);
        };
        ExecutorService actors = Executors.newFixedThreadPool(2);
        try {
            var credit = actors.submit(() -> subscriber.subscription.request(1));
            await(entered);
            // Admission is nonblocking while a different actor owns the serial drainer.
            // Both the old implementation and the mailbox admit this cancellation before
            // the gate opens; only the old one executes it inside the credit write.
            actors.submit(subscriber.subscription::cancel).get(WATCHDOG_SECONDS, TimeUnit.SECONDS);
            release.countDown();
            credit.get(WATCHDOG_SECONDS, TimeUnit.SECONDS);
            subscriber.subscription.request(1);
            subscriber.subscription.cancel();
            assertThat(call.trace).containsExactly("START_ENTER", "START_EXIT", "CREDIT_ENTER", "CREDIT_EXIT", "CANCEL");
            assertThat(subscriber.errors).isEmpty();
            assertThat(subscriber.completions).isZero();
        } finally {
            release.countDown();
            actors.shutdownNow();
            assertThat(actors.awaitTermination(WATCHDOG_SECONDS, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void reentrantInvalidDemandCannotCancelInsideACreditWrite() {
        ScriptedCall call = new ScriptedCall();
        Subscriber subscriber = new Subscriber();
        start(call, subscriber);
        call.onCredit = () -> subscriber.subscription.request(0);
        subscriber.subscription.request(1);
        subscriber.subscription.request(1);
        assertThat(call.trace).containsExactly("START_ENTER", "START_EXIT", "CREDIT_ENTER", "CREDIT_EXIT", "CANCEL");
        assertThat(subscriber.errors).singleElement().isInstanceOf(IllegalArgumentException.class);
        assertThat(subscriber.completions).isZero();
    }

    @Test
    void transportFailureDuringCreditIsDeliveredOnceWithoutCancellingTheClosedCall() {
        ScriptedCall call = new ScriptedCall();
        Subscriber subscriber = new Subscriber();
        start(call, subscriber);
        call.onCredit = () -> call.end(Status.UNAVAILABLE.withDescription("scripted transport failure"));
        subscriber.subscription.request(1);
        subscriber.subscription.request(1);
        assertThat(call.trace).containsExactly("START_ENTER", "START_EXIT", "CREDIT_ENTER", "CREDIT_EXIT");
        assertThat(subscriber.errors).singleElement().isInstanceOf(BackendError.TransportFailure.class);
        assertThat(subscriber.completions).isZero();
    }

    @Test
    void completionDuringCreditIsDeliveredOnceAndStopsFurtherDemand() {
        ScriptedCall call = new ScriptedCall();
        Subscriber subscriber = new Subscriber();
        start(call, subscriber);
        call.onCredit = () -> call.end(Status.OK);
        subscriber.subscription.request(1);
        subscriber.subscription.request(1);
        subscriber.subscription.cancel();
        assertThat(call.trace).containsExactly("START_ENTER", "START_EXIT", "CREDIT_ENTER", "CREDIT_EXIT");
        assertThat(subscriber.errors).isEmpty();
        assertThat(subscriber.completions).isEqualTo(1);
    }

    @Test
    void completionDuringInboundRequestPreventsTheCreditWrite() {
        ScriptedCall call = new ScriptedCall();
        Subscriber subscriber = new Subscriber();
        start(call, subscriber);
        call.onRequest = () -> call.end(Status.OK);
        subscriber.subscription.request(1);
        subscriber.subscription.request(1);
        assertThat(call.trace).containsExactly("START_ENTER", "START_EXIT");
        assertThat(subscriber.errors).isEmpty();
        assertThat(subscriber.completions).isEqualTo(1);
    }

    @Test
    void cancellationFromEventDeliveryPreventsReplenishment() {
        ScriptedCall call = new ScriptedCall();
        Subscriber subscriber = new Subscriber();
        start(call, subscriber);
        subscriber.onEvent = subscriber.subscription::cancel;
        call.onCredit = () -> call.event(1);
        subscriber.subscription.request(Long.MAX_VALUE);
        assertThat(subscriber.events).hasSize(1);
        assertThat(call.trace).containsExactly("START_ENTER", "START_EXIT", "CREDIT_ENTER", "CREDIT_EXIT", "CANCEL");
        assertThat(subscriber.errors).isEmpty();
        assertThat(subscriber.completions).isZero();
    }

    @Test
    void unexpectedIllegalStateExceptionIsNotSilentlyTreatedAsCancellation() {
        assertUnexpectedWriteFailure(new IllegalStateException("scripted write failure"));
    }

    @Test
    void unexpectedIllegalArgumentExceptionIsNotSilentlyTreatedAsCancellation() {
        assertUnexpectedWriteFailure(new IllegalArgumentException("scripted invalid argument"));
    }

    private static void assertUnexpectedWriteFailure(RuntimeException failure) {
        ScriptedCall call = new ScriptedCall();
        Subscriber subscriber = new Subscriber();
        start(call, subscriber);
        call.onCredit = () -> { throw failure; };
        subscriber.subscription.request(1);
        subscriber.subscription.request(1);
        assertThat(subscriber.errors).singleElement().satisfies(error -> {
            assertThat(error).isInstanceOf(BackendError.TransportFailure.class);
            assertThat(error.getCause()).isSameAs(failure);
        });
        assertThat(call.trace).containsExactly("START_ENTER", "START_EXIT", "CREDIT_ENTER", "CREDIT_EXIT", "CANCEL");
    }

    private static void start(ScriptedCall call, Subscriber subscriber) {
        Channel channel = new Channel() {
            @Override
            public String authority() { return "scripted"; }

            @Override
            @SuppressWarnings("unchecked")
            public <ReqT, RespT> ClientCall<ReqT, RespT> newCall(MethodDescriptor<ReqT, RespT> method, CallOptions options) {
                return (ClientCall<ReqT, RespT>) call;
            }
        };
        new ObservationSubscription(new Rpc(channel, GrpcBackendOptions.defaults()),
                new ClusterSessionId("test"), ReplayPosition.startOfSession()).start(subscriber);
    }

    private static void await(CountDownLatch latch) {
        try {
            assertThat(latch.await(WATCHDOG_SECONDS, TimeUnit.SECONDS)).as("test gate reached").isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("test gate interrupted", e);
        }
    }

    private static final class Subscriber implements Flow.Subscriber<ScenarioEvent> {
        private Flow.Subscription subscription;
        private Runnable onEstablished = () -> {};
        private Runnable onEvent = () -> {};
        private final List<ScenarioEvent> events = new ArrayList<>();
        private final List<Throwable> errors = new ArrayList<>();
        private int completions;

        @Override
        public void onSubscribe(Flow.Subscription value) {
            subscription = value;
            onEstablished.run();
        }

        @Override
        public void onNext(ScenarioEvent event) {
            events.add(event);
            onEvent.run();
        }

        @Override
        public void onError(Throwable error) { errors.add(error); }

        @Override
        public void onComplete() { completions++; }
    }

    private static final class ScriptedCall extends ClientCall<ControlProto.ObserveClientMessage, ControlProto.ObserveResponse> {
        private final List<String> trace = Collections.synchronizedList(new ArrayList<>());
        private Listener<ControlProto.ObserveResponse> listener;
        private Runnable onCredit = () -> {};
        private Runnable onRequest = () -> {};

        @Override
        public void start(Listener<ControlProto.ObserveResponse> responseListener, Metadata headers) {
            listener = responseListener;
        }

        @Override
        public void request(int count) { onRequest.run(); }

        @Override
        public void cancel(String message, Throwable cause) { trace.add("CANCEL"); }

        @Override
        public void halfClose() { throw new AssertionError("observation must not half-close"); }

        @Override
        public void sendMessage(ControlProto.ObserveClientMessage message) {
            if (message.hasStart()) {
                trace.add("START_ENTER");
                try {
                    listener.onMessage(ControlProto.ObserveResponse.newBuilder().setSubscribed(
                            ControlProto.ObserveResponse.Subscribed.newBuilder().setNextSequence(1)).build());
                } finally {
                    trace.add("START_EXIT");
                }
            } else {
                assertThat(message.hasCredit()).isTrue();
                trace.add("CREDIT_ENTER");
                try {
                    onCredit.run();
                } finally {
                    trace.add("CREDIT_EXIT");
                }
            }
        }

        private void event(long sequence) {
            ScenarioEvent event = new ScenarioEvent.RuleArmed(new EventId("event-" + sequence), sequence,
                    Instant.EPOCH, new RuleId("rule"), Optional.empty());
            listener.onMessage(ControlProto.ObserveResponse.newBuilder().setEvent(WireMapper.toWire(event)).build());
        }

        private void end(Status status) { listener.onClose(status, new Metadata()); }
    }
}
