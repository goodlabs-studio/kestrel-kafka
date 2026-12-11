// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.grpc.stub.ServerCallStreamObserver;
import java.util.List;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.host.RunLimits;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * {@code HostRuns.stream} against a call whose readiness and cancellation a test controls: delivery stops while the transport is not
 * ready and resumes when the transport says it is, a cancellation while the sender is blocked ends the stream and gives its
 * reservation back, and nothing here sleeps. Each failure is a watched wait, so a stream that is never woken fails the test with
 * what it was waiting on instead of hanging the build.
 */
class HostRunsStreamBackpressureTest {

    private static final long WATCHDOG_MS = 10_000;
    private static final String STREAMER = "kestrel-run-stream";

    /** A call the test drives: ready or not on demand, with the handlers the stream registered and everything it sent. */
    private static final class ControlledCall extends ServerCallStreamObserver<RemoteProto.RunEvent> {
        final AtomicBoolean ready = new AtomicBoolean();
        final AtomicReference<Runnable> onReady = new AtomicReference<>();
        final AtomicReference<Runnable> onCancel = new AtomicReference<>();
        final BlockingQueue<RemoteProto.RunEvent> sent = new LinkedBlockingQueue<>();
        final CountDownLatch completed = new CountDownLatch(1);
        final AtomicBoolean sentWhileNotReady = new AtomicBoolean();

        @Override
        public boolean isReady() {
            return ready.get();
        }

        @Override
        public void onNext(RemoteProto.RunEvent value) {
            if (!ready.get()) {
                sentWhileNotReady.set(true);
            }
            sent.add(value);
        }

        @Override
        public void onError(Throwable t) {
            completed.countDown();
        }

        @Override
        public void onCompleted() {
            completed.countDown();
        }

        @Override
        public void setOnReadyHandler(Runnable onReadyHandler) {
            onReady.set(onReadyHandler);
        }

        @Override
        public void setOnCancelHandler(Runnable onCancelHandler) {
            onCancel.set(onCancelHandler);
        }

        @Override
        public boolean isCancelled() {
            return false;
        }

        @Override
        public void disableAutoInboundFlowControl() {}

        @Override
        public void disableAutoRequest() {}

        @Override
        public void request(int count) {}

        @Override
        public void setMessageCompression(boolean enable) {}

        @Override
        public void setCompression(String compression) {}

        /** The transport can take more: what gRPC does when its buffer drains. */
        void becomeReady() {
            ready.set(true);
            Runnable handler = onReady.get();
            if (handler != null) {
                handler.run();
            }
        }

        void cancel() {
            Runnable handler = onCancel.get();
            if (handler != null) {
                handler.run();
            }
        }
    }

    private static RemoteScenarios.Launch plan() {
        RemoteProto.ScenarioDefinition definition = RemoteProto.ScenarioDefinition.newBuilder().setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setNone(com.google.protobuf.Empty.getDefaultInstance()))
                .setSchemaVersion(1).setName("backpressure")
                .setCluster(RemoteProto.ClusterSpec.newBuilder().setBrokers(1)
                        .setKafkaRelease(RemoteProto.KafkaRelease.newBuilder().setMajor(3).setMinor(7)))
                .setDeadlineMillis(1000)
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder()
                        .setRequestObserved(RemoteProto.RequestObservedAssertion.newBuilder().setApiKey(0).setAtLeast(1)))
                .build();
        RemoteProto.CreateRunRequest request = RemoteProto.CreateRunRequest.newBuilder().setDefinition(definition).addRequiredFeatures("scenario.workload-contract.v1")
                .setTarget(RemoteProto.ExecutionTarget.newBuilder().setBackend("absent")).build();
        return RemoteScenarios.launch(request, RemoteScenarios.toPlan(definition, false),
                RemoteScenarios.toTarget(request, Set.of("absent")));
    }

    /** A run that ends at once (its backend is absent), so it holds events and a terminal one for a stream to send. */
    private static String terminalRun(HostRuns runs) {
        String id = runs.create("backpressure", plan()).getCreateRun().getRunId();
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(WATCHDOG_MS);
        while (runs.get(id).getState() != RemoteProto.RunState.RUN_STATE_TERMINAL) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("the run did not end");
            }
            Thread.onSpinWait();
        }
        return id;
    }

    private static Thread streamer() {
        return Thread.getAllStackTraces().keySet().stream().filter(t -> t.getName().equals(STREAMER) && t.isAlive()).findFirst().orElse(null);
    }

    /** Returns once the stream's sending thread is blocked in the readiness gate. A stream that never gets there fails. */
    private static Thread awaitBlockedInTheGate() {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(WATCHDOG_MS);
        while (System.nanoTime() < deadline) {
            Thread t = streamer();
            if (t != null && t.getState() == Thread.State.WAITING
                    && java.util.Arrays.stream(t.getStackTrace()).anyMatch(f -> f.getClassName().endsWith("ReadyGate"))) {
                return t;
            }
            Thread.onSpinWait();
        }
        Thread t = streamer();
        throw new AssertionError("the stream never blocked on the transport's readiness; its thread is "
                + (t == null ? "gone" : t.getState() + " at " + (t.getStackTrace().length > 0 ? t.getStackTrace()[0] : "?")));
    }

    private static void awaitStreamerGone() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(WATCHDOG_MS);
        Thread t;
        while ((t = streamer()) != null) {
            if (System.nanoTime() > deadline) {
                t.interrupt();
                throw new AssertionError("the stream's thread did not end; it is " + t.getState() + " at "
                        + (t.getStackTrace().length > 0 ? t.getStackTrace()[0] : "?"));
            }
            t.join(5);
        }
    }

    private static HostRuns newRuns(BackendRegistry registry) {
        return new HostRuns(registry, RunLimits.defaults().withMaxStreamsPerRun(1), false);
    }

    @Test
    void nothingIsSentWhileTheTransportIsNotReadyAndTheStreamResumesAndEndsWhenItIs() throws Exception {
        try (BackendRegistry registry = BackendRegistry.of(List.of())) {
            HostRuns runs = newRuns(registry);
            ControlledCall call = new ControlledCall();
            try {
                String id = terminalRun(runs);
                runs.stream(id, java.util.OptionalLong.empty(), call);
                assertThat(call.onReady.get()).as("the stream registers for the transport's readiness").isNotNull();
                assertThat(call.onCancel.get()).as("and for the call's cancellation").isNotNull();

                awaitBlockedInTheGate();
                assertThat(call.sent).as("an event is held back while the transport is not ready").isEmpty();
                assertThat(call.sentWhileNotReady).isFalse();

                call.becomeReady();
                assertThat(call.completed.await(WATCHDOG_MS, TimeUnit.MILLISECONDS))
                        .as("the stream resumes on readiness and reaches its terminal event").isTrue();
                assertThat(call.sent).isNotEmpty();
                assertThat(call.sent.stream().anyMatch(RemoteProto.RunEvent::hasTerminal)).isTrue();
                assertThat(call.sentWhileNotReady).as("nothing was ever written to a transport that was not ready").isFalse();
                awaitStreamerGone();
            } finally {
                call.cancel();
                runs.shutdown();
            }
        }
    }

    @Test
    void aCancellationWhileBlockedEndsTheStreamAndGivesItsReservationBack() throws Exception {
        try (BackendRegistry registry = BackendRegistry.of(List.of())) {
            HostRuns runs = newRuns(registry);
            ControlledCall first = new ControlledCall();
            ControlledCall second = new ControlledCall();
            try {
                String id = terminalRun(runs);
                runs.stream(id, java.util.OptionalLong.empty(), first);
                awaitBlockedInTheGate();

                // The control: the limit is one, so while the first stream holds its reservation another is refused.
                assertThatThrownBy(() -> runs.stream(id, java.util.OptionalLong.empty(), new ControlledCall()))
                        .as("a second stream while the first is open").isInstanceOf(io.grpc.StatusRuntimeException.class);

                first.cancel();
                awaitStreamerGone();
                assertThat(first.sent).as("a cancelled stream sends nothing more").isEmpty();

                second.ready.set(true);
                runs.stream(id, java.util.OptionalLong.empty(), second);
                assertThat(second.completed.await(WATCHDOG_MS, TimeUnit.MILLISECONDS))
                        .as("the reservation of the cancelled stream was given back, so another is admitted and completes").isTrue();
            } finally {
                first.cancel();
                second.cancel();
                runs.shutdown();
            }
        }
    }
}
