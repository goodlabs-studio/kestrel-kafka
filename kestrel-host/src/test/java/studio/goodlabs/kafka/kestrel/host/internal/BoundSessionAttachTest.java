// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.host.internal;

import static org.assertj.core.api.Assertions.assertThat;

import io.grpc.stub.StreamObserver;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.host.BindingLimits;
import studio.goodlabs.kafka.kestrel.host.ManualBindingTimers;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * C250: an attach made after the run was seen to end is answered with the terminal run. A run's outcome is visible to {@code CancelRun} and
 * {@code GetRun} a moment before the engine's thread hands {@code RunEnded} to the session's lane; the test holds exactly that moment (the outcome
 * is recorded, the lane has not been told) and attaches in it, so the answer cannot depend on which thread was scheduled first.
 */
class BoundSessionAttachTest {

    private static final String DIGEST = "digest-1";

    private static final class Recorder implements StreamObserver<RemoteProto.BindingHostMessage> {
        final List<RemoteProto.BindingHostMessage> messages = new ArrayList<>();
        boolean completed;
        @Override public void onNext(RemoteProto.BindingHostMessage m) { messages.add(m); }
        @Override public void onError(Throwable t) { throw new AssertionError("the stream is not refused", t); }
        @Override public void onCompleted() { completed = true; }
    }

    private static RemoteProto.BindingAttach attach() {
        return RemoteProto.BindingAttach.newBuilder().setConsumerInstanceId("process-1").setDeclarationDigest(DIGEST).build();
    }

    @Test void anAttachAfterTheOutcomeIsRecordedIsAnsweredWithTheTerminalRunEvenBeforeTheLaneWasToldTheRunEnded() {
        var timers = new ManualBindingTimers();
        var ended = new AtomicBoolean();
        var session = new BoundSession("run-1", null, null, new BindingDeclarations.Decoded(null, DIGEST, Set.of(), List.of(), null),
                BindingLimits.defaults().withTimers(timers), 600_000, event -> {},
                () -> RemoteProto.Run.newBuilder().setState(ended.get() ? RemoteProto.RunState.RUN_STATE_TERMINAL : RemoteProto.RunState.RUN_STATE_RUNNING).build(),
                ended::get);
        session.lane().command(new BindingMachine.In.AwaitAttach());
        var first = new Recorder();
        var firstObserver = session.observer("s1", first);
        session.attach("s1", 1, attach());
        // the run is cancelled and the consumer confirms its release: the session is released but the run's end has not reached the lane
        session.lane().submit(new BindingMachine.In.CancelRequested());
        firstObserver.onNext(RemoteProto.BindingClientMessage.newBuilder().setEpoch(1).setClosed(RemoteProto.BindingClosed.getDefaultInstance()).build());
        assertThat(session.lane().machine().released()).isTrue();
        assertThat(session.lane().machine().phase()).as("the lane has not been told the run ended").isEqualTo(BindingMachine.Phase.CANCELLING);

        ended.set(true); // the outcome is recorded and visible; RunEnded is still on its way to the lane
        var late = new Recorder();
        session.observer("s2", late);
        session.attach("s2", 2, attach());

        assertThat(late.messages).hasSize(1);
        var told = late.messages.get(0);
        assertThat(told.hasAttached()).as("an attach after the end is told the terminal run, not fenced: %s", told).isTrue();
        assertThat(told.getAttached().getRun().getState()).isEqualTo(RemoteProto.RunState.RUN_STATE_TERMINAL);
        assertThat(told.getAttached().getResumeExpected()).isFalse();
        assertThat(late.completed).as("the stream ends after it").isTrue();
        assertThat(session.lane().machine().phase()).isEqualTo(BindingMachine.Phase.TERMINAL);
    }
}
