// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import static org.assertj.core.api.Assertions.assertThat;

import io.grpc.stub.StreamObserver;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.host.BindingLimits;
import studio.goodlabs.kafka.kestrel.host.ManualBindingTimers;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * A run is terminal for every reader before the run tells its binding session (the session is told after the run's monitors are released). An attach
 * that follows what a caller already saw, the run ended, must therefore be answered with the ended run and never as a stale epoch of a session that had
 * merely released (the flake of the conformance row C250): the session is told first, on the same ordered lane. The race is fixed here by ordering the
 * calls, with nothing scheduled and nothing slept.
 */
class BoundSessionAttachAfterEndTest {
    private static final class Capture implements StreamObserver<RemoteProto.BindingHostMessage> {
        final List<RemoteProto.BindingHostMessage> messages = new ArrayList<>();
        boolean completed;

        @Override public void onNext(RemoteProto.BindingHostMessage m) { messages.add(m); }
        @Override public void onError(Throwable t) { completed = true; }
        @Override public void onCompleted() { completed = true; }
    }

    @Test void anAttachAfterTheRunWasSeenTerminalButBeforeTheSessionWasToldIsAnsweredWithTheEndedRunNeverAFence() {
        var terminal = new AtomicBoolean();
        var declaration = BindingDeclarations.decode(RemoteProto.BindingDeclaration.newBuilder().addOperations("open").build());
        var session = new BoundSession("run-1", null, null, declaration, BindingLimits.defaults().withTimers(new ManualBindingTimers()), 120_000, event -> {},
                () -> RemoteProto.Run.newBuilder().setState(terminal.get() ? RemoteProto.RunState.RUN_STATE_TERMINAL : RemoteProto.RunState.RUN_STATE_RUNNING).build());
        var attach = RemoteProto.BindingAttach.newBuilder().setConsumerInstanceId("process-1").setDeclarationDigest(declaration.digest()).build();

        // the first session attaches, the run is cancelled, and the consumer confirms it released: nothing is left to attach to, but the session was not told the run ended
        var first = new Capture();
        var firstObserver = session.observer("s1", first);
        session.attach("s1", 1, attach);
        session.lane().submit(new BindingMachine.In.CancelRequested());
        firstObserver.onNext(RemoteProto.BindingClientMessage.newBuilder().setEpoch(1).setClosed(RemoteProto.BindingClosed.getDefaultInstance()).build());
        assertThat(session.lane().machine().released()).isTrue();

        // a caller saw the run terminal (the cancel answered) and attaches at once
        terminal.set(true);
        var late = new Capture();
        session.observer("s2", late);
        session.attach("s2", 2, attach);

        assertThat(late.messages).isNotEmpty();
        var told = late.messages.get(0);
        assertThat(told.hasFence()).as("a fence says the epoch is stale, which is not what an ended run is: %s", told).isFalse();
        assertThat(told.hasAttached()).isTrue();
        assertThat(told.getAttached().getRun().getState()).isEqualTo(RemoteProto.RunState.RUN_STATE_TERMINAL);
        assertThat(told.getAttached().getResumeExpected()).isFalse();
        assertThat(late.completed).as("the stream ends after it").isTrue();
    }
}
