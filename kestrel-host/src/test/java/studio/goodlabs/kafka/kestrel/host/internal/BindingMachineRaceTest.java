// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.host.internal.BindingMachine.EndKind;
import studio.goodlabs.kafka.kestrel.host.internal.BindingMachine.Host;
import studio.goodlabs.kafka.kestrel.host.internal.BindingMachine.Msg;
import studio.goodlabs.kafka.kestrel.host.internal.BindingMachine.Phase;
import studio.goodlabs.kafka.kestrel.host.internal.BindingMachine.Resolved;
import studio.goodlabs.kafka.kestrel.host.internal.BindingMachine.ResumeState;
import org.junit.jupiter.api.Tag;

/**
 * Every race of the design's table (consolidation design 8.8.1), each in both orders, decided by lane order alone. Two things that "happen at once" are
 * two events, and the one the lane takes first wins; a test fixes that order by the order of its calls, or, for a timer and a message at one instant, by
 * which was armed first. No test sleeps and no test depends on how threads are scheduled.
 */
@Tag("slice:S7b")
class BindingMachineRaceTest {
    private static final String ACTION = BindingWorld.RUN + "/produce-1";
    private static final String LAST = BindingWorld.RUN + "/close-1";

    private final BindingWorld w = new BindingWorld();

    private void ready() {
        w.awaitAttach();
        w.attach("s1", 1, "consumer-A");
        w.open();
        w.say("s1", 1, new Msg.Opened(BindingWorld.RUN + "/open"));
        assertThat(w.machine.phase()).isEqualTo(Phase.READY);
    }

    // ---- cancel vs receipt ------------------------------------------------------------------------------------------------------

    @Test void cancelProcessedBeforeTheReceiptCancelsTheRunAndTheReceiptIsRecordedLateNeverAdmitted() {
        ready();
        w.invoke("produce-1");
        w.say("s1", 1, new Msg.Ack(ACTION, 1));
        w.cancel();
        assertThat(((Resolved.Ended) w.resolved()).ending().kind()).isEqualTo(EndKind.CANCELLED);
        w.say("s1", 1, new Msg.Receipt(ACTION, "r1"));
        assertThat(w.story()).contains("Late:" + ACTION);
        assertThat(w.admitted).isEmpty();
        assertThat(w.machine.phase()).isEqualTo(Phase.CANCELLING);
        assertThat(w.wire.all(Host.Cancel.class)).as("the consumer is told to stop").hasSize(1);
    }

    @Test void theReceiptProcessedBeforeTheCancelIsAdmittedAndTheCancelStillEndsTheRunWithNoFurtherActionInvoked() {
        ready();
        w.invoke("produce-1");
        w.say("s1", 1, new Msg.Receipt(ACTION, "r1"));
        assertThat(w.resolved()).isEqualTo(new Resolved.Receipt("r1"));
        w.cancel();
        assertThat(w.admitted).containsExactly(ACTION);
        w.invoke("readback-1");
        assertThat(((Resolved.Ended) w.resolved()).ending().kind()).isEqualTo(EndKind.CANCELLED);
        assertThat(w.wire.deliveries(BindingWorld.RUN + "/readback-1")).as("the remaining action is never invoked").isZero();
    }

    @Test void theReceiptOfTheLastActionBeforeACancelIsAdmittedAndTheCancelStillWinsBeforeFinish() {
        ready();
        w.invoke("close-1");
        w.say("s1", 1, new Msg.Receipt(LAST, "r-last"));
        assertThat(w.admitted).containsExactly(LAST);
        w.cancel();
        w.finish();
        assertThat(w.wire.all(Host.Finish.class)).as("a cancelled run is told to stop, not that it finished").isEmpty();
        assertThat(w.wire.all(Host.Cancel.class)).hasSize(1);
        assertThat(w.machine.ending().kind()).isEqualTo(EndKind.CANCELLED);
    }

    @Test void aCancelAfterTheOutcomeIsRecordedChangesNothing() {
        ready();
        w.runEnds();
        w.cancel();
        assertThat(w.machine.phase()).isEqualTo(Phase.TERMINAL);
        assertThat(w.machine.ending()).isNull();
        assertThat(w.wire.all(Host.Cancel.class)).isEmpty();
    }

    // ---- reattach vs completion --------------------------------------------------------------------------------------------------

    @Test void theOutcomeRecordedBeforeTheReattachAnswersWithTheTerminalRunAndRedeliversNothing() {
        ready();
        w.invoke("produce-1");
        w.drop("s1");
        w.runEnds();
        w.attach("s2", 2, "consumer-A");
        assertThat(w.wire.to("s2")).singleElement().isEqualTo(new Host.Attached(500, 2_000, true, false));
        assertThat(w.wire.deliveries(ACTION)).isEqualTo(1);
    }

    @Test void theReattachProcessedBeforeTheCompletionContinuesTheRunAndNeverAdmitsAReceiptOfTheFencedEpoch() {
        ready();
        w.invoke("produce-1");
        w.say("s1", 1, new Msg.Ack(ACTION, 1));
        w.attach("s2", 2, "consumer-A");
        w.say("s1", 1, new Msg.Receipt(ACTION, "from-the-fenced-epoch"));
        assertThat(w.admitted).isEmpty();
        w.say("s2", 2, new Msg.Resume(ACTION, ResumeState.STARTED, null));
        w.say("s2", 2, new Msg.Receipt(ACTION, "from-the-new-epoch"));
        assertThat(w.resolved()).isEqualTo(new Resolved.Receipt("from-the-new-epoch"));
        w.runEnds();
        assertThat(w.machine.phase()).isEqualTo(Phase.TERMINAL);
    }

    // ---- deadline vs late receipt ------------------------------------------------------------------------------------------------

    @Test void aReceiptProcessedBeforeTheDeadlineEventIsAdmittedAndTheDeadlineThenFindsNothingOutstanding() {
        ready();
        w.invoke("produce-1");
        w.advanceAnswering("s1", 1, 3_999);
        w.say("s1", 1, new Msg.Receipt(ACTION, "r1"));
        w.timers.advance(1);
        assertThat(w.resolved()).isEqualTo(new Resolved.Receipt("r1"));
        assertThat(w.machine.ending()).isNull();
    }

    @Test void aReceiptProcessedAfterTheDeadlineEventIsLateAndTheRunEndsBindingExceededBound() {
        ready();
        w.invoke("produce-1");
        w.advanceAnswering("s1", 1, 3_999);
        w.timers.advance(1);
        w.say("s1", 1, new Msg.Receipt(ACTION, "r1"));
        assertThat(((Resolved.Ended) w.resolved()).ending().detail()).isEqualTo("binding exceeded bound: " + ACTION);
        assertThat(w.story()).contains("Late:" + ACTION);
        assertThat(w.admitted).isEmpty();
    }

    @Test void atTheSameInstantTheEventArmedFirstWinsAndTheTestFixesWhichThatIs() {
        // the receipt is delivered by a task armed BEFORE the invocation's deadline timer: both are due at 4000, the receipt is taken first
        ready();
        w.timers.schedule(4_000, () -> w.say("s1", 1, new Msg.Receipt(ACTION, "r1")));
        w.invoke("produce-1");
        w.advanceAnswering("s1", 1, 4_000);
        assertThat(w.resolved()).isEqualTo(new Resolved.Receipt("r1"));

        // and AFTER it: the deadline is taken first and the receipt is late
        var later = new BindingWorld();
        later.awaitAttach();
        later.attach("s1", 1, "consumer-A");
        later.open();
        later.say("s1", 1, new Msg.Opened(BindingWorld.RUN + "/open"));
        later.invoke("produce-1");
        later.timers.schedule(4_000, () -> later.say("s1", 1, new Msg.Receipt(ACTION, "r1")));
        later.advanceAnswering("s1", 1, 4_000);
        assertThat(((Resolved.Ended) later.resolved()).ending().detail()).isEqualTo("binding exceeded bound: " + ACTION);
        assertThat(later.admitted).isEmpty();
    }

    // ---- reattach vs reattach ----------------------------------------------------------------------------------------------------

    @Test void theHigherEpochFencesTheLowerAndAnEqualEpochIsRefused() {
        ready();
        w.drop("s1");
        w.attach("s3", 3, "consumer-A");
        w.attach("s2", 2, "consumer-A");
        assertThat(w.wire.to("s2")).as("the lower epoch is fenced").containsExactly(new Host.Fence(3));
        w.attach("s4", 3, "consumer-A");
        assertThat(w.wire.refused).containsEntry("s4", BindingMachine.Refusal.ALREADY_EXISTS);
        assertThat(w.machine.epoch()).isEqualTo(3);
    }

    @Test void theSameTwoAttachesInTheOtherOrderLeaveTheHigherEpochTheOneThatHolds() {
        ready();
        w.drop("s1");
        w.attach("s2", 2, "consumer-A");
        w.attach("s3", 3, "consumer-A");
        assertThat(w.wire.to("s2")).anyMatch(Host.Fence.class::isInstance);
        assertThat(w.machine.epoch()).isEqualTo(3);
    }

    // ---- heartbeat loss vs receipt -------------------------------------------------------------------------------------------------

    @Test void aReceiptProcessedBeforeTheMissBudgetIsExhaustedIsAdmitted() {
        ready();
        w.invoke("produce-1");
        w.timers.advance(500 * 3);
        assertThat(w.machine.attached()).isTrue();
        w.say("s1", 1, new Msg.Receipt(ACTION, "r1"));
        assertThat(w.resolved()).isEqualTo(new Resolved.Receipt("r1"));
    }

    @Test void aReceiptProcessedAfterTheMissBudgetIsExhaustedArrivesOnlyThroughResume() {
        ready();
        w.invoke("produce-1");
        w.say("s1", 1, new Msg.Ack(ACTION, 1));
        w.timers.advance(500 * 4);
        assertThat(w.machine.detached()).isTrue();
        w.say("s1", 1, new Msg.Receipt(ACTION, "from-the-lost-session"));
        assertThat(w.admitted).as("the session was lost first").isEmpty();
        assertThat(w.engine.isDone()).isFalse();
        w.attach("s2", 2, "consumer-A");
        w.say("s2", 2, new Msg.Resume(ACTION, ResumeState.COMPLETED, "stored"));
        assertThat(w.resolved()).isEqualTo(new Resolved.Receipt("stored"));
    }

    // ---- disconnect vs DeliveryAck -------------------------------------------------------------------------------------------------

    @Test void anAcknowledgementProcessedBeforeTheDisconnectIsAcknowledgedAndNeverRedelivered() {
        ready();
        w.invoke("produce-1");
        w.say("s1", 1, new Msg.Ack(ACTION, 1));
        w.drop("s1");
        assertThat(w.machine.phase()).isEqualTo(Phase.ACKED);
        w.attach("s2", 2, "consumer-A");
        w.say("s2", 2, new Msg.Resume(ACTION, ResumeState.RECEIVED_NOT_STARTED, null));
        assertThat(((Resolved.Ended) w.resolved()).ending().detail()).contains("unknown outcome").contains("acknowledged");
        assertThat(w.wire.deliveries(ACTION)).isEqualTo(1);
    }

    @Test void aDisconnectProcessedBeforeTheAcknowledgementLeavesTheDeliveryUnacknowledgedAndDecidedByResume() {
        ready();
        w.invoke("produce-1");
        w.drop("s1");
        w.say("s1", 1, new Msg.Ack(ACTION, 1));
        assertThat(w.machine.phase()).as("the acknowledgement came on a stream that was already lost").isEqualTo(Phase.INVOKED);
        w.attach("s2", 2, "consumer-A");
        w.say("s2", 2, new Msg.Resume(ACTION, ResumeState.RECEIVED_NOT_STARTED, null));
        assertThat(w.wire.deliveries(ACTION)).as("redelivered once, under the attestation of the same consumer").isEqualTo(2);
        assertThat(w.engine.isDone()).isFalse();
    }

    // ---- reattach bound vs run deadline ----------------------------------------------------------------------------------------------

    @Test void theReattachBoundProcessedFirstEndsTheRunBindingLost() {
        ready();
        w.invoke("produce-1");
        w.drop("s1");
        w.timers.advance(BindingWorld.BOUNDS.reattachMillis());
        w.lane.submit(new BindingMachine.In.RunDeadline());
        assertThat(((Resolved.Ended) w.resolved()).ending()).isEqualTo(new BindingMachine.Ending(EndKind.INFRASTRUCTURE, "binding lost"));
    }

    @Test void theRunDeadlineProcessedFirstEndsTheRunWithItsOwnOutcomeAndNotBindingLost() {
        ready();
        w.invoke("produce-1");
        w.drop("s1");
        w.lane.submit(new BindingMachine.In.RunDeadline());
        w.timers.advance(BindingWorld.BOUNDS.reattachMillis());
        var ending = ((Resolved.Ended) w.resolved()).ending();
        assertThat(ending.kind()).isEqualTo(EndKind.DEADLINE);
        assertThat(ending.detail()).isNotEqualTo("binding lost");
        assertThat(w.machine.ending().kind()).as("the first reason stands").isEqualTo(EndKind.DEADLINE);
    }

    // ---- a stranger's attach vs the loss of the session it would replace -----------------------------------------------------------------

    @Test void aStrangersAttachProcessedAfterTheLossNamesTheInvocationWhoseEffectIsUnknown() {
        ready();
        w.invoke("produce-1");
        w.drop("s1");
        w.attach("s2", 2, "consumer-B");
        assertThat(w.wire.refused).containsEntry("s2", BindingMachine.Refusal.REPLACED);
        var ending = ((Resolved.Ended) w.resolved()).ending();
        assertThat(ending.kind()).isEqualTo(EndKind.INFRASTRUCTURE);
        assertThat(ending.detail()).startsWith("unknown outcome: " + ACTION);
    }

    /**
     * The same two events the other way round: the stranger reaches the lane while the session that holds the clients still looks attached, so it is
     * refused and that session is left alone. The loss that follows is then an ordinary loss, ended at the reattach bound as {@code binding lost}: the
     * stranger is gone and nothing will reattach. A test that wants the unknown outcome must therefore make the lane see the loss first (C248 waits for
     * the recorded loss before it attaches the stranger), never assume that two streams of two channels arrive in the order they were started.
     */
    @Test void aStrangersAttachProcessedBeforeTheLossLeavesTheLiveSessionAloneAndTheLossEndsAtTheReattachBoundAsBindingLost() {
        ready();
        w.invoke("produce-1");
        w.attach("s2", 2, "consumer-B");
        assertThat(w.wire.refused).containsEntry("s2", BindingMachine.Refusal.REPLACED);
        assertThat(w.engine.isDone()).isFalse();
        w.drop("s1");
        assertThat(w.engine.isDone()).as("the loss alone ends nothing").isFalse();
        w.timers.advance(BindingWorld.BOUNDS.reattachMillis());
        assertThat(((Resolved.Ended) w.resolved()).ending()).isEqualTo(new BindingMachine.Ending(EndKind.INFRASTRUCTURE, "binding lost"));
    }
}
