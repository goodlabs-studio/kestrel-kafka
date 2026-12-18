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

/**
 * The host-side session of a bound run, one rule at a time, on a world that moves only when the test moves it (consolidation design 8.8.1, C1).
 * Nothing sleeps and nothing runs on another thread: the order of every message and timer is the order of the calls below.
 */
class BindingMachineTest {
    private static final String OPEN = BindingWorld.RUN + "/open";
    private static final String ACTION = BindingWorld.RUN + "/produce-1";
    private static final String NEXT = BindingWorld.RUN + "/readback-1";

    private final BindingWorld w = new BindingWorld();

    /** Attached and opened: the run is READY. Returns the consumer's stream. */
    private String ready() {
        w.awaitAttach();
        w.attach("s1", 1, "consumer-A");
        assertThat(w.resolved()).isInstanceOf(Resolved.Attached.class);
        w.open();
        w.say("s1", 1, new Msg.Ack(OPEN, 1));
        w.say("s1", 1, new Msg.Opened(OPEN));
        assertThat(w.resolved()).isInstanceOf(Resolved.Opened.class);
        assertThat(w.machine.phase()).isEqualTo(Phase.READY);
        return "s1";
    }

    // ---- the lifecycle -------------------------------------------------------------------------------------------------

    @Test void aRunAttachesOpensInvokesFinishesAndEveryReceiptIsAdmittedBeforeTheNextInvocation() {
        ready();
        w.invoke("produce-1");
        assertThat(w.machine.phase()).isEqualTo(Phase.INVOKED);
        assertThat(w.wire.all(Host.Invoke.class)).singleElement().satisfies(i -> {
            assertThat(i.subject()).isEqualTo(ACTION);
            assertThat(i.delivery()).as("first delivery").isEqualTo(1);
        });
        w.say("s1", 1, new Msg.Ack(ACTION, 1));
        assertThat(w.machine.phase()).as("an acknowledgement is not a receipt").isEqualTo(Phase.ACKED);
        assertThat(w.engine.isDone()).as("the engine is still waiting for the receipt").isFalse();
        w.say("s1", 1, new Msg.Receipt(ACTION, "r1"));
        assertThat(w.resolved()).isEqualTo(new Resolved.Receipt("r1"));
        assertThat(w.admitted).containsExactly(ACTION);
        assertThat(w.machine.phase()).isEqualTo(Phase.READY);

        w.finish();
        assertThat(w.wire.all(Host.Finish.class)).hasSize(1);
        w.say("s1", 1, new Msg.Closed());
        assertThat(w.resolved()).isEqualTo(new Resolved.Closed(true));
        w.runEnds();
        assertThat(w.machine.phase()).isEqualTo(Phase.TERMINAL);
        assertThat(w.story()).containsExactly("Attached", "Sent:" + OPEN + "#1", "Acked:" + OPEN + "#1", "Sent:" + ACTION + "#1", "Acked:" + ACTION + "#1", "Admitted:" + ACTION);
        assertThat(w.timers.pending()).as("no timer outlives the run").isZero();
    }

    @Test void aRunWhoseConsumerNeverAttachesEndsInfrastructureErrorWithNothingProvisioned() {
        w.awaitAttach();
        w.timers.advance(BindingWorld.BOUNDS.attachMillis() - 1);
        assertThat(w.engine.isDone()).isFalse();
        w.timers.advance(1);
        assertThat(w.resolved()).isEqualTo(new Resolved.Ended(new BindingMachine.Ending(EndKind.INFRASTRUCTURE, "binding never attached")));
        assertThat(w.wire.inbox).as("nothing was ever sent to anyone").isEmpty();
    }

    @Test void anAttachWithAnotherDeclarationDigestIsRefusedAndNothingIsAttached() {
        w.awaitAttach();
        w.lane.submit(new BindingMachine.In.Attach("s1", 1, "consumer-A", "another-digest"));
        assertThat(w.wire.refused).containsEntry("s1", BindingMachine.Refusal.INVALID_ARGUMENT);
        assertThat(w.machine.epoch()).isZero();
        assertThat(w.engine.isDone()).isFalse();
    }

    // ---- delivery acknowledgement, redelivery and the ambiguous effect (D1 to D4) ---------------------------------------------

    private void invokedThenDropped() {
        ready();
        w.invoke("produce-1");
        w.drop("s1");
    }

    @Test void aDeliveryIsRedeliveredOnlyWhenTheSameConsumerAttestsFromItsJournalThatItNeverActedOnIt() {
        invokedThenDropped();
        w.attach("s2", 2, "consumer-A");
        w.say("s2", 2, new Msg.Resume("", ResumeState.NOT_SEEN, null));
        assertThat(w.wire.to("s2")).filteredOn(Host.Invoke.class::isInstance).singleElement().satisfies(m -> {
            assertThat(((Host.Invoke) m).subject()).as("the same invocation, never another").isEqualTo(ACTION);
            assertThat(((Host.Invoke) m).delivery()).isEqualTo(2);
        });
        assertThat(w.engine.isDone()).isFalse();
    }

    @Test void aFreshProcessCannotAttestThatItNeverActedSoTheEffectIsUnknownAndNeverRepeated() {
        invokedThenDropped();
        w.attach("s2", 2, "consumer-B");
        assertThat(w.wire.refused).containsEntry("s2", BindingMachine.Refusal.REPLACED);
        assertThat(w.wire.to("s2")).filteredOn(Host.Invoke.class::isInstance).as("not redelivered").isEmpty();
        var ended = (Resolved.Ended) w.resolved();
        assertThat(ended.ending().kind()).isEqualTo(EndKind.INFRASTRUCTURE);
        assertThat(ended.ending().detail()).startsWith("unknown outcome: " + ACTION);
        assertThat(w.story()).contains("Unknown:" + ACTION);
    }

    @Test void aStrangerIsRefusedAndALiveSessionThatHoldsTheStateIsLeftAlone() {
        ready();
        w.invoke("produce-1");
        w.attach("s2", 2, "consumer-B"); // while s1 is live and holds the clients
        assertThat(w.wire.refused).containsEntry("s2", BindingMachine.Refusal.REPLACED);
        assertThat(w.engine.isDone()).as("the live session is not ended by a stranger").isFalse();
        assertThat(w.machine.epoch()).isEqualTo(1);
    }

    @Test void aSessionThatOpenedNothingYetMayBeTakenOverByAnotherProcess() {
        w.awaitAttach();
        w.attach("s1", 1, "consumer-A");
        w.drop("s1");
        w.attach("s2", 2, "consumer-B");
        assertThat(w.wire.refused).isEmpty();
        assertThat(w.machine.epoch()).isEqualTo(2);
    }

    @Test void aMissingAcknowledgementNeverOnItsOwnJustifiesRedeliveryAndAMissingResumeIsAnUnknownOutcome() {
        invokedThenDropped();
        w.attach("s2", 2, "consumer-A");
        // the consumer says nothing: the reattach must say where it stands, and a reattach followed by anything else does not
        w.say("s2", 2, new Msg.Receipt(ACTION, "r1"));
        assertThat(((Resolved.Ended) w.resolved()).ending().detail()).contains("unknown outcome").contains("without saying where it stands");
        assertThat(w.wire.deliveries(ACTION)).as("delivered once").isEqualTo(1);
    }

    @Test void aReattachThatNeverSaysWhereItStandsEndsTheOutstandingInvocationAsUnknownAtTheBound() {
        invokedThenDropped();
        w.attach("s2", 2, "consumer-A");
        w.timers.advance(BindingWorld.BOUNDS.reattachMillis());
        assertThat(((Resolved.Ended) w.resolved()).ending().detail()).contains("unknown outcome").contains("never said where it stands");
    }

    @Test void anAcknowledgedDeliveryIsNeverRedeliveredAndANotSeenAfterItIsAContradiction() {
        ready();
        w.invoke("produce-1");
        w.say("s1", 1, new Msg.Ack(ACTION, 1));
        assertThat(w.machine.phase()).isEqualTo(Phase.ACKED);
        w.drop("s1");
        w.attach("s2", 2, "consumer-A");
        w.say("s2", 2, new Msg.Resume("", ResumeState.NOT_SEEN, null));
        assertThat(((Resolved.Ended) w.resolved()).ending().detail()).contains("unknown outcome").contains("acknowledged");
        assertThat(w.wire.deliveries(ACTION)).isEqualTo(1);
    }

    @Test void aConsumerThatStartedKeepsRunningAndItsReceiptIsAdmittedWhenItArrives() {
        ready();
        w.invoke("produce-1");
        w.say("s1", 1, new Msg.Ack(ACTION, 1));
        w.drop("s1");
        w.attach("s2", 2, "consumer-A");
        w.say("s2", 2, new Msg.Resume(ACTION, ResumeState.STARTED, null));
        assertThat(w.machine.phase()).isEqualTo(Phase.ACKED);
        w.say("s2", 2, new Msg.Receipt(ACTION, "r1"));
        assertThat(w.resolved()).isEqualTo(new Resolved.Receipt("r1"));
        assertThat(w.wire.deliveries(ACTION)).isEqualTo(1);
    }

    @Test void aCompletedInvocationIsAdmittedFromTheReceiptTheConsumerStoredAndNeverPerformedAgain() {
        ready();
        w.invoke("produce-1");
        w.say("s1", 1, new Msg.Ack(ACTION, 1));
        w.drop("s1");
        w.attach("s2", 2, "consumer-A");
        w.say("s2", 2, new Msg.Resume(ACTION, ResumeState.COMPLETED, "stored"));
        assertThat(w.resolved()).isEqualTo(new Resolved.Receipt("stored"));
        assertThat(w.wire.deliveries(ACTION)).isEqualTo(1);
        assertThat(w.machine.phase()).isEqualTo(Phase.READY);
    }

    @Test void aConsumerThatReportsTheLatestDeliveryTheHostSettledHoldsNothingNewerAndTheOutstandingOneIsRedeliveredOnlyUnderTheSameInstance() {
        ready();
        w.invoke("produce-1");
        w.say("s1", 1, new Msg.Receipt(ACTION, "r1"));
        w.wire.lossy.add("s1");
        w.invoke("readback-1");
        w.drop("s1");
        w.attach("s2", 2, "consumer-A");
        // its latest delivery is the produce, which it completed and the host admitted: it never saw the readback
        w.say("s2", 2, new Msg.Resume(ACTION, ResumeState.COMPLETED, "r1"));
        assertThat(w.wire.to("s2")).filteredOn(Host.Invoke.class::isInstance).singleElement().satisfies(m -> assertThat(((Host.Invoke) m).subject()).isEqualTo(NEXT));
        assertThat(w.admitted).as("the settled receipt is not admitted a second time").containsExactly(ACTION);
        // a fresh process cannot make that attestation
        var fresh = new BindingWorld();
        fresh.awaitAttach();
        fresh.attach("s1", 1, "consumer-A");
        fresh.open();
        fresh.say("s1", 1, new Msg.Opened(OPEN));
        fresh.invoke("produce-1");
        fresh.say("s1", 1, new Msg.Receipt(ACTION, "r1"));
        fresh.wire.lossy.add("s1");
        fresh.invoke("readback-1");
        fresh.drop("s1");
        fresh.attach("s2", 2, "consumer-B");
        assertThat(((Resolved.Ended) fresh.resolved()).ending().detail()).contains("unknown outcome").contains("cannot recover");
    }

    @Test void aConsumerThatSaysItDoesNotKnowWhatItDidEndsTheRunAsUnknownNeverPassedAndNeverRepeated() {
        ready();
        w.invoke("produce-1");
        w.say("s1", 1, new Msg.Ack(ACTION, 1));
        w.say("s1", 1, new Msg.Failure(ACTION, BindingMachine.FailureKind.UNKNOWN_OUTCOME, "my journal is gone"));
        var ended = (Resolved.Ended) w.resolved();
        assertThat(ended.ending().kind()).isEqualTo(EndKind.INFRASTRUCTURE);
        assertThat(ended.ending().detail()).contains("unknown outcome").contains("my journal is gone");
        assertThat(w.story()).contains("Unknown:" + ACTION);
    }

    // ---- receipts ----------------------------------------------------------------------------------------------------------------

    @Test void aReceiptTheContractRefusesEndsTheRunInvalidAndIsNeverAdmitted() {
        ready();
        w.refuseWith = "a receipt for an action that has none";
        w.invoke("produce-1");
        w.say("s1", 1, new Msg.Receipt(ACTION, "bad"));
        assertThat(w.resolved()).isEqualTo(new Resolved.Ended(new BindingMachine.Ending(EndKind.INVALID, "a receipt for an action that has none")));
        assertThat(w.admitted).isEmpty();
    }

    @Test void theSameReceiptAgainIsAcknowledgedWithoutEffectAndADifferentOneIsAConflictThatEndsTheRun() {
        ready();
        w.invoke("produce-1");
        w.say("s1", 1, new Msg.Receipt(ACTION, "r1"));
        w.invoke("readback-1");
        w.say("s1", 1, new Msg.Receipt(ACTION, "r1"));
        assertThat(w.engine.isDone()).as("an identical repeat changes nothing").isFalse();
        assertThat(w.admitted).containsExactly(ACTION);
        w.say("s1", 1, new Msg.Receipt(ACTION, "different"));
        assertThat(((Resolved.Ended) w.resolved()).ending().detail()).isEqualTo("conflicting receipt for " + ACTION);
    }

    @Test void aReceiptForAnInvocationThatIsNotOutstandingIsRecordedAsLateAndNeverAdmitted() {
        ready();
        w.invoke("produce-1");
        w.say("s1", 1, new Msg.Receipt(NEXT, "r"));
        assertThat(w.story()).contains("Late:" + NEXT);
        assertThat(w.admitted).isEmpty();
        assertThat(w.engine.isDone()).isFalse();
    }

    @Test void aBindingFailureAlwaysEndsTheRunInfrastructureError() {
        ready();
        w.invoke("produce-1");
        w.say("s1", 1, new Msg.Failure(ACTION, BindingMachine.FailureKind.UNSUPPORTED, "I cannot do that after all"));
        var ended = (Resolved.Ended) w.resolved();
        assertThat(ended.ending().kind()).isEqualTo(EndKind.INFRASTRUCTURE);
        assertThat(ended.ending().detail()).contains("unsupported").contains("I cannot do that after all");
    }

    @Test void aBarrierIsRefusedBecauseNoPlanAwaitsOne() {
        ready();
        w.invoke("produce-1");
        w.say("s1", 1, new Msg.Barrier("go"));
        assertThat(((Resolved.Ended) w.resolved()).ending().detail()).contains("awaits no barrier");
    }

    // ---- interventions ---------------------------------------------------------------------------------------------------------

    @Test void anInterventionIsDeliveredOnceAndAnAcknowledgedOneIsNeverRedelivered() {
        ready();
        w.intervene("baseline");
        var subject = BindingWorld.RUN + "/intervention/baseline";
        assertThat(w.machine.phase()).isEqualTo(Phase.INTERVENING);
        w.say("s1", 1, new Msg.Ack(subject, 1));
        assertThat(w.machine.phase()).isEqualTo(Phase.INTERVENING_ACKED);
        w.drop("s1");
        w.attach("s2", 2, "consumer-A");
        w.say("s2", 2, new Msg.Resume("", ResumeState.NOT_SEEN, null));
        assertThat(((Resolved.Ended) w.resolved()).ending().detail()).contains("unknown outcome");
        assertThat(w.wire.deliveries(subject)).isEqualTo(1);
    }

    @Test void anInterventionReceiptResolvesTheEnginesCommand() {
        ready();
        w.intervene("baseline");
        w.say("s1", 1, new Msg.Intervened("choice"));
        assertThat(w.resolved()).isEqualTo(new Resolved.Intervened("choice"));
        assertThat(w.machine.phase()).isEqualTo(Phase.READY);
    }

    // ---- fencing --------------------------------------------------------------------------------------------------------------

    @Test void aHigherEpochFencesTheSessionBeforeItAndItsLaterMessagesAreRefusedAndIgnored() {
        ready();
        w.invoke("produce-1");
        w.attach("s2", 2, "consumer-A");
        assertThat(w.wire.to("s1")).anyMatch(Host.Fence.class::isInstance);
        assertThat(w.wire.closed).contains("s1");
        w.say("s1", 1, new Msg.Receipt(ACTION, "from-the-fenced-session"));
        assertThat(w.admitted).as("a fenced session's receipt is never admitted").isEmpty();
        assertThat(w.story()).contains("Late:" + ACTION);
    }

    @Test void aLowerEpochIsFencedAtOnceAndAnEqualOneOfALiveSessionIsRefusedAlreadyExists() {
        ready();
        w.attach("s2", 1, "consumer-A");
        assertThat(w.wire.refused).containsEntry("s2", BindingMachine.Refusal.ALREADY_EXISTS);
        w.attach("s3", 5, "consumer-A");
        w.attach("s4", 3, "consumer-A");
        assertThat(w.wire.to("s4")).singleElement().isEqualTo(new Host.Fence(5));
        assertThat(w.machine.epoch()).isEqualTo(5);
    }

    @Test void anAttachAfterTheRunEndedIsToldSoWithNothingRedelivered() {
        ready();
        w.invoke("produce-1");
        w.runEnds();
        w.attach("s2", 2, "consumer-A");
        assertThat(w.wire.to("s2")).singleElement().isEqualTo(new Host.Attached(500, 2_000, true, false));
        assertThat(w.wire.closed).contains("s2");
        assertThat(w.wire.deliveries(ACTION)).isEqualTo(1);
    }

    // ---- bounds --------------------------------------------------------------------------------------------------------------

    @Test void anInvocationThatOverrunsItsBoundEndsTheRunAndIsNeverAdvancedOrRepeated() {
        ready();
        w.invoke("produce-1");
        w.say("s1", 1, new Msg.Ack(ACTION, 1));
        w.advanceAnswering("s1", 1, 3_999);
        assertThat(w.engine.isDone()).isFalse();
        w.timers.advance(1);
        assertThat(((Resolved.Ended) w.resolved()).ending().detail()).isEqualTo("binding exceeded bound: " + ACTION);
        assertThat(w.wire.to("s1")).anyMatch(Host.Cancel.class::isInstance);
        w.say("s1", 1, new Msg.Receipt(ACTION, "too-late"));
        assertThat(w.admitted).isEmpty();
    }

    @Test void aLostSessionThatDoesNotReattachWithinTheBoundEndsTheRunBindingLost() {
        ready();
        w.invoke("produce-1");
        w.drop("s1");
        w.timers.advance(BindingWorld.BOUNDS.reattachMillis() - 1);
        assertThat(w.engine.isDone()).isFalse();
        w.timers.advance(1);
        assertThat(((Resolved.Ended) w.resolved()).ending()).isEqualTo(new BindingMachine.Ending(EndKind.INFRASTRUCTURE, "binding lost"));
    }

    @Test void aConsumerThatDoesNotOpenWithinItsBoundEndsTheRun() {
        w.awaitAttach();
        w.attach("s1", 1, "consumer-A");
        w.open();
        w.timers.advance(BindingWorld.BOUNDS.openMillis());
        assertThat(((Resolved.Ended) w.resolved()).ending().detail()).isEqualTo("binding did not open within its bound");
    }

    @Test void aConsumerThatDoesNotConfirmItsReleaseWithinTheCleanupBoundFailsTheRunAndNeverSynthesizesASuccess() {
        ready();
        w.finish();
        w.timers.advance(BindingWorld.BOUNDS.cleanupMillis());
        assertThat(w.resolved()).isEqualTo(new Resolved.Closed(false));
        assertThat(w.machine.ending().detail()).isEqualTo("binding did not close within the cleanup bound");
    }

    // ---- heartbeat ------------------------------------------------------------------------------------------------------------

    @Test void anAttachedSessionIsPingedAndAnAnsweredPingKeepsItAndAnUnansweredBudgetLosesIt() {
        ready();
        w.timers.advance(500);
        var ping = w.wire.all(Host.Ping.class);
        assertThat(ping).hasSize(1);
        w.say("s1", 1, new Msg.Pong(ping.get(0).nonce()));
        w.timers.advance(500);
        w.say("s1", 1, new Msg.Pong(w.wire.all(Host.Ping.class).get(1).nonce()));
        assertThat(w.machine.attached()).isTrue();
        // now nothing answers: the third consecutive miss is a drop
        w.timers.advance(500);
        w.timers.advance(500);
        w.timers.advance(500);
        assertThat(w.machine.attached()).as("two misses are within the budget").isTrue();
        w.timers.advance(500);
        assertThat(w.machine.attached()).as("the budget of three is exhausted: the session is lost, not the run").isFalse();
        assertThat(w.machine.detached()).isTrue();
        assertThat(w.story()).contains("Lost");
        assertThat(w.wire.closed).contains("s1");
    }

    // ---- closing ---------------------------------------------------------------------------------------------------------------

    @Test void aSessionThatClosesItselfBeforeItIsAskedToFinishEndsTheRun() {
        ready();
        w.invoke("produce-1");
        w.say("s1", 1, new Msg.Closed());
        assertThat(((Resolved.Ended) w.resolved()).ending().detail()).isEqualTo("binding closed before it was asked to finish");
    }

    @Test void aHostThatIsClosingTellsTheConsumerToStopAndDoesNotWaitForItsRelease() {
        ready();
        w.invoke("produce-1");
        w.lane.submit(new BindingMachine.In.HostClosing());
        assertThat(((Resolved.Ended) w.resolved()).ending().kind()).isEqualTo(EndKind.CANCELLED);
        assertThat(w.wire.all(Host.Cancel.class)).as("told to stop").hasSize(1);
        assertThat(w.machine.released()).as("and not waited for: there is no host left to wait").isTrue();
        w.finish();
        assertThat(w.resolved()).isEqualTo(new Resolved.Closed(true));
        assertThat(w.timers.pending()).isZero();
    }

    @Test void anEngineCommandAfterTheRunWasCancelledIsRefusedWithTheCancellationAndSendsNothing() {
        ready();
        w.cancel();
        w.invoke("produce-1");
        assertThat(((Resolved.Ended) w.resolved()).ending().kind()).isEqualTo(EndKind.CANCELLED);
        assertThat(w.wire.all(Host.Invoke.class)).isEmpty();
        assertThat(w.wire.all(Host.Cancel.class)).hasSize(1);
    }
}
