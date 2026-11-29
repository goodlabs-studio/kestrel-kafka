// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import studio.goodlabs.kafka.kestrel.application.port.in.FaultHandle;
import studio.goodlabs.kafka.kestrel.application.port.in.FaultLifecycle;
import studio.goodlabs.kafka.kestrel.application.port.in.FaultState;
import studio.goodlabs.kafka.kestrel.application.port.in.FaultWait;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource;
import studio.goodlabs.kafka.kestrel.determinism.VirtualWaits;

/**
 * The typed fault handle (#68): hit counts, a bounded wait that is safe against the race between the
 * event and the call, disarmAll and disarm that leave nothing armed through the lifecycle, and no growth over repeated use.
 */
// A watchdog only: on time that never moves by itself a broken wait would otherwise hang the build.
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class FaultHandleTest {

    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7));
    private static final Duration LONG = Duration.ofSeconds(10);

    /** Every wait of the lifecycle and every latency of the backend is on this time: it moves only when a test advances it. */
    private final ManualTimeSource time = new ManualTimeSource();
    private final ScriptedCluster cluster = new ScriptedCluster().onTime(time);
    private final ScriptedCluster.Session session = (ScriptedCluster.Session) cluster.start(SPEC);
    private final FaultLifecycle lifecycle = new SessionFaultLifecycle(session, Duration.ofSeconds(10), time);

    @AfterEach
    void release() {
        lifecycle.disarmAll();
        session.close();
        time.assertNoOutstandingWork();
    }

    private static RequestSelector produce(int nth) {
        return RequestSelector.of(KnownKafkaIds.PRODUCE, "t", 0, new Occurrence(nth, OccurrenceScope.TOPIC_PARTITION));
    }

    private static FaultRule error(String id, int nth) {
        return new FaultRule(
                new RuleId(id), produce(nth), RequestPhase.BEFORE_APPLY, new RuleAction.ReturnError(new KafkaErrorCode((short) 10)));
    }

    private static FaultRule observe(String id, int nth) {
        return new FaultRule(new RuleId(id), produce(nth), RequestPhase.BEFORE_APPLY, new RuleAction.Observe());
    }

    @Test
    void armingReturnsAHandleThatNamesTheRuleAndCarriesTheReplayCursor() {
        FaultHandle handle = lifecycle.arm(error("e", 1));

        assertThat(handle.id()).isEqualTo(new RuleId("e"));
        assertThat(handle.replayCursor()).isPresent();
        assertThat(handle.state()).isEqualTo(FaultState.ARMED);
        assertThat(handle.hits()).isZero();
        assertThat(lifecycle.armed()).containsExactly(new RuleId("e"));
    }

    @Test
    void aWaitSucceedsWhenTheFaultFiredBeforeTheCallWasMade() throws Exception {
        // Break it by subscribing live instead of from the cursor, or by waiting for a new event only.
        session.holdDelivery(); // the backend has recorded the fault, and the handle has not yet been told
        FaultHandle handle = lifecycle.arm(error("e", 1));
        session.request(KnownKafkaIds.PRODUCE, "t", 0);
        long start = time.nanoTime();

        java.util.concurrent.Future<FaultWait> waiting = VirtualWaits.start(() -> handle.waitFired(LONG));
        time.awaitWaiterWithDeadline(start + LONG.toNanos());
        session.releaseDelivery();
        FaultWait wait = VirtualWaits.get(waiting);

        assertThat(wait).isInstanceOfSatisfying(FaultWait.Fired.class, fired ->
                assertThat(fired.event()).isInstanceOf(ScenarioEvent.FaultApplied.class));
        assertThat(handle.state()).isEqualTo(FaultState.APPLIED);
        assertThat(handle.hits()).isEqualTo(1);
        assertThat(handle.applied()).isEqualTo(1);
    }

    @Test
    void aWaitSucceedsWhenTheFaultFiresWhileItIsWaiting() throws Exception {
        FaultHandle handle = lifecycle.arm(error("e", 1));
        long start = time.nanoTime();
        java.util.concurrent.Future<FaultWait> waiting = VirtualWaits.start(() -> handle.waitFired(LONG));
        time.awaitWaiterWithDeadline(start + LONG.toNanos()); // blocked: the traffic comes while the wait is in progress
        session.request(KnownKafkaIds.PRODUCE, "t", 0);

        assertThat(VirtualWaits.get(waiting)).isInstanceOf(FaultWait.Fired.class);
    }

    @Test
    void aWaitThatNothingSatisfiesTimesOutWithATypedResultExactlyAtItsBound() throws Exception {
        FaultHandle handle = lifecycle.arm(error("e", 5));
        session.request(KnownKafkaIds.PRODUCE, "t", 0);

        session.awaitQuiescent(); // the handle has been told everything recorded, so nothing delivered later can wake the wait
        FaultWait wait = VirtualWaits.endingExactlyAt(time, Duration.ofMillis(200), () -> handle.waitFired(Duration.ofMillis(200)));

        assertThat(wait).isInstanceOfSatisfying(FaultWait.TimedOut.class, timedOut -> {
            assertThat(timedOut.waited()).isEqualTo(Duration.ofMillis(200));
            assertThat(timedOut.hits()).isZero();
        });
        assertThat(handle.state()).as("a timeout is not a state change").isEqualTo(FaultState.ARMED);
    }

    @Test
    void anObserveRuleIsFiredByItsMatchBecauseItAppliesNothing() {
        FaultHandle handle = lifecycle.arm(observe("o", 1));
        session.request(KnownKafkaIds.PRODUCE, "t", 0);

        assertThat(handle.waitFired(LONG)).isInstanceOfSatisfying(FaultWait.Fired.class, fired ->
                assertThat(fired.event()).isInstanceOf(ScenarioEvent.RuleMatched.class));
        assertThat(handle.state()).isEqualTo(FaultState.MATCHED);
        assertThat(handle.applied()).isZero();
    }

    @Test
    void waitMatchedReturnsTheMatchAndNotTheEffect() {
        FaultHandle handle = lifecycle.arm(error("e", 1));
        session.request(KnownKafkaIds.PRODUCE, "t", 0);

        assertThat(handle.waitMatched(LONG)).isInstanceOfSatisfying(FaultWait.Fired.class, fired ->
                assertThat(fired.event()).isInstanceOf(ScenarioEvent.RuleMatched.class));
    }

    @Test
    void aHandleCountsOnlyItsOwnRulesMatches() {
        FaultHandle one = lifecycle.arm(error("one", 1));
        FaultHandle two = lifecycle.arm(observe("two", 2));

        session.request(KnownKafkaIds.PRODUCE, "t", 0);
        session.request(KnownKafkaIds.PRODUCE, "t", 0);

        assertThat(one.waitFired(LONG)).isInstanceOf(FaultWait.Fired.class);
        assertThat(two.waitFired(LONG)).isInstanceOf(FaultWait.Fired.class);
        assertThat(one.hits()).isEqualTo(1);
        assertThat(two.hits()).isEqualTo(1);
    }

    @Test
    void aLostObservationIsReportedAsAFailedWaitNeverAsATimeoutOrAFire() {
        cluster.loseAfter = 1;
        FaultHandle handle = lifecycle.arm(error("e", 9));
        session.request(KnownKafkaIds.PRODUCE, "t", 0);

        assertThat(handle.waitFired(LONG)).isInstanceOfSatisfying(FaultWait.ObservationFailed.class, failed ->
                assertThat(failed.cause()).isInstanceOf(BackendError.ObservationLost.class));
    }

    @Test
    void aFailedObservationSaysWhichPositionWasNeededAndWhatTheBackendStillRetained() {
        cluster.loseAfter = 1;
        FaultHandle handle = lifecycle.arm(error("e", 1));
        session.request(KnownKafkaIds.PRODUCE, "t", 0);

        assertThat(handle.waitFired(LONG)).isInstanceOfSatisfying(FaultWait.ObservationFailed.class, failed -> {
            BackendError.ObservationLost lost = (BackendError.ObservationLost) failed.cause();
            assertThat(failed.requested()).hasValue(lost.requested());
            assertThat(failed.oldestRetained()).hasValue(lost.oldestRetained());
        });
    }

    @Test
    void aGapIsReportedWithTheSequenceThatWasExpectedAndNoRetainedPosition() {
        cluster.gapAt = 2;
        FaultHandle handle = lifecycle.arm(error("e", 1));
        long expected = handle.replayCursor().orElseThrow() + 1;
        session.request(KnownKafkaIds.PRODUCE, "t", 0);

        assertThat(handle.waitFired(LONG)).isInstanceOfSatisfying(FaultWait.ObservationFailed.class, failed -> {
            assertThat(failed.requested()).hasValue(expected);
            assertThat(failed.oldestRetained()).isEmpty();
        });
    }

    @Test
    void releasedNeverMeansTheFaultDidNotHappenBecauseAMatchedRequestCanStillBeAppliedAfterTheDisarm() {
        FaultHandle handle = lifecycle.arm(error("e", 1));
        handle.disarm();
        session.recordLateApplied(new RuleId("e"));

        FaultWait wait = handle.waitFired(Duration.ofMillis(200));

        assertThat(wait).as("a released handle stopped listening").isInstanceOf(FaultWait.Released.class);
        assertThat(wait).isNotInstanceOf(FaultWait.Fired.class);
        assertThat(session.recordedEvents())
                .as("the session recorded the fault: Released is not evidence of absence")
                .anyMatch(e -> e instanceof ScenarioEvent.FaultApplied);
        assertThat(handle.applied()).as("what the handle saw before it was released, not what happened").isZero();
    }

    @Test
    void aRuleArmedThroughTheRawPortIsNotInTheLedgerSoACleanReportSpeaksOnlyForThisLifecycle() {
        session.faults().arm(error("raw", 1));
        lifecycle.arm(error("tracked", 1));

        FaultLifecycle.DisarmReport report = lifecycle.disarmAll();

        assertThat(report.clean()).isTrue();
        assertThat(report.disarmed()).containsExactly(new RuleId("tracked"));
        assertThat(session.armedRules()).as("the lifecycle never knew the raw rule").containsExactly(new RuleId("raw"));
        session.faults().disarm(new RuleId("raw"));
    }

    @Test
    void disarmingRemovesTheRuleTheSubscriptionAndTheLedgerEntryAndIsIdempotent() {
        FaultHandle handle = lifecycle.arm(error("e", 1));

        handle.disarm();
        handle.disarm();

        assertThat(handle.state()).isEqualTo(FaultState.DISARMED);
        assertThat(session.armedRules()).isEmpty();
        assertThat(cluster.liveSubscriptions.get()).isZero();
        assertThat(lifecycle.armed()).isEmpty();
        assertThat(session.operations().stream().filter(o -> o.equals("disarm:e")).count()).as("the backend is asked once").isEqualTo(1);
    }

    @Test
    void aWaitOnADisarmedHandleThatNeverFiredSaysItWasReleased() {
        FaultHandle handle = lifecycle.arm(error("e", 1));
        handle.disarm();

        assertThat(handle.waitFired(LONG)).isInstanceOf(FaultWait.Released.class);
    }

    @Test
    void aWaitThatIsPendingWhenTheHandleIsDisarmedEndsAsReleased() throws Exception {
        FaultHandle handle = lifecycle.arm(error("e", 1));
        long start = time.nanoTime();
        java.util.concurrent.Future<FaultWait> waiting = VirtualWaits.start(() -> handle.waitFired(LONG));
        time.awaitWaiterWithDeadline(start + LONG.toNanos());
        handle.disarm();

        assertThat(VirtualWaits.get(waiting)).isInstanceOf(FaultWait.Released.class);
    }

    @Test
    void disarmAllLeavesNothingArmedThroughTheLifecycleAndNoSubscriptionOpen() {
        lifecycle.arm(error("a", 1));
        lifecycle.arm(observe("b", 1));
        lifecycle.arm(error("c", 3));

        FaultLifecycle.DisarmReport reset = lifecycle.disarmAll();

        assertThat(reset.clean()).isTrue();
        assertThat(reset.disarmed()).containsExactlyInAnyOrder(new RuleId("a"), new RuleId("b"), new RuleId("c"));
        assertThat(session.armedRules()).as("the backend has nothing armed").isEmpty();
        assertThat(lifecycle.armed()).isEmpty();
        assertThat(cluster.liveSubscriptions.get()).isZero();
    }

    @Test
    void disarmAllThatCannotDisarmSaysWhatIsResidualAndKeepsItSoARetryCanFinish() {
        lifecycle.arm(error("a", 1));
        lifecycle.arm(error("b", 1));
        cluster.failDisarm = true;

        FaultLifecycle.DisarmReport failed = lifecycle.disarmAll();

        assertThat(failed.clean()).isFalse();
        assertThat(failed.residual().keySet()).containsExactlyInAnyOrder(new RuleId("a"), new RuleId("b"));
        assertThat(lifecycle.armed()).as("still held, so the residue is visible").hasSize(2);

        cluster.failDisarm = false;
        assertThat(lifecycle.disarmAll().clean()).isTrue();
        assertThat(session.armedRules()).isEmpty();
    }

    @Test
    void repeatedScenariosDoNotGrowTheHandlesOrTheSubscriptions() {
        for (int i = 0; i < 300; i++) {
            try (FaultHandle handle = lifecycle.arm(error("r" + i, 1))) {
                session.request(KnownKafkaIds.PRODUCE, "t", 0);
                assertThat(handle.waitFired(LONG)).isInstanceOf(FaultWait.Fired.class);
            }
        }

        assertThat(lifecycle.armed()).isEmpty();
        assertThat(session.armedRules()).isEmpty();
        assertThat(cluster.liveSubscriptions.get()).as("every handle released its subscription").isZero();
    }

    @Test
    void aSecondLiveHandleForTheSameRuleIdIsRefusedBeforeTheBackendIsAsked() {
        lifecycle.arm(error("dup", 1));
        long armsBefore = session.operations().stream().filter(o -> o.equals("arm:dup")).count();

        assertThatThrownBy(() -> lifecycle.arm(error("dup", 2))).isInstanceOf(IllegalStateException.class);

        assertThat(session.operations().stream().filter(o -> o.equals("arm:dup")).count()).isEqualTo(armsBefore);
    }

    @Test
    void withoutObservationTheRuleIsArmedAndAWaitIsRefusedNeverAnsweredFromNothing() {
        cluster.noCursor = true;
        FaultHandle handle = lifecycle.arm(error("e", 1));

        assertThat(handle.replayCursor()).isEmpty();
        assertThatThrownBy(() -> handle.waitFired(Duration.ofMillis(50))).isInstanceOf(BackendError.CapabilityMissing.class);
        assertThatThrownBy(handle::hits).isInstanceOf(BackendError.CapabilityMissing.class);
        handle.disarm();
        assertThat(session.armedRules()).isEmpty();
    }

    @Test
    void aWaitNeedsAPositiveBound() {
        FaultHandle handle = lifecycle.arm(error("e", 1));

        assertThatThrownBy(() -> handle.waitFired(Duration.ZERO)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> handle.waitFired(Duration.ofMillis(-1))).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aWaitForAnEventTheSessionDoesNotRecordIsRefusedInsteadOfTimingOut() {
        java.util.Set<studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId> withoutApplied = new java.util.HashSet<>(ScriptedCluster.EVERYTHING);
        withoutApplied.remove(studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities.FAULT_APPLIED);
        ScriptedCluster partial = new ScriptedCluster(withoutApplied);
        ScriptedCluster.Session partialSession = (ScriptedCluster.Session) partial.start(SPEC);
        FaultLifecycle partialLifecycle = new SessionFaultLifecycle(partialSession);
        FaultHandle handle = partialLifecycle.arm(error("e", 1));
        partialSession.request(KnownKafkaIds.PRODUCE, "t", 0);

        assertThatThrownBy(() -> handle.waitFired(Duration.ofMillis(50))).isInstanceOf(BackendError.CapabilityMissing.class);
        assertThat(handle.waitMatched(LONG)).isInstanceOf(FaultWait.Fired.class);
        partialLifecycle.disarmAll();
        partialSession.close();
    }

    @Test
    void aSubscriptionThatFailsAfterTheBackendArmedLeavesTheRuleDisarmedOnTheBackend() {
        cluster.failSubscribe = true;

        assertThatThrownBy(() -> lifecycle.arm(error("e", 1)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("subscribing failed");

        assertThat(session.armedRules()).as("no fault stays active behind a failed arm").isEmpty();
        assertThat(lifecycle.armed()).isEmpty();
        assertThat(cluster.liveSubscriptions.get()).isZero();
        assertThat(lifecycle.disarmAll().clean()).isTrue();
    }

    @Test
    void ifTheCleanupDisarmAlsoFailsTheOriginalFailureIsKeptAndTheRuleStaysReportedUntilItIsDisarmed() {
        cluster.failSubscribe = true;
        cluster.failDisarm = true;

        assertThatThrownBy(() -> lifecycle.arm(error("e", 1)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("subscribing failed")
                .satisfies(thrown -> assertThat(thrown.getSuppressed())
                        .as("the failed cleanup is attached, not swallowed")
                        .anySatisfy(s -> assertThat(s).isInstanceOf(BackendError.TransportFailure.class)));

        assertThat(session.armedRules()).as("the backend still has it").containsExactly(new RuleId("e"));
        assertThat(lifecycle.armed()).as("so the ledger reports it").containsExactly(new RuleId("e"));
        FaultLifecycle.DisarmReport failed = lifecycle.disarmAll();
        assertThat(failed.clean()).isFalse();
        assertThat(failed.residual()).containsKey(new RuleId("e"));
        assertThatThrownBy(() -> lifecycle.arm(error("e", 2)))
                .as("an id that is still active cannot be armed again")
                .isInstanceOf(IllegalStateException.class);

        cluster.failDisarm = false;
        FaultLifecycle.DisarmReport retried = lifecycle.disarmAll();
        assertThat(retried.clean()).isTrue();
        assertThat(retried.disarmed()).containsExactly(new RuleId("e"));
        assertThat(session.armedRules()).isEmpty();
        assertThat(lifecycle.armed()).isEmpty();
    }

    // --- an arm that throws is effect-unknown: the backend may hold the rule ---

    @Test
    void anArmThatThrowsAfterTheBackendInstalledTheRuleIsCleanedUpByTheIdTheCallerSuppliedAndTheOriginalFailureIsKept() {
        cluster.installThenFailArmOf = "e";

        assertThatThrownBy(() -> lifecycle.arm(error("e", 1)))
                .isInstanceOf(BackendError.TransportFailure.class)
                .hasMessageContaining("timed out after install");

        assertThat(session.armedRules()).as("the effect was unknown, so the rule was disarmed").isEmpty();
        assertThat(session.operations()).contains("disarm:e");
        assertThat(lifecycle.armed()).isEmpty();
        assertThat(lifecycle.disarmAll().clean()).isTrue();
    }

    @Test
    void ifTheCleanupOfAnEffectUnknownArmFailsTheRuleIsPotentiallyResidualNeverCleanUntilReconciled() {
        cluster.installThenFailArmOf = "e";
        cluster.failDisarm = true;

        assertThatThrownBy(() -> lifecycle.arm(error("e", 1)))
                .isInstanceOf(BackendError.TransportFailure.class)
                .hasMessageContaining("timed out after install")
                .satisfies(thrown -> assertThat(thrown.getSuppressed())
                        .as("the failed cleanup is attached, not swallowed")
                        .anySatisfy(s -> assertThat(s.getMessage()).contains("disarming e failed")));

        assertThat(session.armedRules()).as("the backend really holds it").containsExactly(new RuleId("e"));
        assertThat(lifecycle.armed()).as("so it is reported").containsExactly(new RuleId("e"));
        FaultLifecycle.DisarmReport failed = lifecycle.disarmAll();
        assertThat(failed.clean()).isFalse();
        assertThat(failed.residual()).containsKey(new RuleId("e"));
        assertThatThrownBy(() -> lifecycle.arm(error("e", 2)))
                .as("the id stays refused while its state is unreconciled")
                .isInstanceOf(IllegalStateException.class);

        cluster.failDisarm = false;
        FaultLifecycle.DisarmReport retried = lifecycle.disarmAll();
        assertThat(retried.clean()).isTrue();
        assertThat(retried.disarmed()).containsExactly(new RuleId("e"));
        assertThat(session.armedRules()).isEmpty();
        assertThat(lifecycle.armed()).isEmpty();
    }

    @Test
    void anArmThatThrewBeforeTheBackendInstalledAnythingIsReconciledByADisarmThatProvesAbsenceOrSaysNotFound() {
        cluster.failArmOf = "e";

        assertThatThrownBy(() -> lifecycle.arm(error("e", 1))).isInstanceOf(BackendError.TransportFailure.class);

        assertThat(lifecycle.armed()).as("a disarm that returns proves the rule is not active").isEmpty();
        assertThat(lifecycle.disarmAll().clean()).isTrue();
        cluster.failArmOf = null;
        assertThat(lifecycle.arm(error("e", 1)).id()).as("the id is free again").isEqualTo(new RuleId("e"));
    }

    @Test
    void anUnresolvedArmThatInstalledNothingIsReconciledBecauseTheBackendSaysTheRuleIsNotFound() {
        cluster.failArmOf = "e";
        cluster.failArmWith = new BackendError.Unresolved(
                "arming rule e", BackendError.Unresolved.Cause.TIMEOUT, "no answer", null);

        assertThatThrownBy(() -> lifecycle.arm(error("e", 1))).isInstanceOf(BackendError.Unresolved.class);

        assertThat(lifecycle.armed()).as("not-found is the proof of absence, so nothing is left unreconciled").isEmpty();
        assertThat(lifecycle.disarmAll().clean()).isTrue();
        cluster.failArmOf = null;
        assertThat(lifecycle.arm(error("e", 1)).id()).as("the id is free again").isEqualTo(new RuleId("e"));
    }

    @Test
    void aDisarmOfARuleTheBackendDoesNotHoldIsAbsenceNotAFailureSoDisarmAllStaysClean() {
        FaultHandle handle = lifecycle.arm(error("gone", 1));
        session.faults().disarm(new RuleId("gone")); // the backend lost it behind the lifecycle's back

        handle.disarm();

        assertThat(lifecycle.armed()).isEmpty();
        assertThat(lifecycle.disarmAll().clean()).isTrue();
    }

    @Test
    void aBackendThatAcknowledgesAnotherRuleIdIsRefusedAndWhatItArmedIsDisarmed() {
        cluster.acknowledgeAs = "other";

        assertThatThrownBy(() -> lifecycle.arm(error("e", 1))).isInstanceOf(BackendError.TransportFailure.class);

        assertThat(session.armedRules()).isEmpty();
        assertThat(lifecycle.armed()).isEmpty();
    }

    @Test
    void aDisarmAllThatRacesAnArmInFlightWaitsForItAndLeavesNothingArmed() throws Exception {
        cluster.armEntered = new CountDownLatch(1);
        cluster.armGate = new CountDownLatch(1);
        AtomicReference<Throwable> armFailure = new AtomicReference<>();
        Thread arming = new Thread(() -> {
            try {
                lifecycle.arm(error("racing", 1));
            } catch (Throwable t) {
                armFailure.set(t);
            }
        });
        arming.start();
        assertThat(cluster.armEntered.await(10, TimeUnit.SECONDS)).isTrue();

        AtomicReference<FaultLifecycle.DisarmReport> result = new AtomicReference<>();
        Thread resetting = new Thread(() -> result.set(lifecycle.disarmAll()));
        resetting.start();
        // Either disarmAll is waiting for the arm, or (a defect) it has already returned without it.
        while (resetting.getState() != Thread.State.TIMED_WAITING
                && resetting.getState() != Thread.State.WAITING
                && resetting.getState() != Thread.State.TERMINATED) {
            Thread.onSpinWait();
        }
        cluster.armGate.countDown();
        arming.join(10_000);
        resetting.join(10_000);

        assertThat(armFailure.get()).isNull();
        assertThat(result.get().clean()).isTrue();
        assertThat(session.armedRules()).as("a disarmAll that returned clean left nothing armed through the lifecycle").isEmpty();
        assertThat(lifecycle.armed()).isEmpty();
        assertThat(cluster.liveSubscriptions.get()).isZero();
    }

    @Test
    void aDisarmAllThatCannotWaitForAnArmInFlightSaysSoAndTheRuleIsVisibleOnceItLands() throws Exception {
        SessionFaultLifecycle impatient = new SessionFaultLifecycle(session, Duration.ofMillis(50), time);
        cluster.armEntered = new CountDownLatch(1);
        cluster.armGate = new CountDownLatch(1);
        Thread arming = new Thread(() -> impatient.arm(error("slow", 1)));
        arming.start();
        assertThat(cluster.armEntered.await(10, TimeUnit.SECONDS)).isTrue();

        FaultLifecycle.DisarmReport reset = VirtualWaits.endingExactlyAt(time, Duration.ofMillis(50), impatient::disarmAll);

        assertThat(reset.clean()).as("an arm that has not finished is not reported as clean").isFalse();
        assertThat(reset.residual()).containsKey(new RuleId("slow"));
        cluster.armGate.countDown();
        arming.join(10_000);
        assertThat(impatient.armed()).containsExactly(new RuleId("slow"));
        assertThat(impatient.disarmAll().clean()).isTrue();
        assertThat(session.armedRules()).isEmpty();
    }
}
