// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import studio.goodlabs.kafka.kestrel.determinism.VirtualWaits;
import studio.goodlabs.kafka.kestrel.application.port.in.FaultHandle;
import studio.goodlabs.kafka.kestrel.application.port.in.FaultLifecycle;
import studio.goodlabs.kafka.kestrel.application.port.in.FaultWait;
import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.FaultInjectionPort;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.HoldCause;
import studio.goodlabs.kafka.kestrel.domain.event.HoldOutcome;
import studio.goodlabs.kafka.kestrel.domain.event.HoldState;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.outcome.FailureReason;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;

/**
 * The typed release of a hold through the fault handle (#125, #58, ADR-0015 section 3a) and what the step engine
 * does with holds: a release names the established outcome and is repeatable, waiting for a resolution is a read of
 * the trace, a hold nobody releases ends the run as a deadline and is discarded by the close that completes the trace,
 * and a run that ends with a hold the backend never resolved is an infrastructure error, never a pass.
 */
// A watchdog only: on time that never moves by itself a broken wait would otherwise hang the build.
@Timeout(value = 60, unit = java.util.concurrent.TimeUnit.SECONDS)
class HoldLifecycleTest {

    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7));
    private static final Duration LONG = Duration.ofSeconds(10);

    /** Every wait of the lifecycle and every latency of the backend is on this time: it moves only when a test advances it. */
    private final studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource time =
            new studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource();
    private final ScriptedCluster cluster = new ScriptedCluster(ScriptedCluster.WITH_HOLDS).onTime(time);
    private final ScriptedCluster.Session session = (ScriptedCluster.Session) cluster.start(SPEC);
    private final FaultLifecycle lifecycle = new SessionFaultLifecycle(session, Duration.ofSeconds(10), time);

    /** Every backend of the test, whose sessions a timed wait must have caught up with. */
    private final List<ScriptedCluster> backends = new ArrayList<>(List.of(cluster));

    private void everythingRecordedIsDelivered() throws Exception {
        for (ScriptedCluster backend : backends) {
            for (ScriptedCluster.Session each : backend.sessions) {
                each.awaitQuiescent();
            }
        }
    }

    /** A wait that nothing satisfies: it ends exactly when its bound has passed, and not a nanosecond earlier. */
    private FaultWait timedOut(FaultHandle handle, Duration bound, boolean resolved) throws Exception {
        // Everything recorded is delivered before the wait begins, so the wait has looked at it all and nothing delivered later can
        // wake it while its bound is measured.
        everythingRecordedIsDelivered();
        return VirtualWaits.endingExactlyAt(time, bound, () -> resolved ? handle.waitResolved(bound) : handle.waitFired(bound));
    }

    {
        cluster.stampArmings = true; // the common case: a backend that stamps the arming; the unstamped tests say so
    }

    @AfterEach
    void release() {
        lifecycle.disarmAll();
        session.close();
    }

    private static RequestSelector produce(int nth) {
        return RequestSelector.of(KnownKafkaIds.PRODUCE, "t", 0, new Occurrence(nth, OccurrenceScope.TOPIC_PARTITION));
    }

    private static FaultRule hold(String id) {
        return new FaultRule(new RuleId(id), produce(1), RequestPhase.BEFORE_APPLY, new RuleAction.HoldRequest());
    }

    private static FaultRule withhold(String id) {
        return new FaultRule(new RuleId(id), produce(1), RequestPhase.BEFORE_SEND, new RuleAction.WithholdResponse());
    }

    @Test
    void aReleaseReturnsTheEstablishedOutcomeAndARepeatedOneReturnsTheSame() {
        FaultHandle handle = lifecycle.arm(hold("h"));
        session.request(KnownKafkaIds.PRODUCE, "t", 0);
        assertThat(handle.waitFired(LONG)).isInstanceOf(FaultWait.Fired.class);

        List<HoldOutcome> first = handle.release();
        List<HoldOutcome> again = handle.release();

        assertThat(first).hasSize(1);
        assertThat(first.get(0).state()).isEqualTo(HoldState.RELEASED);
        assertThat(first.get(0).cause()).isEqualTo(HoldCause.RELEASE_REQUESTED);
        assertThat(again).isEqualTo(first);
        assertThat(handle.waitResolved(LONG)).isInstanceOfSatisfying(FaultWait.Fired.class, fired ->
                assertThat(fired.event()).isInstanceOf(ScenarioEvent.RequestHoldResolved.class));
    }

    @Test
    void aReleaseAfterTheConnectionWasLostReturnsTheDiscardAndProcessesNothing() {
        FaultHandle handle = lifecycle.arm(hold("h"));
        session.request(KnownKafkaIds.PRODUCE, "t", 0);
        session.loseConnection();

        List<HoldOutcome> outcome = handle.release();

        assertThat(outcome).singleElement().satisfies(o -> {
            assertThat(o.state()).isEqualTo(HoldState.DISCARDED);
            assertThat(o.cause()).isEqualTo(HoldCause.CONNECTION_LOST);
        });
    }

    @Test
    void aRuleThatHoldsNothingYetIsNotFoundNeverAHang() {
        FaultHandle handle = lifecycle.arm(hold("h"));

        assertThatThrownBy(handle::release).isInstanceOf(BackendError.NotFound.class);
    }

    @Test
    void aDisarmedHandleNeverReleasesAndASecondArmingOfTheSameIdHoldsAndReleasesOnlyItsOwn() {
        FaultHandle first = lifecycle.arm(hold("h"));
        session.request(KnownKafkaIds.PRODUCE, "t", 0);
        assertThat(first.waitFired(LONG)).isInstanceOf(FaultWait.Fired.class);
        first.disarm();

        // The handle is the lifetime of one arming: after it, it is not asked to release anything, so it can never
        // release what a later arming of the same id holds.
        assertThatThrownBy(first::release)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("disarmed");

        FaultHandle second = lifecycle.arm(hold("h"));
        session.request(KnownKafkaIds.PRODUCE, "t", 0);
        assertThat(second.waitFired(LONG)).isInstanceOf(FaultWait.Fired.class);
        assertThat(second.release()).singleElement().satisfies(o -> assertThat(o.state()).isEqualTo(HoldState.RELEASED));
        assertThatThrownBy(first::release).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void anEarlierArmingsDelayedResolutionNeverSatisfiesALaterArmingsWaitForItsResolution() throws Exception {
        FaultHandle first = lifecycle.arm(hold("h"));
        session.request(KnownKafkaIds.PRODUCE, "t", 0);
        assertThat(first.waitFired(LONG)).isInstanceOf(FaultWait.Fired.class);
        first.disarm();
        FaultHandle second = lifecycle.arm(hold("h"));

        // The first arming's hold is resolved only now, after the second arming exists: same rule id, another generation.
        session.loseConnection();

        assertThat(timedOut(second, Duration.ofMillis(300), true))
                .as("a resolution that is not causally tied to a hold of this arming is never this arming's")
                .isInstanceOf(FaultWait.TimedOut.class);
        session.request(KnownKafkaIds.PRODUCE, "t", 0);
        assertThat(second.waitFired(LONG)).isInstanceOf(FaultWait.Fired.class);
        assertThat(second.release()).singleElement().satisfies(o -> assertThat(o.state()).isEqualTo(HoldState.RELEASED));
        assertThat(second.waitResolved(LONG)).as("its own hold's resolution does")
                .isInstanceOfSatisfying(FaultWait.Fired.class, fired ->
                        assertThat(((ScenarioEvent.RequestHoldResolved) fired.event()).state()).isEqualTo(HoldState.RELEASED));
    }

    @Test
    void aReleaseInFlightWhenItsRuleIsDisarmedAndArmedAgainNeverReleasesTheNewArmingsHolds() throws Exception {
        java.util.concurrent.ExecutorService pool = java.util.concurrent.Executors.newCachedThreadPool();
        try {
            FaultHandle old = lifecycle.arm(hold("h"));
            session.request(KnownKafkaIds.PRODUCE, "t", 0);
            assertThat(old.waitFired(LONG)).isInstanceOf(FaultWait.Fired.class);
            java.util.concurrent.CountDownLatch gate = new java.util.concurrent.CountDownLatch(1);
            java.util.concurrent.CountDownLatch entered = new java.util.concurrent.CountDownLatch(1);
            cluster.releaseGate = gate;
            cluster.releaseEntered = entered;
            java.util.concurrent.Future<List<HoldOutcome>> releasing = pool.submit(old::release);
            assertThat(entered.await(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();

            // The release is inside the backend. A disarm of the same handle must not slip past it and let the id be re-armed.
            java.util.concurrent.atomic.AtomicReference<Thread> disarmer = new java.util.concurrent.atomic.AtomicReference<>();
            java.util.concurrent.Future<?> disarming = pool.submit(() -> {
                disarmer.set(Thread.currentThread());
                old.disarm();
            });
            long limit = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(10);
            while (!disarming.isDone() && !(disarmer.get() != null && disarmer.get().getState() == Thread.State.WAITING)) {
                assertThat(System.nanoTime()).as("the disarm neither finished nor waited for the release").isLessThan(limit);
                Thread.onSpinWait();
            }
            FaultHandle fresh = null;
            if (disarming.isDone()) {
                // The racing order: the rule is armed again, with a hold of its own, while the old release is still in flight.
                fresh = lifecycle.arm(hold("h"));
                session.request(KnownKafkaIds.PRODUCE, "t", 0);
                assertThat(fresh.waitFired(LONG)).isInstanceOf(FaultWait.Fired.class);
            }
            gate.countDown();
            List<HoldOutcome> outcomes = releasing.get(10, java.util.concurrent.TimeUnit.SECONDS);
            disarming.get(10, java.util.concurrent.TimeUnit.SECONDS);
            if (fresh == null) {
                fresh = lifecycle.arm(hold("h"));
                session.request(KnownKafkaIds.PRODUCE, "t", 0);
                assertThat(fresh.waitFired(LONG)).isInstanceOf(FaultWait.Fired.class);
            }

            assertThat(outcomes).as("the old release resolved only what the old arming held")
                    .extracting(o -> o.request().value()).containsExactly("r1");
            assertThat(timedOut(fresh, Duration.ofMillis(300), true))
                    .as("the new arming's hold was never released by the old handle").isInstanceOf(FaultWait.TimedOut.class);
        } finally {
            cluster.releaseGate = null;
            pool.shutdownNow();
        }
    }

    /**
     * The interleaving of the review: arming 1 of the rule matches a request whose application (FaultApplied and the hold) is
     * recorded late, after arming 1 was disarmed and arming 2 began. The late events carry arming 1's generation, and the
     * hold then ends with a lost connection.
     */
    private FaultHandle secondArmingWithAFirstArmingsLateApplicationAndResolution() {
        FaultHandle first = lifecycle.arm(hold("h"));
        ScriptedCluster.Session.Matched matched = session.matchAndDelayApplication(new RuleId("h"));
        first.disarm();
        FaultHandle second = lifecycle.arm(hold("h"));
        session.applyDelayed(matched);
        session.loseConnection();
        return second;
    }

    @Test
    void anEarlierArmingsLateApplicationAndResolutionAreNeverThisArmingsWhenTheBackendStampsTheArming() throws Exception {
        FaultHandle second = secondArmingWithAFirstArmingsLateApplicationAndResolution();

        // Its own request: the second arming's hold, applied after the first arming's late events.
        session.request(KnownKafkaIds.PRODUCE, "t", 0);
        assertThat(second.waitFired(LONG)).as("its own application").isInstanceOf(FaultWait.Fired.class);
        assertThat(second.applied()).as("the first arming's late FaultApplied is not counted").isEqualTo(1);
        assertThat(timedOut(second, Duration.ofMillis(300), true))
                .as("the first arming's resolution is not the second arming's")
                .isInstanceOf(FaultWait.TimedOut.class);
        assertThat(second.release()).singleElement().satisfies(o -> assertThat(o.state()).isEqualTo(HoldState.RELEASED));
        assertThat(second.waitResolved(LONG)).as("its own resolution is")
                .isInstanceOfSatisfying(FaultWait.Fired.class, fired ->
                        assertThat(((ScenarioEvent.RequestHoldResolved) fired.event()).state()).isEqualTo(HoldState.RELEASED));
    }

    @Test
    void anEarlierArmingsLateApplicationAndResolutionAreNeverCountedWhenTheBackendStampsNoArmingAndTheArmingIsNotTheFirst() throws Exception {
        cluster.stampArmings = false;
        FaultHandle second = secondArmingWithAFirstArmingsLateApplicationAndResolution();

        // Nothing can prove which arming the late events belong to, so none of them is attributed: fail closed.
        assertThat(timedOut(second, Duration.ofMillis(500), false)).isInstanceOf(FaultWait.TimedOut.class);
        assertThat(timedOut(second, Duration.ofMillis(300), true)).isInstanceOf(FaultWait.TimedOut.class);
        assertThat(second.applied()).isZero();
        assertThat(second.hits()).isZero();
    }

    @Test
    void aBackendThatStampsNoArmingIsAttributedByRuleIdOnlyWhileTheArmingIsTheFirstOfItsId() {
        cluster.stampArmings = false;
        FaultHandle first = lifecycle.arm(hold("h"));
        session.request(KnownKafkaIds.PRODUCE, "t", 0);

        assertThat(first.waitFired(LONG)).as("no earlier arming of the id exists, so the events can only be its own")
                .isInstanceOf(FaultWait.Fired.class);
        assertThat(first.applied()).isEqualTo(1);
    }

    @Test
    void onlyAHoldRuleCanBeReleased() {
        FaultHandle handle = lifecycle.arm(new FaultRule(
                new RuleId("o"), produce(1), RequestPhase.BEFORE_APPLY, new RuleAction.Observe()));

        assertThatThrownBy(handle::release)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not a hold rule");
        assertThatThrownBy(() -> handle.waitResolved(LONG)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void aWaitForTheResolutionTimesOutWhileTheHoldIsHeldAndSeesTheResolutionOfAResponseHold() throws Exception {
        FaultHandle held = lifecycle.arm(hold("h"));
        session.request(KnownKafkaIds.PRODUCE, "t", 0);
        assertThat(timedOut(held, Duration.ofMillis(100), true)).isInstanceOf(FaultWait.TimedOut.class);

        // the same for a response hold: its resolution is the ResponseReleased of its own hold
        ScriptedCluster other = new ScriptedCluster(ScriptedCluster.WITH_HOLDS).onTime(time);
        backends.add(other);
        ScriptedCluster.Session second = (ScriptedCluster.Session) other.start(SPEC);
        FaultLifecycle secondLifecycle = new SessionFaultLifecycle(second, Duration.ofSeconds(10), time);
        FaultHandle response = secondLifecycle.arm(withhold("w"));
        second.request(KnownKafkaIds.PRODUCE, "t", 0);
        assertThat(timedOut(response, Duration.ofMillis(100), true)).isInstanceOf(FaultWait.TimedOut.class);
        response.release();
        assertThat(response.waitResolved(LONG)).isInstanceOfSatisfying(FaultWait.Fired.class, fired ->
                assertThat(fired.event()).isInstanceOf(ScenarioEvent.ResponseReleased.class));
        secondLifecycle.disarmAll();
        second.close();
    }

    @Test
    void aPortThatOffersNoHoldsRefusesARelease() {
        FaultInjectionPort noHolds = new FaultInjectionPort() {
            @Override
            public ArmedRule arm(FaultRule rule) {
                throw new UnsupportedOperationException();
            }

            @Override
            public void disarm(RuleId id) {
                throw new UnsupportedOperationException();
            }
        };

        assertThatThrownBy(() -> noHolds.release(new RuleId("h")))
                .as("a port for a capability the session does not advertise throws, it never no-ops")
                .isInstanceOf(BackendError.CapabilityMissing.class);
    }

    // --- the step engine ---

    private static Assertion anyTrace(String name) {
        return new ProtocolAssertion() {
            @Override
            public String name() {
                return name;
            }

            @Override
            public AssertionResult evaluate(List<ScenarioEvent> trace) {
                return AssertionResult.pass(name);
            }
        };
    }

    private record Nothing() implements WorkloadObservations {}

    private WorkloadDriver oneProduce() {
        return endpoints -> {
            cluster.only().request(KnownKafkaIds.PRODUCE, "t", 0);
            return new Nothing();
        };
    }

    private ScenarioOutcome run(List<Step> steps, Duration deadline, WorkloadDriver workload) {
        Scenario scenario = new Scenario("holds", SPEC, Set.of(), steps, List.of(anyTrace("trace")), deadline);
        return new ScenarioExecutionService(cluster, StepScenarioRunner.withWorkload(workload).withTimeSource(time)).execute(scenario);
    }

    @Test
    void aReleaseStepWaitsForTheHoldToBeEstablishedAndThenReleasesIt() {
        FaultRule hold = hold("h");
        ScenarioOutcome outcome = run(
                List.of(
                        new Step.Inject(hold),
                        new Step.PrepareObservation(new RuleId("kestrel-wait-1"), produce(1)), new Step.StartWorkload(), new Step.AwaitObservation(new RuleId("kestrel-wait-1")),
                        new Step.ReleaseHold(hold.id()), new Step.AwaitWorkload()),
                Duration.ofSeconds(20),
                oneProduce());

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Passed.class);
        ScriptedCluster.Session run = cluster.only();
        assertThat(run.operations()).contains("release:h");
        assertThat(run.holdOutcomes()).singleElement().satisfies(o -> assertThat(o.state()).isEqualTo(HoldState.RELEASED));
    }

    @Test
    void aBarrierOrdersArmingBeforeReleaseEvenWhenReleaseIsDeclaredFirst() {
        FaultRule hold = hold("h");
        Step.Barrier ready = new Step.Barrier("ready");
        Step.Parallel p = new Step.Parallel("hold", List.of(
                new Step.Branch("release", List.of(ready, new Step.StartWorkload(), new Step.ReleaseHold(hold.id()))),
                new Step.Branch("arm", List.of(new Step.Inject(hold), ready))), Step.JoinPolicy.WAIT_ALL);
        ScenarioOutcome outcome = run(List.of(p, new Step.AwaitWorkload()), Duration.ofSeconds(20), oneProduce());
        assertThat(outcome).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(cluster.only().holdOutcomes()).singleElement().satisfies(o -> assertThat(o.state()).isEqualTo(HoldState.RELEASED));
    }

    @Test
    void aReleaseStepForARuleNoEarlierStepArmedAsAHoldIsInvalid() {
        ScenarioOutcome outcome = run(
                List.of(new Step.StartWorkload(), new Step.ReleaseHold(new RuleId("ghost")), new Step.PrepareObservation(new RuleId("kestrel-wait-1"), produce(1)), new Step.AwaitObservation(new RuleId("kestrel-wait-1")), new Step.AwaitWorkload()),
                Duration.ofSeconds(20),
                oneProduce());

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Invalid.class, invalid ->
                assertThat(invalid.detail()).contains("ghost").contains("hold"));
    }

    @Test
    void aHoldNobodyReleasesEndsTheRunAsADeadlineAndTheCloseDiscardsIt() throws Exception {
        FaultRule hold = hold("h");
        java.util.concurrent.CountDownLatch requested = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch never = new java.util.concurrent.CountDownLatch(1);
        WorkloadDriver blocked = endpoints -> {
            cluster.only().request(KnownKafkaIds.PRODUCE, "t", 0);
            requested.countDown();
            try {
                never.await(); // the client waits for a response that never comes, until the run interrupts it
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return new Nothing();
        };
        long start = time.nanoTime();

        java.util.concurrent.Future<ScenarioOutcome> running = VirtualWaits.start(
                () -> run(List.of(new Step.Inject(hold), new Step.PrepareObservation(new RuleId("kestrel-wait-1"), produce(1)), new Step.StartWorkload(), new Step.AwaitObservation(new RuleId("kestrel-wait-1")), new Step.AwaitWorkload()), Duration.ofMillis(800), blocked));
        assertThat(requested.await(30, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
        time.awaitWaiterWithDeadline(start + Duration.ofMillis(800).toNanos()); // the run waits for its own deadline
        time.advance(Duration.ofMillis(800));
        ScenarioOutcome outcome = VirtualWaits.get(running);

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Failed.class, failed ->
                assertThat(failed.reason()).as("a hold nobody released is a deadline, never a pass").isEqualTo(FailureReason.DEADLINE_EXCEEDED));
        ScriptedCluster.Session run = cluster.only();
        assertThat(run.isClosed()).isTrue();
        assertThat(run.holdOutcomes()).singleElement().satisfies(o -> {
            assertThat(o.state()).as("the close discards what nobody released").isEqualTo(HoldState.DISCARDED);
            assertThat(o.cause()).isEqualTo(HoldCause.SESSION_CLOSED);
        });
        assertThat(run.recordedEvents())
                .as("and the discard is recorded before the stream ends")
                .anyMatch(e -> e instanceof ScenarioEvent.RequestHoldResolved r && r.cause() == HoldCause.SESSION_CLOSED);
        assertThat(run.armedRules()).as("the rule the run armed is restored however it ended").isEmpty();
    }

    @Test
    void aHoldTheBackendNeverResolvedOnTheCompleteTraceIsAnInfrastructureError() {
        cluster.skipResolution = true;
        FaultRule hold = hold("h");

        ScenarioOutcome outcome = run(
                List.of(new Step.Inject(hold), new Step.PrepareObservation(new RuleId("kestrel-wait-1"), produce(1)), new Step.StartWorkload(), new Step.AwaitObservation(new RuleId("kestrel-wait-1")), new Step.ReleaseHold(hold.id()), new Step.AwaitWorkload()),
                Duration.ofSeconds(20),
                oneProduce());

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.InfrastructureError.class, error ->
                assertThat(error.detail()).contains("h").contains("resolution"));
    }

    private static List<ScenarioEvent> resolutions(List<ScenarioEvent> events) {
        List<ScenarioEvent> out = new ArrayList<>();
        for (ScenarioEvent e : events) {
            if (e instanceof ScenarioEvent.RequestHoldResolved) {
                out.add(e);
            }
        }
        return out;
    }

    @Test
    void exactlyOneResolutionIsRecordedWhateverCloseFollowsARelease() {
        FaultHandle handle = lifecycle.arm(hold("h"));
        session.request(KnownKafkaIds.PRODUCE, "t", 0);
        handle.release();
        session.close();

        assertThat(resolutions(session.recordedEvents())).as("the close does not resolve a resolved hold again").hasSize(1);
        assertThat(Optional.of(session.holdOutcomes().get(0).state())).contains(HoldState.RELEASED);
    }
}
