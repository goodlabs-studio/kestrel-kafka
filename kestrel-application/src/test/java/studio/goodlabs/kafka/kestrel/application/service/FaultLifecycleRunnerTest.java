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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.determinism.VirtualWaits;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.domain.assertion.ApplicationAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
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
import studio.goodlabs.kafka.kestrel.domain.outcome.FailureReason;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;

/**
 * The fault lifecycle of the step engine (#68, #13; ADR-0004 and ADR-0012 as amended): what a fault
 * that never matched, that matched and did not execute, or that executed and was followed by a failed
 * recovery assertion is, and that the rules a run armed are restored however it ends.
 */
// A watchdog only: on time that never moves by itself a broken wait would otherwise hang the build.
@org.junit.jupiter.api.Timeout(value = 60, unit = TimeUnit.SECONDS)
class FaultLifecycleRunnerTest {

    private static final KafkaErrorCode MESSAGE_TOO_LARGE = new KafkaErrorCode((short) 10);
    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7));

    private record Answers(List<Optional<KafkaErrorCode>> perRequest) implements WorkloadObservations {}

    /** Every deadline, wait and backend latency of the run is on this time: it moves only when a test advances it. */
    private final studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource time =
            new studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource();
    private final ScriptedCluster cluster = new ScriptedCluster().onTime(time);

    private static RequestSelector produce(int nth) {
        return RequestSelector.of(KnownKafkaIds.PRODUCE, "t", 0, new Occurrence(nth, OccurrenceScope.TOPIC_PARTITION));
    }

    private static FaultRule tooLargeOn(String id, int nth) {
        return new FaultRule(new RuleId(id), produce(nth), RequestPhase.BEFORE_APPLY, new RuleAction.ReturnError(MESSAGE_TOO_LARGE));
    }

    private static Assertion anyTrace(String name) {
        return protocol(name, trace -> AssertionResult.pass(name));
    }

    private static Assertion protocol(String name, Function<List<ScenarioEvent>, AssertionResult> check) {
        return new ProtocolAssertion() {
            @Override
            public String name() {
                return name;
            }

            @Override
            public AssertionResult evaluate(List<ScenarioEvent> trace) {
                return check.apply(trace);
            }
        };
    }

    private static Assertion recovery(String name, boolean recovers) {
        return new ApplicationAssertion() {
            @Override
            public String name() {
                return name;
            }

            @Override
            public AssertionResult evaluate(List<ScenarioEvent> trace, WorkloadObservations workload) {
                return recovers ? AssertionResult.pass(name) : AssertionResult.fail(name, "the client did not recover");
            }
        };
    }

    private static Scenario scenario(List<Step> steps, List<Assertion> assertions, Duration deadline) {
        return new Scenario("fault-lifecycle", SPEC, Set.of(), steps, assertions, deadline);
    }

    private static Scenario scenario(List<Step> steps, List<Assertion> assertions) {
        return scenario(steps, assertions, Duration.ofSeconds(20));
    }

    private WorkloadDriver produces(int requests) {
        return endpoints -> {
            List<Optional<KafkaErrorCode>> answers = new ArrayList<>();
            for (int i = 0; i < requests; i++) {
                answers.add(cluster.only().request(KnownKafkaIds.PRODUCE, "t", 0));
            }
            return new Answers(answers);
        };
    }

    private ScenarioOutcome run(Scenario scenario, StepScenarioRunner runner) {
        return new ScenarioExecutionService(cluster, runner.withTimeSource(time)).execute(scenario);
    }

    // --- the outcome mapping (ADR-0004 and ADR-0012, decided 2026-11-19) ---

    @Test
    void aRequiredFaultThatNeverMatchesByTheEndOfACompleteTraceIsInvalidNeverAPass() {
        // The rule waits for the 5th produce and the workload sends 2. Break it by dropping the check
        // that every injected rule matched: the assertion would pass on a run that never faulted anything.
        Scenario scenario = scenario(List.of(new Step.Inject(tooLargeOn("never", 5)), new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(anyTrace("anything")));

        ScenarioOutcome outcome = run(scenario, StepScenarioRunner.withWorkload(produces(2)));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Invalid.class, invalid ->
                assertThat(invalid.detail()).contains("never").contains("never matched").contains("complete trace"));
    }

    @Test
    void anUnexercisedFaultIsInvalidAlsoWhenTheRunHasNoWorkloadAtAll() {
        Scenario scenario = scenario(List.of(new Step.Inject(tooLargeOn("idle", 1))), List.of(anyTrace("anything")));

        ScenarioOutcome outcome = run(scenario, StepScenarioRunner.withoutWorkload());

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Invalid.class);
    }

    @Test
    void aFaultThatMatchedButWasNeverExecutedIsAnInfrastructureErrorNotAPassAndNotInvalid() {
        cluster.skipApply = true;
        Scenario scenario = scenario(List.of(new Step.Inject(tooLargeOn("promised", 1)), new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(anyTrace("anything")));

        ScenarioOutcome outcome = run(scenario, StepScenarioRunner.withWorkload(produces(2)));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.InfrastructureError.class, error ->
                assertThat(error.detail()).contains("promised").contains("matched").contains("FaultApplied"));
    }

    @Test
    void aFaultThatExecutedFollowedByFailedRecoveryAssertionsIsFailedAndCarriesTheResults() {
        Scenario scenario = scenario(
                List.of(new Step.Inject(tooLargeOn("fires", 1)), new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(recovery("the client recovered", false)));

        ScenarioOutcome outcome = run(scenario, StepScenarioRunner.withWorkload(produces(2)));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Failed.class, failed -> {
            assertThat(failed.reason()).isEqualTo(FailureReason.ASSERTION_FAILED);
            assertThat(failed.assertions()).hasSize(1);
        });
    }

    @Test
    void aLostObservationOutranksAnUnexercisedFaultBecauseAnEventThatWasLostIsNotAnEventThatDidNotHappen() {
        cluster.loseAfter = 1;
        Scenario scenario = scenario(List.of(new Step.Inject(tooLargeOn("never", 5)), new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(anyTrace("anything")));

        ScenarioOutcome outcome = run(scenario, StepScenarioRunner.withWorkload(produces(2)));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.InfrastructureError.class);
    }

    @Test
    void theDeadlineStillOutranksTheFaultVerdictsOfARunThatTookTooLong() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch never = new CountDownLatch(1);
        WorkloadDriver slow = endpoints -> {
            started.countDown();
            try {
                never.await(); // runs until the run interrupts it at the deadline
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return new Answers(List.of());
        };
        Scenario scenario = scenario(
                List.of(new Step.Inject(tooLargeOn("never", 1)), new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(anyTrace("anything")), Duration.ofMillis(300));
        long start = time.nanoTime();

        java.util.concurrent.Future<ScenarioOutcome> running = VirtualWaits.start(() -> run(scenario, StepScenarioRunner.withWorkload(slow)));
        assertThat(started.await(30, TimeUnit.SECONDS)).isTrue();
        VirtualWaits.blockedUntil(time, start + Duration.ofMillis(300).toNanos(), running, "the run, waiting for its workload");
        time.advance(Duration.ofMillis(300));
        ScenarioOutcome outcome = VirtualWaits.get(running);

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Failed.class,
                failed -> assertThat(failed.reason()).isEqualTo(FailureReason.DEADLINE_EXCEEDED));
    }

    @Test
    void twoActingRulesOnOneRequestLeaveTheSecondUnexecutedAndTheScenarioInvalid() {
        // The backend applies one acting rule per request (ADR-0015 defers composition): a scenario that
        // arms two for one request cannot be run as described.
        cluster.applyOnlyFirstPerRequest = true;
        Scenario scenario = scenario(
                List.of(new Step.Inject(tooLargeOn("first", 1)), new Step.Inject(tooLargeOn("second", 1)), new Step.StartWorkload(), new Step.AwaitWorkload()),
                List.of(anyTrace("anything")));

        ScenarioOutcome outcome = run(scenario, StepScenarioRunner.withWorkload(produces(1)));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Invalid.class, invalid ->
                assertThat(invalid.detail()).contains("second").contains("first").contains("one acting rule"));
    }

    // --- #13: a rule installed against a request the scenario already awaited ---

    @Test
    void aRuleInstalledAfterAwaitingAnObservationIsInvalidBeforeAnythingIsTouched() {
        // AwaitObservation(produce #1) then Inject(error on produce #2): the request may already have happened by the
        // time the rule is armed. The step engine refuses it; the rule must be armed ahead of the traffic,
        // which means before activation.
        Scenario scenario = scenario(
                List.of(new Step.PrepareObservation(new RuleId("kestrel-wait-1"), produce(1)), new Step.StartWorkload(), new Step.AwaitObservation(new RuleId("kestrel-wait-1")), new Step.Inject(tooLargeOn("late", 2)), new Step.AwaitWorkload()), List.of(anyTrace("anything")));

        ScenarioOutcome outcome = run(scenario, StepScenarioRunner.withWorkload(produces(2)));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Invalid.class, invalid ->
                assertThat(invalid.detail()).contains("late").contains("workload start"));
        assertThat(cluster.sessions).as("detected before any backend was asked, so no session was started").isEmpty();
    }

    @Test
    void aRuleOnAnotherTopicAfterAWaitIsAlsoRefusedBeforeTrafficStarts() {
        FaultRule elsewhere = new FaultRule(
                new RuleId("elsewhere"),
                RequestSelector.of(KnownKafkaIds.PRODUCE, "u", 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                RequestPhase.BEFORE_APPLY,
                new RuleAction.Observe());
        Scenario scenario = scenario(
                List.of(new Step.PrepareObservation(new RuleId("kestrel-wait-1"), produce(1)), new Step.StartWorkload(), new Step.AwaitObservation(new RuleId("kestrel-wait-1")), new Step.Inject(elsewhere), new Step.AwaitWorkload()), List.of(anyTrace("anything")));

        ScenarioOutcome outcome = run(scenario, StepScenarioRunner.withWorkload(produces(1)));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Invalid.class,
                invalid -> assertThat(invalid.detail()).contains("workload start"));
        assertThat(cluster.sessions).isEmpty();
    }

    // --- restoration ---

    @Test
    void aFailedPartialInjectionStillRestoresAndDoesNotMaskTheOriginalFailure() {
        cluster.failArmOf = "second";
        cluster.failDisarm = true;
        Scenario scenario = scenario(
                List.of(new Step.Inject(tooLargeOn("first", 1)), new Step.Inject(tooLargeOn("second", 2)), new Step.StartWorkload(), new Step.AwaitWorkload()),
                List.of(anyTrace("anything")));

        assertThatThrownBy(() -> StepScenarioRunner.withWorkload(produces(1)).run(scenario, cluster.start(SPEC)))
                .isInstanceOfSatisfying(BackendError.TransportFailure.class, original -> {
                    assertThat(original.getMessage()).contains("arming second failed");
                    assertThat(original.getSuppressed())
                            .as("the failed restore is attached, never replacing the original failure")
                            .anySatisfy(s -> assertThat(s.getMessage()).contains("disarming first failed"));
                });
    }

    @Test
    void anInjectionThatThrowsAfterTheBackendInstalledTheRuleIsDisarmedByItsOwnIdSoNothingIsLeftBehind() {
        cluster.installThenFailArmOf = "only";
        Scenario scenario = scenario(List.of(new Step.Inject(tooLargeOn("only", 1)), new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(anyTrace("anything")));

        assertThatThrownBy(() -> StepScenarioRunner.withWorkload(produces(1)).run(scenario, cluster.start(SPEC)))
                .isInstanceOf(BackendError.TransportFailure.class);

        assertThat(cluster.only().armedRules()).as("an arm that threw is effect-unknown, so it was disarmed").isEmpty();
        assertThat(cluster.only().operations()).contains("disarm:only");
    }

    @Test
    void anEffectUnknownInjectionWhoseCleanupFailsKeepsTheOriginalFailureWithTheCleanupSuppressed() {
        cluster.installThenFailArmOf = "only";
        cluster.failDisarm = true;
        Scenario scenario = scenario(List.of(new Step.Inject(tooLargeOn("only", 1)), new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(anyTrace("anything")));

        assertThatThrownBy(() -> StepScenarioRunner.withWorkload(produces(1)).run(scenario, cluster.start(SPEC)))
                .isInstanceOfSatisfying(BackendError.TransportFailure.class, original -> {
                    assertThat(original.getMessage()).contains("timed out after install");
                    assertThat(original.getSuppressed())
                            .anySatisfy(s -> assertThat(s.getMessage()).contains("disarming only failed"));
                });
    }

    @Test
    void aFailedPartialInjectionDisarmsWhatWasArmedSoNothingIsLeftBehind() {
        cluster.failArmOf = "second";
        Scenario scenario = scenario(
                List.of(new Step.Inject(tooLargeOn("first", 1)), new Step.Inject(tooLargeOn("second", 2)), new Step.StartWorkload(), new Step.AwaitWorkload()),
                List.of(anyTrace("anything")));

        ScenarioOutcome outcome = run(scenario, StepScenarioRunner.withWorkload(produces(1)));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.InfrastructureError.class);
        assertThat(cluster.only().armedRules()).as("nothing armed after the run").isEmpty();
        assertThat(cluster.only().operations()).contains("disarm:first");
    }

    @Test
    void aPassedRunDisarmsItsInjectedRulesBeforeItClosesTheSession() {
        Scenario scenario = scenario(List.of(new Step.Inject(tooLargeOn("fires", 1)), new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(anyTrace("anything")));

        ScenarioOutcome outcome = run(scenario, StepScenarioRunner.withWorkload(produces(1)));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(cluster.only().operationsAtClose()).as("restored while the session was still open").contains("disarm:fires");
        assertThat(cluster.only().armedRules()).isEmpty();
    }

    @Test
    void aRestoreThatFailsAfterAnOtherwiseGoodRunIsAnInfrastructureErrorNeverAPass() {
        cluster.failDisarm = true;
        Scenario scenario = scenario(List.of(new Step.Inject(tooLargeOn("fires", 1)), new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(anyTrace("anything")));

        ScenarioOutcome outcome = run(scenario, StepScenarioRunner.withWorkload(produces(1)));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.InfrastructureError.class,
                error -> assertThat(error.detail()).contains("could not be restored").contains("fires"));
    }

    @Test
    void cancellingARunRestoresItsRulesEvenThoughTheThreadIsInterrupted() throws Exception {
        Scenario scenario = scenario(
                List.of(new Step.Inject(tooLargeOn("armed", 1)), new Step.PrepareObservation(new RuleId("kestrel-wait-1"), produce(99)), new Step.StartWorkload(), new Step.AwaitObservation(new RuleId("kestrel-wait-1")), new Step.AwaitWorkload()), List.of(anyTrace("anything")));
        AtomicReference<ScenarioOutcome> outcome = new AtomicReference<>();
        Thread run = new Thread(() -> outcome.set(run(scenario, StepScenarioRunner.withWorkload(produces(1)))));
        run.start();
        cluster.awaitOperation("arm:kestrel-wait-1");

        run.interrupt();
        run.join(10_000);

        assertThat(outcome.get()).isInstanceOf(ScenarioOutcome.Cancelled.class);
        assertThat(cluster.only().armedRules()).as("cancellation restored what the run armed").isEmpty();
    }

    @Test
    void cleanupOnCancellationIsBoundedEvenWhenTheBackendNeverAnswersTheDisarm() throws Exception {
        CountDownLatch gate = new CountDownLatch(1);
        try {
            StepScenarioRunner runner = new StepScenarioRunner(
                    produces(1), StepScenarioRunner.DEFAULT_DRAIN_TIMEOUT, Duration.ofMillis(300)).withTimeSource(time);
            Scenario scenario = scenario(
                    List.of(new Step.Inject(tooLargeOn("armed", 1)), new Step.PrepareObservation(new RuleId("kestrel-wait-1"), produce(99)), new Step.StartWorkload(), new Step.AwaitObservation(new RuleId("kestrel-wait-1")), new Step.AwaitWorkload()), List.of(anyTrace("anything")));
            AtomicReference<ScenarioOutcome> outcome = new AtomicReference<>();
            Thread run = new Thread(() -> outcome.set(run(scenario, runner)));
            run.start();
            cluster.awaitOperation("arm:kestrel-wait-1");
            cluster.disarmGate = gate;
            CountDownLatch cleanupEntered = new CountDownLatch(1);
            cluster.onDisarm = id -> cleanupEntered.countDown();

            long start = time.nanoTime();
            run.interrupt();
            // The cleanup has its own 300 ms and is blocked on the disarm the backend never answers: one nanosecond inside the
            // budget the run is still there, and when the budget is spent it ends.
            long cleanupEnds = start + Duration.ofMillis(300).toNanos();
            assertThat(cleanupEntered.await(30, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            time.awaitWaiterWithDeadline(cleanupEnds);
            time.advance(Duration.ofMillis(300).minusNanos(1));
            time.awaitWaiterWithDeadline(cleanupEnds);
            assertThat(run.isAlive()).as("one nanosecond inside the cleanup budget the run still waits for the disarm").isTrue();
            time.advance(Duration.ofNanos(1));
            run.join(30_000); // a watchdog on the join: the budget is spent, so the run ends by itself

            assertThat(run.isAlive()).as("the run ended although the backend never answered the disarm").isFalse();
            assertThat(outcome.get()).isInstanceOfSatisfying(ScenarioOutcome.InfrastructureError.class,
                    error -> assertThat(error.detail()).contains("restoration actors did not terminate")
                            .contains("cancelled").contains("could not be restored"));
        } finally {
            gate.countDown();
        }
    }

}
