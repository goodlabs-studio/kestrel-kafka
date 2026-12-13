// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource;
import studio.goodlabs.kafka.kestrel.determinism.VirtualWaits;
import studio.goodlabs.kafka.kestrel.domain.assertion.ApplicationAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ApiVersionRange;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProtocolMode;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirements;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.compatibility.RuntimePremise;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ScenarioCompatibility;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.outcome.FailureReason;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioVariant;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;

/**
 * The step engine against a cluster that records, matches and delivers late and from another
 * thread. Each test that shows a rule of the runner is also a mutation target: the comment on it
 * says what breaks it.
 */
class StepScenarioRunnerTest {

    private static final KafkaErrorCode MESSAGE_TOO_LARGE = new KafkaErrorCode((short) 10);
    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7));

    /** What the application saw for each request it made: the error it was answered with, if any. */
    private record Answers(List<Optional<KafkaErrorCode>> perRequest) implements WorkloadObservations {}

    /**
     * The time of the runner under test and of the backend's latencies. It moves only when a test advances it, so no test of this
     * class waits for a duration; a test of a deadline advances it explicitly (see the end of the class).
     */
    private final ManualTimeSource time = new ManualTimeSource();

    private final ScriptedCluster cluster = new ScriptedCluster().onTime(time);

    // --- building blocks ---

    private static RequestSelector produce(int nth) {
        return RequestSelector.of(KnownKafkaIds.PRODUCE, "t", 0, new Occurrence(nth, OccurrenceScope.TOPIC_PARTITION));
    }

    private static FaultRule tooLargeOn(String id, int nth) {
        return new FaultRule(new RuleId(id), produce(nth), RequestPhase.BEFORE_APPLY, new RuleAction.ReturnError(MESSAGE_TOO_LARGE));
    }

    private static Scenario scenario(List<Step> steps, List<Assertion> assertions, Duration deadline) {
        return new Scenario("runner-under-test", SPEC, Set.of(), steps, assertions, deadline);
    }

    private static Scenario scenario(List<Step> steps, List<Assertion> assertions) {
        return scenario(steps, assertions, Duration.ofSeconds(20));
    }

    private static Assertion protocol(String name, Function<List<ScenarioEvent>, AssertionResult> check) {
        return new ProtocolAssertion() {
            @Override
            public String name() {
                return name;
            }

            @Override
            public Set<CapabilityRequirement> requires() {
                return Set.of(
                        new CapabilityRequirement(CoreCapabilities.OBSERVATION),
                        new CapabilityRequirement(ObservationCapabilities.FAULT_APPLIED));
            }

            @Override
            public AssertionResult evaluate(List<ScenarioEvent> trace) {
                return check.apply(trace);
            }
        };
    }

    private static Assertion application(String name, Function<Answers, AssertionResult> check) {
        return new ApplicationAssertion() {
            @Override
            public String name() {
                return name;
            }

            @Override
            public AssertionResult evaluate(List<ScenarioEvent> trace, WorkloadObservations workload) {
                return check.apply((Answers) workload);
            }
        };
    }

    private static long count(List<ScenarioEvent> trace, Class<? extends ScenarioEvent> type) {
        return trace.stream().filter(type::isInstance).count();
    }

    private static Assertion faultAppliedOnce() {
        return protocol("the fault was applied exactly once", trace -> count(trace, ScenarioEvent.FaultApplied.class) == 1
                ? AssertionResult.pass("the fault was applied exactly once")
                : AssertionResult.fail("the fault was applied exactly once", "saw " + count(trace, ScenarioEvent.FaultApplied.class)));
    }

    /** A workload that sends {@code requests} produce requests and reports what each was answered with. */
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
        return new ScenarioExecutionService(cluster, runner).execute(scenario);
    }

    private static List<AssertionResult> resultsOf(ScenarioOutcome outcome) {
        if (outcome instanceof ScenarioOutcome.Passed passed) {
            return passed.assertions();
        }
        return ((ScenarioOutcome.Failed) outcome).assertions();
    }

    // --- the happy path, end to end ---

    @Test
    void aFaultAnObservationWaitAndAnAssertionRunEndToEnd() {
        Scenario scenario = scenario(
                List.of(new Step.Inject(tooLargeOn("too-large", 2)), new Step.PrepareObservation(new RuleId("kestrel-wait-1"), produce(3)), new Step.StartWorkload(), new Step.AwaitObservation(new RuleId("kestrel-wait-1")), new Step.AwaitWorkload()),
                List.of(
                        faultAppliedOnce(),
                        application("the client saw the error on the second request only", answers -> answers.perRequest()
                                        .equals(List.of(Optional.empty(), Optional.of(MESSAGE_TOO_LARGE), Optional.empty()))
                                ? AssertionResult.pass("the client saw the error on the second request only")
                                : AssertionResult.fail("the client saw the error on the second request only", answers.toString()))));

        ScenarioOutcome outcome = run(scenario, StepScenarioRunner.withWorkload(produces(3)));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(resultsOf(outcome)).hasSize(2).allMatch(AssertionResult::passed);
    }

    @Test
    void anInjectIsAcknowledgedBeforeAnyTrafficAndTheWaitIsArmedBeforeTheWorkloadStarts() {
        Scenario scenario = scenario(
                List.of(new Step.Inject(tooLargeOn("first", 1)), new Step.Mutate(new ClusterMutation.MoveLeader(
                        new TopicPartition("t", 0), new BrokerId(0))), new Step.PrepareObservation(new RuleId("kestrel-wait-1"), produce(2)), new Step.StartWorkload(), new Step.AwaitObservation(new RuleId("kestrel-wait-1")), new Step.AwaitWorkload()),
                List.of(faultAppliedOnce()));

        ScenarioOutcome outcome = run(scenario, StepScenarioRunner.withWorkload(produces(2)));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(cluster.only().operations())
                .as("steps in order, each applied while the cluster was idle, then the wait, then traffic")
                .containsExactly(
                        "arm:first", "mutate:move-leader", "arm:kestrel-wait-1", "request", "request", "disarm:kestrel-wait-1",
                        "disarm:first");
    }

    @Test
    void preparedObservationsRetainMatchesThatPrecedeEveryAwaitAndCanBeReadAgain() throws Exception {
        RuleId first = new RuleId("first-observation");
        RuleId second = new RuleId("second-observation");
        CountDownLatch recorded = new CountDownLatch(1);
        Scenario scenario = scenario(List.of(
                new Step.PrepareObservation(first, produce(1)),
                new Step.PrepareObservation(second, produce(2)), new Step.StartWorkload(),
                new Step.AwaitSignal("recorded"),
                new Step.AwaitObservation(second),
                new Step.AwaitObservation(first),
                new Step.AwaitObservation(second), new Step.AwaitWorkload()), List.of(protocol("both matches", trace -> {
                    List<RuleId> matches = trace.stream().filter(ScenarioEvent.RuleMatched.class::isInstance)
                            .map(ScenarioEvent.RuleMatched.class::cast).map(ScenarioEvent.RuleMatched::ruleId).toList();
                    return matches.equals(List.of(first, second)) && count(trace, ScenarioEvent.FaultApplied.class) == 0
                            ? AssertionResult.pass("both matches") : AssertionResult.fail("both matches", matches.toString());
                })));
        WorkloadDriver driver = endpoints -> {
            var result = produces(2).run(endpoints);
            recorded.countDown(); // both requests and their matches have been recorded before any await
            return result;
        };
        StepScenarioRunner runner = StepScenarioRunner.withWorkload(driver)
                .withSignals((name, max) -> {
                    // The test never advances time here; this is a watchdog, not a behavioural deadline.
                    if (!recorded.await(30, java.util.concurrent.TimeUnit.SECONDS)) {
                        throw new AssertionError("workload did not record its requests");
                    }
                    return true;
                });
        assertThat(await(runOnVirtualTime(scenario, runner))).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(cluster.only().operations()).containsExactly("arm:first-observation", "arm:second-observation",
                "request", "request", "disarm:second-observation", "disarm:first-observation");
        time.assertNoOutstandingWork();
    }

    @Test
    void theTraceAssertionsReadIsEverythingTheBackendRecordedEvenWhenItsDeliveryLagsTheWorkload() throws Exception {
        // The workload finishes long before the lagging backend has delivered its events. Evaluating on
        // what had arrived would count too few requests; the runner must wait for the backend to say the
        // trace is complete. (Break it by not closing the session and evaluating on what has arrived.)
        cluster.holdDeliveryAtStart = true; // nothing is delivered until the test releases it
        Assertion allRequestsSeen = protocol("all 40 requests were observed", trace -> count(trace, ScenarioEvent.RequestObserved.class) == 40
                ? AssertionResult.pass("all 40 requests were observed")
                : AssertionResult.fail("all 40 requests were observed", "saw " + count(trace, ScenarioEvent.RequestObserved.class)));

        long start = time.nanoTime();
        CompletableFuture<ScenarioOutcome> running = runOnVirtualTime(scenario(List.of(new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(allRequestsSeen)), StepScenarioRunner.withWorkload(produces(40)));
        // The workload is done and nothing has been delivered: the run waits for the backend's completion, with its drain bound.
        time.awaitWaiterWithDeadline(start + StepScenarioRunner.DEFAULT_DRAIN_TIMEOUT.toNanos());
        assertThat(running.isDone()).as("the run did not evaluate on what had arrived (nothing)").isFalse();
        cluster.only().releaseDelivery();
        ScenarioOutcome outcome = await(running);

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(cluster.only().isClosed()).as("completeness is learned by closing the session").isTrue();
    }

    // --- deadline and cancellation ---

    @Test
    void interruptingTheRunIsCancellationAndLeavesTheInterruptSet() throws Exception {
        Scenario scenario = scenario(List.of(new Step.PrepareObservation(new RuleId("kestrel-wait-1"), produce(99)), new Step.StartWorkload(), new Step.AwaitObservation(new RuleId("kestrel-wait-1")), new Step.AwaitWorkload()), List.of(faultAppliedOnce()));
        ScenarioOutcome[] outcome = new ScenarioOutcome[1];
        AtomicBoolean interruptStillSet = new AtomicBoolean();
        Thread runner = new Thread(() -> {
            outcome[0] = run(scenario, StepScenarioRunner.withWorkload(produces(1)));
            interruptStillSet.set(Thread.currentThread().isInterrupted());
        });
        runner.start();
        cluster.awaitOperation("arm:kestrel-wait-1");

        runner.interrupt();
        runner.join(10_000);

        assertThat(outcome[0]).isInstanceOf(ScenarioOutcome.Cancelled.class);
        assertThat(interruptStillSet).as("a caller that interrupts must still see it").isTrue();
    }

    @Test
    void assertionsThatTakeLongerThanTheDeadlineAreNotAPass() throws Exception {
        Object monitor = new Object();
        // The evaluation takes 250 ms of the run's time, which is longer than the 100 ms deadline.
        Assertion slow = protocol("slow", trace -> {
            try {
                synchronized (monitor) {
                    long limit = time.nanoTime() + Duration.ofMillis(250).toNanos();
                    long left;
                    while ((left = limit - time.nanoTime()) > 0) {
                        time.waitUntil(monitor, limit);
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return AssertionResult.pass("slow");
        });
        long start = time.nanoTime();
        CompletableFuture<ScenarioOutcome> run = CompletableFuture.supplyAsync(() -> run(
                scenario(List.of(new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(slow), Duration.ofMillis(100)),
                StepScenarioRunner.withWorkload(produces(1)).withTimeSource(time)));
        time.awaitWaiterWithDeadline(start + Duration.ofMillis(250).toNanos()); // inside the evaluation, which has not yet ended

        time.advance(Duration.ofMillis(250));
        ScenarioOutcome outcome = await(run);

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Failed.class, failed -> {
            assertThat(failed.reason()).isEqualTo(FailureReason.DEADLINE_EXCEEDED);
            assertThat(failed.assertions()).as("what was evaluated is kept").hasSize(1);
        });
    }

    @Test
    void aWorkloadIsNeverStartedOnceAnEarlierStepHasUsedTheDeadline() throws Exception {
        cluster.mutationMillis = 250;
        AtomicBoolean started = new AtomicBoolean();
        WorkloadDriver driver = endpoints -> {
            started.set(true);
            return new Answers(List.of());
        };
        Scenario scenario = scenario(
                List.of(
                        new Step.Mutate(new ClusterMutation.MoveLeader(new TopicPartition("t", 0), new BrokerId(0))),
                        new Step.PrepareObservation(new RuleId("kestrel-wait-1"), produce(1)), new Step.StartWorkload(), new Step.AwaitObservation(new RuleId("kestrel-wait-1")), new Step.AwaitWorkload()),
                List.of(faultAppliedOnce()),
                Duration.ofMillis(50));

        long start = time.nanoTime();
        CompletableFuture<ScenarioOutcome> running = runOnVirtualTime(scenario, StepScenarioRunner.withWorkload(driver));
        time.awaitWaiterWithDeadline(start + Duration.ofMillis(250).toNanos()); // inside the 250 ms mutation, 50 ms past the deadline
        time.advance(Duration.ofMillis(250));
        ScenarioOutcome outcome = await(running);

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Failed.class,
                failed -> assertThat(failed.reason()).isEqualTo(FailureReason.DEADLINE_EXCEEDED));
        assertThat(started).as("aborted at the earliest safe boundary").isFalse();
        assertThat(cluster.only().operations()).doesNotContain("arm:kestrel-wait-1");
    }

    @Test
    void anAssertionThatSwallowsTheInterruptAndPassesIsStillCancelled() throws Exception {
        CountDownLatch assertionStarted = new CountDownLatch(1);
        Assertion swallowsInterrupt = protocol("swallows the interrupt", trace -> {
            assertionStarted.countDown();
            try {
                new CountDownLatch(1).await(); // evaluating until interrupted, which nothing else ends
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt(); // keeps the flag, like well-behaved code
            }
            return AssertionResult.pass("swallows the interrupt");
        });
        ScenarioOutcome[] outcome = new ScenarioOutcome[1];
        AtomicBoolean interruptStillSet = new AtomicBoolean();
        Thread runner = new Thread(() -> {
            outcome[0] = run(scenario(List.of(new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(swallowsInterrupt)), StepScenarioRunner.withWorkload(produces(1)));
            interruptStillSet.set(Thread.currentThread().isInterrupted());
        });
        runner.start();
        assertThat(assertionStarted.await(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();

        runner.interrupt();
        runner.join(10_000);

        assertThat(outcome[0]).isInstanceOf(ScenarioOutcome.Cancelled.class);
        assertThat(interruptStillSet).as("the caller still sees its interrupt").isTrue();
    }

    @Test
    void aWorkloadThatReturnsNoObservationsIsAnInfrastructureErrorNotAPass() {
        WorkloadDriver silent = endpoints -> null;
        Assertion ignoresEvidence = application("ignores its evidence", answers -> AssertionResult.pass("ignores its evidence"));

        ScenarioOutcome outcome = run(scenario(List.of(new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(ignoresEvidence)), StepScenarioRunner.withWorkload(silent));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.InfrastructureError.class,
                error -> assertThat(error.detail()).contains("no observations"));
    }

    @Test
    void aFaultAndAPreparedObservationCannotShareAnId() {
        // An injected rule must never satisfy a prepared observation through an id collision.
        Scenario scenario = scenario(
                List.of(new Step.Inject(tooLargeOn("kestrel-wait-1", 1)), new Step.PrepareObservation(new RuleId("kestrel-wait-1"), produce(99)), new Step.StartWorkload(), new Step.AwaitObservation(new RuleId("kestrel-wait-1")), new Step.AwaitWorkload()),
                List.of(faultAppliedOnce()));

        ScenarioOutcome outcome = run(scenario, StepScenarioRunner.withWorkload(produces(1)));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Invalid.class,
                invalid -> assertThat(invalid.detail()).contains("kestrel-wait-1").contains("twice"));
        assertThat(cluster.sessions).as("detected before any backend was asked, so nothing was armed").isEmpty();
    }

    // --- assertions ---

    @Test
    void aFailedAssertionIsAFailureThatCarriesEveryResult() {
        Scenario scenario = scenario(
                List.of(new Step.StartWorkload(), new Step.AwaitWorkload()),
                List.of(
                        faultAppliedOnce(), // no fault was injected: zero applications
                        protocol("a request was observed", trace -> count(trace, ScenarioEvent.RequestObserved.class) > 0
                                ? AssertionResult.pass("a request was observed")
                                : AssertionResult.fail("a request was observed", "none"))));

        ScenarioOutcome outcome = run(scenario, StepScenarioRunner.withWorkload(produces(1)));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Failed.class, failed -> {
            assertThat(failed.reason()).isEqualTo(FailureReason.ASSERTION_FAILED);
            assertThat(failed.assertions()).extracting(AssertionResult::passed).containsExactly(false, true);
            assertThat(failed.detail()).contains("the fault was applied exactly once");
        });
    }

    @Test
    void aScenarioThatAssertsNothingCannotPass() {
        ScenarioOutcome outcome = run(scenario(List.of(new Step.StartWorkload(), new Step.AwaitWorkload()), List.of()), StepScenarioRunner.withWorkload(produces(1)));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Invalid.class);
    }

    @Test
    void anAssertionThatThrowsIsInvalidNeverAPass() {
        Assertion broken = protocol("broken", trace -> {
            throw new IllegalStateException("bug in the assertion");
        });

        ScenarioOutcome outcome = run(scenario(List.of(new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(broken)), StepScenarioRunner.withWorkload(produces(1)));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Invalid.class,
                invalid -> assertThat(invalid.detail()).contains("broken").contains("bug in the assertion"));
    }

    // --- an unreliable trace is an infrastructure error, never an absent event ---

    @Test
    void anObservationThatWasLostIsAnInfrastructureErrorEvenIfTheAssertionWouldHavePassed() {
        cluster.loseAfter = 3;
        Assertion vacuous = protocol("nothing bad was seen", trace -> AssertionResult.pass("nothing bad was seen"));

        ScenarioOutcome outcome = run(scenario(List.of(new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(vacuous)), StepScenarioRunner.withWorkload(produces(5)));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.InfrastructureError.class,
                error -> assertThat(error.detail()).contains("observation lost"));
    }

    @Test
    void aGapInTheSequenceIsAnInfrastructureError() {
        cluster.gapAt = 2;
        Assertion vacuous = protocol("nothing bad was seen", trace -> AssertionResult.pass("nothing bad was seen"));

        ScenarioOutcome outcome = run(scenario(List.of(new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(vacuous)), StepScenarioRunner.withWorkload(produces(5)));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.InfrastructureError.class,
                error -> assertThat(error.detail()).contains("gap-free"));
    }

    @Test
    void aTraceThatIsNeverToldToBeCompleteIsNotEvaluated() throws Exception {
        cluster.neverComplete = true;
        AtomicBoolean evaluated = new AtomicBoolean();
        Assertion vacuous = protocol("nothing bad was seen", trace -> {
            evaluated.set(true);
            return AssertionResult.pass("nothing bad was seen");
        });
        StepScenarioRunner impatient = new StepScenarioRunner(produces(2), Duration.ofMillis(300)).withTimeSource(time);

        // The drain waits exactly its 300 ms for a completion that never comes.
        ScenarioOutcome outcome = VirtualWaits.endingExactlyAt(time, Duration.ofMillis(300),
                () -> run(scenario(List.of(new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(vacuous)), impatient));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.InfrastructureError.class,
                error -> assertThat(error.detail()).contains("did not complete"));
        assertThat(evaluated).isFalse();
    }

    @Test
    void aWaitWhoseRuleCameBackWithoutACursorIsABackendContractViolation() {
        cluster.noCursor = true;

        ScenarioOutcome outcome = run(
                scenario(List.of(new Step.PrepareObservation(new RuleId("kestrel-wait-1"), produce(1)), new Step.StartWorkload(), new Step.AwaitObservation(new RuleId("kestrel-wait-1")), new Step.AwaitWorkload()), List.of(faultAppliedOnce())),
                StepScenarioRunner.withWorkload(produces(1)));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.InfrastructureError.class,
                error -> assertThat(error.detail()).contains("replay cursor"));
    }

    @Test
    void aPreactivationSignalDoesNotStartTrafficAndCompletionPrecedesLaterSteps() throws Exception {
        AtomicBoolean permitted = new AtomicBoolean();
        AtomicBoolean finished = new AtomicBoolean();
        AtomicBoolean postCompletion = new AtomicBoolean();
        Scenario scenario = scenario(List.of(new Step.AwaitSignal("permit"), new Step.StartWorkload(),
                new Step.AwaitWorkload(), new Step.AwaitSignal("after")), List.of(protocol("one request", trace ->
                count(trace, ScenarioEvent.RequestObserved.class) == 1 ? AssertionResult.pass("one request")
                        : AssertionResult.fail("one request", "wrong request count"))));
        StepScenarioRunner runner = StepScenarioRunner.withWorkload(endpoints -> {
            if (!permitted.get()) throw new AssertionError("workload started before permission");
            var report = produces(1).run(endpoints);
            finished.set(true);
            return report;
        }).withSignals((name, max) -> {
            if (name.equals("permit")) permitted.set(true);
            else {
                if (!finished.get()) throw new AssertionError("post-completion step ran before the workload returned");
                postCompletion.set(true);
            }
            return true;
        });
        assertThat(await(runOnVirtualTime(scenario, runner))).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(postCompletion.get()).isTrue();
    }

    @Test
    void aSuppliedWorkloadWithoutLifecycleIsInvalidBeforeProvisioning() {
        ScenarioOutcome outcome = run(scenario(List.of(), List.of(faultAppliedOnce())), StepScenarioRunner.withWorkload(produces(1)));
        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Invalid.class,
                invalid -> assertThat(invalid.detail()).contains("explicit StartWorkload"));
        assertThat(cluster.sessions).isEmpty();
    }

    // --- the workload ---

    @Test
    void aWorkloadThatFailsIsAnInfrastructureErrorNotAnAssertionFailure() {
        WorkloadDriver crashing = endpoints -> {
            throw new IllegalStateException("client crashed");
        };

        ScenarioOutcome outcome = run(scenario(List.of(new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(faultAppliedOnce())), StepScenarioRunner.withWorkload(crashing));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.InfrastructureError.class,
                error -> assertThat(error.detail()).contains("workload failed").contains("client crashed"));
    }

    @Test
    void aWorkloadWhoseObservationsAreRejectedIsInvalidHoweverTheRejectionIsWrappedWhenItReachesTheRun() {
        // A binding's rejection reaches the run wrapped by whatever completion stage carried it; whether the run's wait or its read of the result sees the failure
        // first is a race (a remote binding's unreported operation was once an infrastructure error in one run in a few), so each wrapping must end the same way.
        for (Throwable thrown : List.of(new WorkloadDriver.Rejected("unreported"), new java.util.concurrent.CompletionException(new WorkloadDriver.Rejected("unreported")),
                new java.util.concurrent.CompletionException(new java.util.concurrent.CompletionException(new WorkloadDriver.Rejected("unreported"))))) {
            WorkloadDriver rejecting = endpoints -> {
                if (thrown instanceof RuntimeException runtime) throw runtime;
                throw new IllegalStateException(thrown);
            };

            ScenarioOutcome outcome = run(scenario(List.of(new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(faultAppliedOnce())), StepScenarioRunner.withWorkload(rejecting));

            assertThat(outcome).as(thrown.toString()).isInstanceOfSatisfying(ScenarioOutcome.Invalid.class, invalid -> assertThat(invalid.detail()).contains("unreported"));
        }
    }

    @Test
    void aWorkloadThatFailsWhileTheRunWaitsEndsTheWaitAtOnce() throws Exception {
        WorkloadDriver crashing = endpoints -> {
            throw new IllegalStateException("client crashed");
        };

        long start = time.nanoTime();
        // On time that does not move, only the workload's failure can end the wait: the deadline cannot.
        ScenarioOutcome outcome = await(runOnVirtualTime(
                scenario(List.of(new Step.PrepareObservation(new RuleId("kestrel-wait-1"), produce(1)), new Step.StartWorkload(), new Step.AwaitObservation(new RuleId("kestrel-wait-1")), new Step.AwaitWorkload()), List.of(faultAppliedOnce()), Duration.ofSeconds(30)),
                StepScenarioRunner.withWorkload(crashing)));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.InfrastructureError.class);
        assertThat(time.nanoTime()).as("no time passed: the wait ended at once, not at the deadline").isEqualTo(start);
    }

    @Test
    void anApplicationAssertionWithNoWorkloadCannotBeEvaluated() {
        ScenarioOutcome outcome = run(
                scenario(List.of(), List.of(application("needs a workload", answers -> AssertionResult.pass("needs a workload")))),
                StepScenarioRunner.withoutWorkload());

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Invalid.class);
    }

    @Test
    void aWaitNothingCanSatisfyIsInvalidRatherThanAWaitForTheDeadline() {
        ScenarioOutcome outcome = run(
                scenario(List.of(new Step.PrepareObservation(new RuleId("kestrel-wait-1"), produce(1)), new Step.AwaitObservation(new RuleId("kestrel-wait-1"))), List.of(faultAppliedOnce())), StepScenarioRunner.withoutWorkload());

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Invalid.class);
        assertThat(cluster.sessions).as("detected before any backend was asked").isEmpty();
    }

    @Test
    void aWorkloadWhoseClientIsNotTheOneTheCompatibilityWasSettledAgainstIsInvalid() {
        ClientProfile settledAgainst = ClientProfile.declared("kafka-clients", Set.of(new ClientProtocolMode("classic-consumer-group")));
        Scenario scenario = new Scenario(
                "profiled", SPEC, Set.of(), List.of(new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(faultAppliedOnce()), Duration.ofSeconds(20),
                new ScenarioCompatibility(CompatibilityRequirements.none(), settledAgainst));
        WorkloadDriver other = new WorkloadDriver() {
            @Override
            public ClientProfile clientProfile() {
                return ClientProfile.declared("librdkafka", Set.of());
            }

            @Override
            public WorkloadObservations run(studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints endpoints) {
                return new Answers(List.of());
            }
        };

        ScenarioOutcome outcome = run(scenario, StepScenarioRunner.withWorkload(other));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Invalid.class);
    }

    // --- nothing but an assertion verdict on a complete trace is a pass ---

    @Test
    void noOutcomeOtherThanAPassOfACompleteTraceReportsAsPassed() {
        List<ScenarioOutcome> notPasses = new ArrayList<>();
        notPasses.add(run(scenario(List.of(new Step.StartWorkload(), new Step.AwaitWorkload()), List.of()), StepScenarioRunner.withWorkload(produces(1))));
        cluster.loseAfter = 1;
        notPasses.add(run(scenario(List.of(new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(faultAppliedOnce())), StepScenarioRunner.withWorkload(produces(3))));

        assertThat(notPasses).noneMatch(o -> o instanceof ScenarioOutcome.Passed);
    }

    @Test
    void theRunnerNeverReturnsAnOutcomeThatNegotiationAlreadySettled() {
        Scenario scenario = scenario(List.of(new Step.Inject(tooLargeOn("f", 1)), new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(faultAppliedOnce()));

        ScenarioOutcome outcome = StepScenarioRunner.withWorkload(produces(1)).run(scenario, startedSession());

        assertThat(outcome).isNotInstanceOfAny(ScenarioOutcome.Unsupported.class, ScenarioOutcome.Inapplicable.class);
    }

    // --- runtime premises are checked on the run's own complete trace (#34) ---

    /** The scenario as the service hands it to a runner: resolved to a variant that carries premises. */
    private static Scenario withPremise(RuntimePremise premise, Assertion... assertions) {
        ScenarioVariant variant = new ScenarioVariant(
                "variant", CompatibilityRequirements.none(), List.of(new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(premise));
        return new Scenario(
                        "runner-under-test", SPEC, Set.of(), List.of(), List.of(assertions), Duration.ofSeconds(20),
                        ScenarioCompatibility.none(), List.of(variant))
                .resolve(variant);
    }

    private static final RuntimePremise PRODUCE_AT_9 =
            new RuntimePremise.ApiVersionObserved(KnownKafkaIds.PRODUCE, ApiVersionRange.of(9, 9));
    private static final RuntimePremise FETCH_AT_9 =
            new RuntimePremise.ApiVersionObserved(KnownKafkaIds.FETCH, ApiVersionRange.of(9, 9));

    @Test
    void theRunnerSaysItVerifiesPremisesSoTheServiceMayOfferThemScenarios() {
        assertThat(StepScenarioRunner.withWorkload(produces(1)).verifiesPremises()).isTrue();
        assertThat(StepScenarioRunner.withoutWorkload().verifiesPremises()).isTrue();
    }

    @Test
    void aPremiseThatTheCompleteTraceBearsOutLeavesThePassAlone() {
        Assertion passes = protocol("passes", trace -> AssertionResult.pass("passes"));

        ScenarioOutcome outcome = StepScenarioRunner.withWorkload(produces(2))
                .run(withPremise(PRODUCE_AT_9, passes), startedSession());

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Passed.class);
    }

    @Test
    void aViolatedPremiseIsInvalidBeforeAnyAssertionIsEvaluatedNeverAFailedAssertion() {
        AtomicBoolean evaluated = new AtomicBoolean();
        Assertion wouldFail = protocol("would fail", trace -> {
            evaluated.set(true);
            return AssertionResult.fail("would fail", "x");
        });

        ScenarioOutcome outcome = StepScenarioRunner.withWorkload(produces(2))
                .run(withPremise(FETCH_AT_9, wouldFail), startedSession());

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Invalid.class,
                invalid -> assertThat(invalid.detail()).contains("premise"));
        assertThat(evaluated).as("premises are decided first").isFalse();
    }

    @Test
    void aLostObservationIsNotTakenForARequestThatWasNeverMade() {
        // The premise would be violated on the delivered prefix, which must not be reported as Invalid.
        cluster.loseAfter = 1;
        Assertion passes = protocol("passes", trace -> AssertionResult.pass("passes"));

        ScenarioOutcome outcome = StepScenarioRunner.withWorkload(produces(5))
                .run(withPremise(FETCH_AT_9, passes), startedSession());

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.InfrastructureError.class,
                error -> assertThat(error.detail()).contains("observation lost"));
    }

    @Test
    void aGapIsNotTakenForARequestThatWasNeverMade() {
        cluster.gapAt = 2;
        Assertion passes = protocol("passes", trace -> AssertionResult.pass("passes"));

        ScenarioOutcome outcome = StepScenarioRunner.withWorkload(produces(5))
                .run(withPremise(FETCH_AT_9, passes), startedSession());

        assertThat(outcome).isInstanceOf(ScenarioOutcome.InfrastructureError.class);
    }

    @Test
    void aTraceThatWasNeverCompletedDoesNotDecideAPremise() throws Exception {
        cluster.neverComplete = true;
        Assertion passes = protocol("passes", trace -> AssertionResult.pass("passes"));
        StepScenarioRunner runner = new StepScenarioRunner(produces(1), Duration.ofMillis(300)).withTimeSource(time);
        ClusterSession session = startedSession();

        // The drain waits exactly its 300 ms for a completion that never comes.
        ScenarioOutcome outcome = VirtualWaits.endingExactlyAt(time, Duration.ofMillis(300),
                () -> runner.run(withPremise(FETCH_AT_9, passes), session));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.InfrastructureError.class);
    }

    @Test
    void aPremiseIsDecidedOnlyOnTheEventsOfTheRunsOwnSession() {
        // Another session (another run) of the same backend has produced the API the premise names.
        ScriptedCluster.Session other = (ScriptedCluster.Session) cluster.start(SPEC);
        other.request(KnownKafkaIds.FETCH, "t", 0);
        ClusterSession own = cluster.start(SPEC); // now the most recent session, the one the workload reaches
        Assertion passes = protocol("passes", trace -> AssertionResult.pass("passes"));
        WorkloadDriver driver = endpoints -> {
            cluster.only().request(KnownKafkaIds.PRODUCE, "t", 0);
            return new Answers(List.of());
        };
        assertThat(other).isNotSameAs(own);

        ScenarioOutcome outcome = StepScenarioRunner.withWorkload(driver)
                .run(withPremise(FETCH_AT_9, passes), own);

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Invalid.class);
    }

    private ClusterSession startedSession() {
        return cluster.start(SPEC);
    }

    // --- the deadline, the cleanup bound and cancellation, on time the test controls ---
    //
    // Time moves only when a test advances it, so a boundary is asserted exactly (one nanosecond before: still running; at the
    // bound: ended) and nothing guesses that a thread got somewhere. Each test advances only after the runner is known to be
    // blocked (time.awaitWaiters), which is a state of the system and not a duration.

    private CompletableFuture<ScenarioOutcome> runOnVirtualTime(Scenario scenario, StepScenarioRunner runner) {
        cluster.useTime(time);
        cluster.deliveryLagMillis = 0;
        StepScenarioRunner virtual = runner.withTimeSource(time);
        return CompletableFuture.supplyAsync(() -> run(scenario, virtual));
    }

    private static ScenarioOutcome await(CompletableFuture<ScenarioOutcome> run) throws Exception {
        // A real-time watchdog only: it keeps a broken runner from hanging the build and says nothing about behaviour.
        return run.get(30, java.util.concurrent.TimeUnit.SECONDS);
    }

    @Test
    void aWaitIsADeadlineFailureExactlyAtTheDeadlineAndNotOneNanosecondBefore() throws Exception {
        Scenario scenario = scenario(
                List.of(new Step.PrepareObservation(new RuleId("kestrel-wait-1"), produce(99)), new Step.StartWorkload(), new Step.AwaitObservation(new RuleId("kestrel-wait-1")), new Step.AwaitWorkload()), List.of(faultAppliedOnce()), Duration.ofMillis(300));
        long start = time.nanoTime();
        CompletableFuture<ScenarioOutcome> run = runOnVirtualTime(scenario, StepScenarioRunner.withWorkload(produces(2)));
        // The run waits for exactly its deadline: not a nanosecond less, which the wait's own end would show.
        time.awaitWaiterWithDeadline(start + Duration.ofMillis(300).toNanos());

        time.advance(Duration.ofMillis(300).minusNanos(1));
        time.awaitWaiterWithDeadline(start + Duration.ofMillis(300).toNanos());
        assertThat(run.isDone()).as("one nanosecond before the deadline the run is still waiting").isFalse();

        time.advance(Duration.ofNanos(1));
        assertThat(await(run)).isInstanceOfSatisfying(ScenarioOutcome.Failed.class, failed -> {
            assertThat(failed.reason()).isEqualTo(FailureReason.DEADLINE_EXCEEDED);
            assertThat(failed.detail()).contains("step 3").contains("AwaitObservation");
            assertThat(failed.assertions()).as("no assertion was evaluated on a trace that is not complete").isEmpty();
        });
        time.assertNoOutstandingWork();
    }

    @Test
    void aRunThatFinishesBeforeItsDeadlineNeedsNoTimeToPass() throws Exception {
        Scenario scenario = scenario(
                List.of(new Step.Inject(tooLargeOn("too-large", 1)), new Step.PrepareObservation(new RuleId("kestrel-wait-1"), produce(2)), new Step.StartWorkload(), new Step.AwaitObservation(new RuleId("kestrel-wait-1")), new Step.AwaitWorkload()),
                List.of(faultAppliedOnce()),
                Duration.ofMillis(300));

        CompletableFuture<ScenarioOutcome> run = runOnVirtualTime(scenario, StepScenarioRunner.withWorkload(produces(2)));

        assertThat(await(run)).as("no time passed, so no deadline could have decided this").isInstanceOf(ScenarioOutcome.Passed.class);
        time.assertNoOutstandingWork();
    }

    @Test
    void aWorkloadThatOutlivesTheDeadlineIsADeadlineFailureAndIsInterruptedWithoutAnySleep() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch interrupted = new CountDownLatch(1);
        CountDownLatch never = new CountDownLatch(1);
        WorkloadDriver blocked = endpoints -> {
            started.countDown();
            try {
                never.await();
            } catch (InterruptedException e) {
                interrupted.countDown();
                throw e;
            }
            return new Answers(List.of());
        };
        CompletableFuture<ScenarioOutcome> run = runOnVirtualTime(
                scenario(List.of(new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(faultAppliedOnce()), Duration.ofMillis(300)), StepScenarioRunner.withWorkload(blocked));
        assertThat(started.await(30, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
        time.awaitWaiters(1);

        time.advance(Duration.ofMillis(300));

        assertThat(await(run)).isInstanceOfSatisfying(ScenarioOutcome.Failed.class,
                failed -> assertThat(failed.reason()).isEqualTo(FailureReason.DEADLINE_EXCEEDED));
        assertThat(interrupted.await(30, java.util.concurrent.TimeUnit.SECONDS)).as("the workload was stopped").isTrue();
    }

    @Test
    void aStepThatTookTheWholeDeadlineIsNotFollowedByAPass() throws Exception {
        // The mutation takes 250 ms of the backend's time and the deadline is 50 ms. Advancing past both lets the step return:
        // only the check after it can notice, and a run that outlived its deadline is not a pass however its last step ended.
        cluster.mutationMillis = 250;
        Assertion alwaysPasses = protocol("always passes", trace -> AssertionResult.pass("always passes"));
        Scenario scenario = scenario(
                List.of(new Step.Mutate(new ClusterMutation.MoveLeader(new TopicPartition("t", 0), new BrokerId(0)))),
                List.of(alwaysPasses),
                Duration.ofMillis(50));
        CompletableFuture<ScenarioOutcome> run = runOnVirtualTime(scenario, StepScenarioRunner.withoutWorkload());
        time.awaitWaiters(1);

        time.advance(Duration.ofMillis(250));

        assertThat(await(run)).isInstanceOfSatisfying(ScenarioOutcome.Failed.class,
                failed -> assertThat(failed.reason()).isEqualTo(FailureReason.DEADLINE_EXCEEDED));
    }

    @Test
    void aStepThatEndsInsideTheDeadlineIsNotAFailure() throws Exception {
        cluster.mutationMillis = 40;
        Scenario scenario = scenario(
                List.of(new Step.Mutate(new ClusterMutation.MoveLeader(new TopicPartition("t", 0), new BrokerId(0)))),
                List.of(protocol("always passes", trace -> AssertionResult.pass("always passes"))),
                Duration.ofMillis(50));
        CompletableFuture<ScenarioOutcome> run = runOnVirtualTime(scenario, StepScenarioRunner.withoutWorkload());
        time.awaitWaiters(1);

        time.advance(Duration.ofMillis(40));

        assertThat(await(run)).as("40 ms of a 50 ms deadline").isInstanceOf(ScenarioOutcome.Passed.class);
    }

    @Test
    void theCleanupBudgetIsItsOwnAndABackendThatNeverAnswersTheDisarmCannotHoldTheRunPastIt() throws Exception {
        CountDownLatch gate = new CountDownLatch(1);
        try {
            StepScenarioRunner runner = new StepScenarioRunner(
                    produces(1), StepScenarioRunner.DEFAULT_DRAIN_TIMEOUT, Duration.ofSeconds(2));
            Scenario scenario = scenario(
                    List.of(new Step.Inject(tooLargeOn("armed", 1)), new Step.PrepareObservation(new RuleId("kestrel-wait-1"), produce(99)), new Step.StartWorkload(), new Step.AwaitObservation(new RuleId("kestrel-wait-1")), new Step.AwaitWorkload()),
                    List.of(faultAppliedOnce()),
                    Duration.ofMillis(100));
            long start = time.nanoTime();
            cluster.disarmGate = gate;
            CountDownLatch cleanupEntered = new CountDownLatch(1);
            cluster.onDisarm = id -> cleanupEntered.countDown();
            CompletableFuture<ScenarioOutcome> run = runOnVirtualTime(scenario, runner);
            time.awaitWaiterWithDeadline(start + Duration.ofMillis(100).toNanos());

            time.advance(Duration.ofMillis(100)); // the scenario's deadline: the run stops and restores what it armed
            // Now blocked on the cleanup, whose 2 s budget starts here and is not the scenario's.
            long cleanupEnds = start + Duration.ofMillis(100).plusSeconds(2).toNanos();
            assertThat(cleanupEntered.await(30, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            time.awaitWaiterWithDeadline(cleanupEnds);
            time.advance(Duration.ofSeconds(2).minusNanos(1));
            time.awaitWaiterWithDeadline(cleanupEnds);
            assertThat(run.isDone()).as("one nanosecond inside the cleanup budget the run still waits for the disarm").isFalse();

            time.advance(Duration.ofNanos(1));

            assertThat(await(run)).as("the budget is spent; unresolved cleanup is infrastructure failure, not a behavioural verdict")
                    .isInstanceOfSatisfying(ScenarioOutcome.InfrastructureError.class,
                            error -> assertThat(error.detail()).contains("restoration actors did not terminate")
                                    .contains("deadline").contains("could not be restored"));
        } finally {
            gate.countDown();
        }
    }

}
