// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import studio.goodlabs.kafka.kestrel.determinism.VirtualWaits;
import studio.goodlabs.kafka.kestrel.application.port.in.StepProgress;
import studio.goodlabs.kafka.kestrel.application.port.out.ExternalSignals;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.outcome.FailureReason;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioResult;
import studio.goodlabs.kafka.kestrel.domain.outcome.StepResult;
import studio.goodlabs.kafka.kestrel.domain.outcome.StepStatus;
import studio.goodlabs.kafka.kestrel.domain.scenario.Condition;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * Scenario composition in the step engine (D8-05 to D8-17, S9): parallel branches with a join policy and barriers,
 * conditions over witnesses, bounded repetition, external barriers, and a result for every step. Each test is a
 * Given/When/Then of the baseline's D8 families (B02, B04, B05, B06, B07, B11, B12, B16).
 */
// A watchdog only: on time that never moves by itself a broken wait would otherwise hang the build.
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class CompositionRunnerTest {

    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("t", 1), new TopicSpec("u", 1)), KafkaTarget.of(3, 7));
    private static final TopicPartition T = new TopicPartition("t", 0);

    private static final Set<CapabilityId> WITH_STATE;

    static {
        Set<CapabilityId> all = new HashSet<>(ScriptedCluster.EVERYTHING);
        all.add(CoreCapabilities.STATE_INSPECTION);
        all.add(new StateQuery.PartitionOffsets(Set.of(T)).capability());
        WITH_STATE = Set.copyOf(all);
    }

    /** Every deadline, wait and backend latency of the run is on this time: it moves only when a test advances it. */
    private final studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource time =
            new studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource();
    private final ScriptedCluster cluster = new ScriptedCluster(WITH_STATE).onTime(time);
    private final StepProgress progress = StepProgress.create();

    // --- building blocks ---

    private static Step.Witness offsets(String name, String topic) {
        return new Step.Witness(name, StateRequest.unordered(new StateQuery.PartitionOffsets(Set.of(new TopicPartition(topic, 0)))),
                Step.WitnessTiming.WHEN_REACHED);
    }

    private static StateSnapshot endsAt(String topic, long highWatermark) {
        TopicPartition tp = new TopicPartition(topic, 0);
        return StateSnapshot.unordered(new StateQuery.PartitionOffsets(Set.of(tp)),
                new StateValue.PartitionOffsetsValue(Map.of(tp, new StateValue.PartitionOffset(0, highWatermark, OptionalLong.empty()))),
                "scripted cluster");
    }

    private static Step.Branch branch(String name, Step... steps) {
        return new Step.Branch(name, List.of(steps));
    }

    private static Step.Parallel parallel(Step.JoinPolicy policy, Step.Branch... branches) {
        return new Step.Parallel("p", List.of(branches), policy);
    }

    private static Assertion holds() {
        return new ProtocolAssertion() {
            @Override
            public String name() {
                return "holds";
            }

            @Override
            public Set<CapabilityRequirement> requires() {
                return Set.of(new CapabilityRequirement(CoreCapabilities.OBSERVATION));
            }

            @Override
            public AssertionResult evaluate(List<ScenarioEvent> trace) {
                return AssertionResult.pass("holds");
            }
        };
    }

    private static Scenario scenario(Duration deadline, Step... steps) {
        return new Scenario("composition", SPEC, Set.of(), List.of(steps), List.of(holds()), deadline);
    }

    private static Scenario scenario(Step... steps) {
        return scenario(Duration.ofSeconds(20), steps);
    }

    private ScenarioResult run(Scenario scenario, StepScenarioRunner runner) {
        return new ScenarioExecutionService(cluster, runner.withTimeSource(time)).run(scenario, progress);
    }

    private static RequestSelector produce(int nth) {
        return RequestSelector.of(KnownKafkaIds.PRODUCE, "t", 0, new Occurrence(nth, OccurrenceScope.TOPIC_PARTITION));
    }

    private static StepStatus statusOf(ScenarioResult result, String path) {
        return result.steps().stream().filter(step -> step.path().equals(path)).map(StepResult::status).findFirst()
                .orElseThrow(() -> new AssertionError("no result for step " + path + " in " + result.steps()));
    }

    private WorkloadDriver produces(int n) {
        return endpoints -> {
            for (int i = 0; i < n; i++) {
                cluster.only().request(KnownKafkaIds.PRODUCE, "t", 0);
            }
            return new WorkloadObservations() {};
        };
    }

    // --- D8.B02: parallel branches, both complete ---

    @Test
    void parallelBranchesBothRunAndEveryStepHasItsOwnResult() {
        cluster.stateScript = request -> endsAt("t", 1);

        ScenarioResult result = run(scenario(
                        parallel(Step.JoinPolicy.WAIT_ALL, branch("a", offsets("wa", "t")), branch("b", offsets("wb", "t"))),
                        offsets("after", "t")),
                StepScenarioRunner.withoutWorkload());

        assertThat(result.outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(statusOf(result, "1")).isEqualTo(StepStatus.COMPLETED);
        assertThat(statusOf(result, "1.a.1")).isEqualTo(StepStatus.COMPLETED);
        assertThat(statusOf(result, "1.b.1")).isEqualTo(StepStatus.COMPLETED);
        assertThat(statusOf(result, "2")).isEqualTo(StepStatus.COMPLETED);
        assertThat(result.steps()).extracting(StepResult::kind).contains("parallel", "witness");
    }

    // --- D8.B04: a barrier makes one branch wait for the other ---

    @Test
    void aBarrierHoldsEveryBranchUntilAllHaveArrived() throws Exception {
        List<String> order = Collections.synchronizedList(new ArrayList<>());
        cluster.stateScript = request -> {
            order.add(((StateQuery.PartitionOffsets) request.query()).partitions().iterator().next().topic());
            return endsAt(((StateQuery.PartitionOffsets) request.query()).partitions().iterator().next().topic(), 1);
        };
        // Branch b is ready at once; branch a is slow, and only after a's witness may b take its own.
        Step slow = new Step.Mutate(new ClusterMutation.MoveLeader(T, new BrokerId(0)));
        cluster.mutationMillis = 150;

        long start = time.nanoTime();
        java.util.concurrent.Future<ScenarioResult> running = VirtualWaits.start(() -> run(scenario(
                        parallel(Step.JoinPolicy.WAIT_ALL,
                                branch("a", slow, offsets("first", "t"), new Step.Barrier("go")),
                                branch("b", new Step.Barrier("go"), offsets("second", "u")))),
                StepScenarioRunner.withoutWorkload()));
        // a is inside its slow step for exactly the backend's 150 ms, and b is held at the barrier until a has arrived.
        VirtualWaits.blockedUntil(time, start + Duration.ofMillis(150).toNanos(), running, "the slow step of branch a");
        time.advance(Duration.ofMillis(150));
        ScenarioResult result = VirtualWaits.get(running);

        assertThat(result.outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(order).as("b took its witness only after a had taken its own").containsExactly("t", "u");
        assertThat(statusOf(result, "1.b.1")).isEqualTo(StepStatus.COMPLETED);
    }

    /**
     * A branch held at a barrier waits for exactly the scenario's deadline, no sooner and no later: its wait is registered at that
     * deadline (the partner is still inside a slow step, so nothing else ends the wait), and the clock reaching it fails the scenario
     * as exceeded naming the barrier.
     */
    @Test
    void aBranchHeldAtABarrierWaitsForExactlyTheScenarioDeadline() throws Exception {
        cluster.stateScript = request -> endsAt(((StateQuery.PartitionOffsets) request.query()).partitions().iterator().next().topic(), 1);
        cluster.mutationMillis = 500; // branch a is still inside its step when the 400 ms deadline passes

        long start = time.nanoTime();
        java.util.concurrent.Future<ScenarioResult> running = VirtualWaits.start(() -> run(scenario(Duration.ofMillis(400),
                        parallel(Step.JoinPolicy.WAIT_ALL,
                                branch("a", new Step.Mutate(new ClusterMutation.MoveLeader(T, new BrokerId(0))), new Step.Barrier("go")),
                                branch("b", new Step.Barrier("go")))),
                StepScenarioRunner.withoutWorkload()));
        VirtualWaits.blockedUntil(time, start + Duration.ofMillis(400).toNanos(), running, "branch b, held at the barrier");
        // Both waits exist before the clock moves: branch a's step must be registered at its own deadline too, or an advance that came
        // first would be measured from a clock it had already passed. Neither registration depends on the other.
        VirtualWaits.blockedUntil(time, start + Duration.ofMillis(500).toNanos(), running, "branch a, inside its slow step");
        // One advance carries the clock through the barrier's deadline (400 ms) and on to the end of branch a's step (500 ms), each at
        // its own logical time and in order; what the held branch does between them is not assumed.
        time.advance(Duration.ofMillis(500));
        ScenarioResult result = VirtualWaits.get(running);

        assertThat(result.outcome()).isInstanceOfSatisfying(ScenarioOutcome.Failed.class,
                failed -> assertThat(failed.reason()).isEqualTo(FailureReason.DEADLINE_EXCEEDED));
        assertThat(statusOf(result, "1.b.1")).as("the held branch did not pass its barrier").isNotEqualTo(StepStatus.COMPLETED);
    }

    // --- D8.B12: the first failure cancels what is still running under fail-fast ---

    private Step.Branch failingBranch() {
        // The witness is unavailable, so the condition cannot be decided: the backend could not say.
        return branch("a", offsets("w", "t"),
                new Step.Conditional("decide", new Condition.WitnessAnswered("w"), List.of(), List.of()));
    }

    @Test
    void failFastIsRefusedBeforeProvisioning() {
        ScenarioResult result = run(scenario(
                        parallel(Step.JoinPolicy.FAIL_FAST, failingBranch(), branch("b", offsets("other", "u")))),
                StepScenarioRunner.withoutWorkload());
        assertThat(result.outcome()).isInstanceOfSatisfying(ScenarioOutcome.Invalid.class,
                invalid -> assertThat(invalid.detail()).contains("FAIL_FAST"));
    }

    @Test
    void underWaitAllTheSiblingRunsToItsEndAndTheFailureIsStillReported() {
        cluster.stateScript = request -> new StateSnapshot(request.query(), new StateAnswer.Unavailable("moving"), OptionalLong.empty(),
                ConsistencyGuarantee.UNORDERED, "scripted cluster");
        ScenarioResult result = run(scenario(
                        parallel(Step.JoinPolicy.WAIT_ALL, failingBranch(), branch("b", offsets("other", "u")))),
                StepScenarioRunner.withoutWorkload());
        assertThat(result.outcome()).isInstanceOf(ScenarioOutcome.InfrastructureError.class);
        assertThat(statusOf(result, "1.b.1")).isEqualTo(StepStatus.COMPLETED);
    }

    @Test
    void theFirstDeclaredOfEqualFailuresIsReportedRegardlessOfCompletionOrder() {
        cluster.stateScript = request -> new StateSnapshot(request.query(), new StateAnswer.Unavailable("moving"), OptionalLong.empty(),
                ConsistencyGuarantee.UNORDERED, "scripted cluster");
        ScenarioResult result = run(scenario(parallel(Step.JoinPolicy.WAIT_ALL, failingBranch(), failingBranch2("b"))),
                StepScenarioRunner.withoutWorkload());
        assertThat(result.outcome()).isInstanceOfSatisfying(ScenarioOutcome.InfrastructureError.class,
                error -> assertThat(error.detail()).contains("witness w "));
    }

    private static Step.Branch failingBranch2(String name) {
        return branch(name, offsets("w2", "t"), new Step.Conditional("decide2", new Condition.WitnessAnswered("w2"), List.of(), List.of()));
    }

    // --- cancellation reaches every branch ---

    @Test
    void cancellingARunCancelsEveryBranchAndJoinsThemBeforeItEnds() throws Exception {
        AtomicReference<ScenarioResult> result = new AtomicReference<>();
        Scenario scenario = scenario(new Step.AwaitSignal("start"), parallel(Step.JoinPolicy.WAIT_ALL,
                branch("a", new Step.AwaitSignal("a")), branch("b", new Step.AwaitSignal("b"))));
        CountDownLatch entered = new CountDownLatch(2);
        CountDownLatch never = new CountDownLatch(1);
        ExternalSignals signals = (name, max) -> {
            if (name.equals("start")) return true;
            entered.countDown();
            never.await();
            return false;
        };
        Thread runner = new Thread(() -> result.set(run(scenario, StepScenarioRunner.withoutWorkload().withSignals(signals))));
        runner.start();
        assertThat(entered.await(15, TimeUnit.SECONDS)).as("both branches reached their waits").isTrue();

        runner.interrupt();
        runner.join(15_000);

        assertThat(runner.isAlive()).isFalse();
        assertThat(result.get().outcome()).isInstanceOf(ScenarioOutcome.Cancelled.class);
        assertThat(statusOf(result.get(), "2.a.1")).isEqualTo(StepStatus.CANCELLED);
        assertThat(statusOf(result.get(), "2.b.1")).isEqualTo(StepStatus.CANCELLED);
        assertThat(cluster.only().armedRules()).as("no rules remain armed").isEmpty();
        assertThat(branchThreads()).as("no branch thread outlives the run").isZero();
    }

    /** The branch threads still alive, after each has been given the chance to end (joined, not polled for). */
    private static long branchThreads() throws InterruptedException {
        List<Thread> branches = Thread.getAllStackTraces().keySet().stream()
                .filter(t -> t.getName().startsWith("kestrel-branch")).toList();
        for (Thread branch : branches) {
            branch.join(TimeUnit.SECONDS.toMillis(5)); // a watchdog on the join, which returns the moment the thread ends
        }
        return branches.stream().filter(Thread::isAlive).count();
    }

    // --- D8.B05: a conditional by evidence ---

    @Test
    void aConditionalTakesTheArmItsWitnessDecidesAndSkipsTheOther() {
        cluster.stateScript = request -> endsAt("t", 5);
        Step lead = new Step.Mutate(new ClusterMutation.MoveLeader(T, new BrokerId(0)));
        Step other = new Step.Mutate(new ClusterMutation.MoveLeader(T, new BrokerId(1)));

        ScenarioResult result = run(scenario(
                        offsets("w", "t"),
                        new Step.Conditional("by-offset", new Condition.PartitionEndAtLeast("w", T, 5), List.of(lead), List.of(other))),
                StepScenarioRunner.withoutWorkload());

        assertThat(result.outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(cluster.only().operations().stream().filter(op -> op.startsWith("mutate")).count()).isEqualTo(1);
        assertThat(statusOf(result, "2")).isEqualTo(StepStatus.COMPLETED);
        assertThat(statusOf(result, "2.then.1")).isEqualTo(StepStatus.COMPLETED);
        assertThat(statusOf(result, "2.else.1")).isEqualTo(StepStatus.SKIPPED);
    }

    @Test
    void aConditionalThatCannotBeDecidedNeverSelectsAnArm() {
        cluster.stateScript = request -> new StateSnapshot(request.query(), new StateAnswer.Unsupported("not here"), OptionalLong.empty(),
                ConsistencyGuarantee.UNORDERED, "scripted cluster");

        ScenarioResult result = run(scenario(
                        offsets("w", "t"),
                        new Step.Conditional("by-offset", new Condition.PartitionEndAtLeast("w", T, 5), List.of(offsets("x", "t")), List.of())),
                StepScenarioRunner.withoutWorkload());

        assertThat(result.outcome()).isInstanceOfSatisfying(ScenarioOutcome.Invalid.class,
                invalid -> assertThat(invalid.detail()).contains("by-offset").contains("unsupported"));
        assertThat(statusOf(result, "2")).isEqualTo(StepStatus.FAILED);
    }

    @Test
    void barrierMakesAWitnessAvailableEvenWhenItsProducerBranchIsDeclaredSecond() {
        cluster.stateScript = request -> endsAt("t", 5);
        Step.Barrier ready = new Step.Barrier("ready");
        ScenarioResult result = run(scenario(parallel(Step.JoinPolicy.WAIT_ALL,
                branch("reader", ready, new Step.Conditional("read", new Condition.PartitionEndAtLeast("w", T, 5),
                        List.of(offsets("confirmed", "t")), List.of())),
                branch("writer", offsets("w", "t"), ready))), StepScenarioRunner.withoutWorkload());
        assertThat(result.outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(statusOf(result, "1.reader.2.then.1")).isEqualTo(StepStatus.COMPLETED);
    }

    @Test
    void nestedRepetitionsAndParallelScopesRetainEveryWitnessIdentity() {
        cluster.stateScript = request -> endsAt("t", 5);
        Step.Barrier ready = new Step.Barrier("ready");
        Step.Parallel p = parallel(Step.JoinPolicy.WAIT_ALL,
                branch("a", offsets("w", "t"), ready), branch("b", ready));
        ScenarioResult result = run(scenario(new Step.Repeat("outer", 2, List.of(
                new Step.Repeat("inner", 2, List.of(p), Optional.empty())), Optional.empty())),
                StepScenarioRunner.withoutWorkload());
        assertThat(result.outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(result.evidence().orElseThrow().witnesses()).extracting(w -> w.name())
                .containsExactlyInAnyOrder("w", "w#1#1", "w#1#2", "w#2#1", "w#2#2");
    }

    // --- D8.B06 / B07: bounded repetition ---

    @Test
    void aRepetitionStopsAtTheFirstIterationItsConditionHoldsAndKeepsEveryWitness() {
        long[] calls = {0};
        cluster.stateScript = request -> endsAt("t", ++calls[0]);

        ScenarioResult result = run(scenario(
                        new Step.Repeat("catch-up", 10, List.of(offsets("w", "t")), Optional.of(new Condition.PartitionEndAtLeast("w", T, 3)))),
                StepScenarioRunner.withoutWorkload());

        assertThat(result.outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(calls[0]).as("stopped after the third iteration").isEqualTo(3);
        assertThat(statusOf(result, "1")).isEqualTo(StepStatus.COMPLETED);
        assertThat(result.steps()).extracting(StepResult::path).contains("1.i1.1", "1.i2.1", "1.i3.1").doesNotContain("1.i4.1");
    }

    @Test
    void aRepetitionThatUsesEveryIterationWithoutItsConditionHoldingIsAFailureNotAPass() {
        cluster.stateScript = request -> endsAt("t", 1);

        ScenarioResult result = run(scenario(
                        new Step.Repeat("catch-up", 2, List.of(offsets("w", "t")), Optional.of(new Condition.PartitionEndAtLeast("w", T, 9)))),
                StepScenarioRunner.withoutWorkload());

        assertThat(result.outcome()).isInstanceOfSatisfying(ScenarioOutcome.Failed.class, failed -> {
            assertThat(failed.reason()).isEqualTo(FailureReason.RETRIES_EXHAUSTED);
            assertThat(failed.detail()).contains("catch-up").contains("2");
        });
        assertThat(statusOf(result, "1")).isEqualTo(StepStatus.FAILED);
    }

    @Test
    void aRepetitionWithoutACondition_RunsExactlyItsBound() {
        long[] calls = {0};
        cluster.stateScript = request -> endsAt("t", ++calls[0]);

        ScenarioResult result = run(scenario(new Step.Repeat("thrice", 3, List.of(offsets("w", "t")), Optional.empty())),
                StepScenarioRunner.withoutWorkload());

        assertThat(result.outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(calls[0]).isEqualTo(3);
    }

    // --- D8.B11: a failed step stops what follows, and the result says what never ran ---

    @Test
    void whenAStepFailsTheStepsAfterItNeverRunAndAreReportedNotReached() {
        cluster.stateScript = request -> new StateSnapshot(request.query(), new StateAnswer.Unavailable("moving"), OptionalLong.empty(),
                ConsistencyGuarantee.UNORDERED, "scripted cluster");

        ScenarioResult result = run(scenario(
                        offsets("w", "t"),
                        new Step.Conditional("decide", new Condition.WitnessAnswered("w"), List.of(), List.of()),
                        offsets("never", "t")),
                StepScenarioRunner.withoutWorkload());

        assertThat(result.outcome()).isInstanceOf(ScenarioOutcome.InfrastructureError.class);
        assertThat(statusOf(result, "1")).isEqualTo(StepStatus.COMPLETED);
        assertThat(statusOf(result, "2")).isEqualTo(StepStatus.FAILED);
        assertThat(statusOf(result, "3")).isEqualTo(StepStatus.NOT_REACHED);
    }

    // --- D8.B04, D9-19: an external barrier ---

    @Test
    void anExternalBarrierWaitsForTheSignalAndAScenarioWithoutASourceOfSignalsIsInvalid() throws Exception {
        Scenario scenario = scenario(new Step.AwaitSignal("ready"));
        ScenarioResult unsourced = run(scenario, StepScenarioRunner.withoutWorkload());
        assertThat(unsourced.outcome()).isInstanceOfSatisfying(ScenarioOutcome.Invalid.class,
                invalid -> assertThat(invalid.detail()).contains("ready").contains("signal"));
        assertThat(cluster.sessions).as("refused before any backend was asked").isEmpty();

        Object monitor = new Object();
        boolean[] given = new boolean[1];
        // A source of signals that honours the bound it is given, measured on the run's time.
        ExternalSignals signals = (name, max) -> {
            assertThat(name).isEqualTo("ready");
            synchronized (monitor) {
                long limit = time.nanoTime() + max.toNanos();
                while (!given[0]) {
                    long left = limit - time.nanoTime();
                    if (left <= 0) {
                        return false;
                    }
                    time.waitUntil(monitor, limit);
                }
                return true;
            }
        };
        long start = time.nanoTime();
        java.util.concurrent.Future<ScenarioResult> running =
                VirtualWaits.start(() -> run(scenario, StepScenarioRunner.withoutWorkload().withSignals(signals)));
        // The run asks the source for its first slice of the wait (200 ms at most) and is not done: it waits for the signal.
        VirtualWaits.blockedUntil(time, start + Duration.ofMillis(200).toNanos(), running, "the source of signals");
        synchronized (monitor) {
            given[0] = true;
            monitor.notifyAll();
        }

        assertThat(VirtualWaits.get(running).outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
    }

    @Test
    void aSignalThatNeverComesIsADeadlineFailureNeverAPass() throws Exception {
        Object monitor = new Object();
        // A source that never gives the signal, and answers "not yet" when the bound it is given has passed on the run's time.
        ExternalSignals never = (name, max) -> {
            synchronized (monitor) {
                long limit = time.nanoTime() + max.toNanos();
                long left;
                while ((left = limit - time.nanoTime()) > 0) {
                    time.waitUntil(monitor, limit);
                }
            }
            return false;
        };

        // The deadline is the one slice the run asks the source for (200 ms at most), so the slice and the deadline end together
        // and nothing is waited for again once the time has been advanced.
        long start = time.nanoTime();
        java.util.concurrent.Future<ScenarioResult> running = VirtualWaits.start(() -> run(
                scenario(Duration.ofMillis(200), new Step.AwaitSignal("ready")), StepScenarioRunner.withoutWorkload().withSignals(never)));
        VirtualWaits.blockedUntil(time, start + Duration.ofMillis(200).toNanos(), running, "the source of signals");
        time.advance(Duration.ofMillis(200));
        ScenarioResult result = VirtualWaits.get(running);

        assertThat(result.outcome()).isInstanceOfSatisfying(ScenarioOutcome.Failed.class,
                failed -> assertThat(failed.reason()).isEqualTo(FailureReason.DEADLINE_EXCEEDED));
        assertThat(statusOf(result, "1")).isEqualTo(StepStatus.FAILED);
    }

    // --- D8-02: composition that cannot mean one thing is refused before anything is touched ---

    @Test
    void aCompositionThatBreaksTheRulesIsInvalidBeforeAnyBackendIsAsked() {
        ScenarioResult result = run(scenario(new Step.Barrier("alone")), StepScenarioRunner.withoutWorkload());

        assertThat(result.outcome()).isInstanceOfSatisfying(ScenarioOutcome.Invalid.class,
                invalid -> assertThat(invalid.detail()).contains("barrier alone"));
        assertThat(cluster.sessions).isEmpty();
        assertThat(result.steps()).as("nothing ran, so nothing has a result").isEmpty();
    }

    // --- D8-16 / D8-17: the result is composed deterministically and keeps the evidence ---

    @Test
    void theResultOfAFailedAssertionKeepsEveryStepResultAndTheAssertionEvidence() {
        cluster.stateScript = request -> endsAt("t", 1);
        Assertion fails = new ProtocolAssertion() {
            @Override
            public String name() {
                return "decisive";
            }

            @Override
            public Set<CapabilityRequirement> requires() {
                return Set.of(new CapabilityRequirement(CoreCapabilities.OBSERVATION));
            }

            @Override
            public AssertionResult evaluate(List<ScenarioEvent> trace) {
                return AssertionResult.fail("decisive", "disproved");
            }
        };

        ScenarioResult result = new ScenarioExecutionService(cluster, StepScenarioRunner.withoutWorkload()).run(
                new Scenario("composition", SPEC, Set.of(), List.of(offsets("w", "t")), List.of(fails), Duration.ofSeconds(20)), progress);

        assertThat(result.outcome()).isInstanceOfSatisfying(ScenarioOutcome.Failed.class, failed -> assertThat(failed.assertions()).hasSize(1));
        assertThat(statusOf(result, "1")).as("the step itself completed: it is the assertion that failed").isEqualTo(StepStatus.COMPLETED);
    }

    @SuppressWarnings("unused")
    private static Function<Integer, Integer> unused() {
        return x -> x;
    }
}
