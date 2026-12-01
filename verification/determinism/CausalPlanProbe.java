// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource;
import studio.goodlabs.kafka.kestrel.determinism.VirtualWaits;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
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
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioResult;
import studio.goodlabs.kafka.kestrel.domain.outcome.StepStatus;
import studio.goodlabs.kafka.kestrel.domain.scenario.Condition;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.scenario.Steps;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/** Runs the actual domain/application engine against its existing scripted backend, without external dependencies. */
public final class CausalPlanProbe {
    private static final TopicPartition T = new TopicPartition("t", 0);
    private static final StateQuery.PartitionOffsets QUERY = new StateQuery.PartitionOffsets(Set.of(T));
    private static final ClusterSpecification SPEC = new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7));
    private static final Step.Barrier READY = new Step.Barrier("ready");
    private static final FaultRule HOLD = new FaultRule(new RuleId("h"),
            RequestSelector.of(KnownKafkaIds.PRODUCE, "t", 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
            RequestPhase.BEFORE_APPLY, new RuleAction.HoldRequest());
    private static int failures;

    private static Step.Witness witness(String name) {
        return new Step.Witness(name, StateRequest.unordered(QUERY), Step.WitnessTiming.WHEN_REACHED);
    }

    private static Step.Branch branch(String name, Step... steps) { return new Step.Branch(name, List.of(steps)); }
    private static Step.Parallel parallel(Step.Branch... branches) {
        return new Step.Parallel("p", List.of(branches), Step.JoinPolicy.WAIT_ALL);
    }
    private static Step.Repeat twice(Step step) { return new Step.Repeat("r", 2, List.of(step), Optional.empty()); }

    private static ScriptedCluster backend() {
        var capabilities = new HashSet<>(ScriptedCluster.WITH_HOLDS);
        capabilities.add(CoreCapabilities.STATE_INSPECTION);
        capabilities.add(QUERY.capability());
        var cluster = new ScriptedCluster(capabilities);
        cluster.stampArmings = true;
        cluster.stateScript = request -> StateSnapshot.unordered(QUERY,
                new StateValue.PartitionOffsetsValue(Map.of(T, new StateValue.PartitionOffset(0, 5, OptionalLong.empty()))), "probe");
        return cluster;
    }

    private static ScenarioResult run(ScriptedCluster cluster, StepScenarioRunner runner, Step... steps) {
        ProtocolAssertion assertion = new ProtocolAssertion() {
            public String name() { return "trace"; }
            public AssertionResult evaluate(List<ScenarioEvent> trace) { return AssertionResult.pass(name()); }
        };
        Scenario scenario = new Scenario("causal", SPEC, Set.of(), List.of(steps), List.of(assertion), Duration.ofSeconds(10));
        return new ScenarioExecutionService(cluster, runner).run(scenario);
    }

    private static void check(String name, boolean ok) {
        System.out.println((ok ? "PASS " : "FAIL ") + name);
        if (!ok) failures++;
    }

    public static void main(String[] args) throws Exception {
        var cluster = backend();
        var read = new Step.Conditional("read", new Condition.PartitionEndAtLeast("w", T, 5), List.of(witness("confirmed")), List.of());
        var result = run(cluster, StepScenarioRunner.withoutWorkload(),
                parallel(branch("reader", READY, read), branch("writer", witness("w"), READY)));
        check("barrier-ordered witness in later-declared branch", result.outcome() instanceof ScenarioOutcome.Passed
                && result.steps().stream().anyMatch(s -> s.path().equals("1.reader.2.then.1") && s.status() == StepStatus.COMPLETED));
        check("unordered witness rejected", Steps.problem(List.of(parallel(branch("reader", read), branch("writer", witness("w"))))).isPresent());
        var holdCluster = backend();
        var workload = StepScenarioRunner.withWorkload(endpoints -> {
            holdCluster.only().request(KnownKafkaIds.PRODUCE, "t", 0);
            return new WorkloadObservations() {};
        });
        result = run(holdCluster, workload, parallel(branch("release", READY, new Step.StartWorkload(), new Step.ReleaseHold(HOLD.id())),
                branch("arm", new Step.Inject(HOLD), READY)), new Step.AwaitWorkload());
        check("barrier-ordered hold release in earlier-declared branch", result.outcome() instanceof ScenarioOutcome.Passed
                && holdCluster.only().holdOutcomes().size() == 1 && holdCluster.only().holdOutcomes().get(0).state() == HoldState.RELEASED);
        var maybe = new Step.Conditional("maybe", new Condition.WitnessAnswered("initial"), List.of(new Step.Inject(HOLD)), List.of());
        check("conditional arming does not establish a definite hold", Steps.problem(List.of(witness("initial"),
                parallel(branch("release", READY, new Step.ReleaseHold(HOLD.id())), branch("arm", maybe, READY)))).isPresent());
        var inner = parallel(branch("a", new Step.Barrier("ready")), branch("b", new Step.Barrier("ready")));
        result = run(backend(), StepScenarioRunner.withoutWorkload(), parallel(branch("a", inner, READY), branch("b", READY)));
        check("nested scopes have independent barriers", result.outcome() instanceof ScenarioOutcome.Passed);
        result = run(backend(), StepScenarioRunner.withoutWorkload(), twice(twice(witness("w"))));
        check("nested repetition witness identity", result.evidence().map(e -> e.witnesses().stream().map(w -> w.name()).collect(java.util.stream.Collectors.toSet())
                .equals(Set.of("w", "w#1#1", "w#1#2", "w#2#1", "w#2#2"))).orElse(false));
        result = run(backend(), StepScenarioRunner.withoutWorkload(), twice(parallel(branch("a", witness("w"), READY), branch("b", READY))));
        check("parallel scope retains iteration identity", result.evidence().map(e -> e.witnesses().stream().map(w -> w.name()).collect(java.util.stream.Collectors.toSet())
                .equals(Set.of("w", "w#1", "w#2"))).orElse(false));
        check("reserved witness separator", Steps.problem(List.of(witness("w#1"))).isPresent());
        // A signal is permitted before activation. State reads after explicit completion must see the report boundary.
        var lifecycleCluster = backend();
        var permit = new AtomicBoolean();
        var finished = new AtomicBoolean();
        var postRead = new AtomicBoolean();
        var script = lifecycleCluster.stateScript;
        lifecycleCluster.stateScript = request -> {
            if (!finished.get()) throw new AssertionError("post-completion witness preceded workload return");
            postRead.set(true);
            return script.apply(request);
        };
        var lifecycleRunner = StepScenarioRunner.withWorkload(endpoints -> {
            if (!permit.get()) throw new AssertionError("traffic preceded permission");
            finished.set(true);
            return new WorkloadObservations() {};
        }).withSignals((name, max) -> { permit.set(true); return true; });
        result = run(lifecycleCluster, lifecycleRunner, new Step.AwaitSignal("permit"), new Step.StartWorkload(),
                new Step.AwaitWorkload(), witness("post"));
        check("explicit activation follows permission and completion precedes state read", result.outcome() instanceof ScenarioOutcome.Passed
                && postRead.get() && result.steps().stream().allMatch(step -> step.status() == StepStatus.COMPLETED));
        var invalidCluster = backend();
        result = run(invalidCluster, StepScenarioRunner.withWorkload(endpoints -> { throw new AssertionError("invalid run launched traffic"); }));
        check("supplied driver without explicit lifecycle refused before provisioning", result.outcome() instanceof ScenarioOutcome.Invalid
                && invalidCluster.sessions.isEmpty());
        try (var time = new ManualTimeSource()) {
            var pending = backend().onTime(time);
            var entered = new CountDownLatch(1);
            var never = new CountDownLatch(1);
            var runner = StepScenarioRunner.withWorkload(endpoints -> {
                entered.countDown();
                never.await();
                return new WorkloadObservations() {};
            }).withTimeSource(time);
            var deadline = VirtualWaits.endingExactlyAt(time, Duration.ofSeconds(10), () -> {
                if (!entered.await(30, TimeUnit.SECONDS)) throw new AssertionError("driver never started");
            }, () -> run(pending, runner, new Step.StartWorkload(), new Step.AwaitWorkload()));
            check("explicit completion waits to exact deadline", deadline.outcome() instanceof ScenarioOutcome.Failed f
                    && f.reason() == studio.goodlabs.kafka.kestrel.domain.outcome.FailureReason.DEADLINE_EXCEEDED);
        }
        if (failures != 0) throw new AssertionError(failures + " causal plan probes failed");
    }
}
