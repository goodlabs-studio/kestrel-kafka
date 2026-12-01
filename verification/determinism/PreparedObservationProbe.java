// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource;
import studio.goodlabs.kafka.kestrel.determinism.VirtualWaits;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.outcome.FailureReason;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;

/** Exercises the actual runner, with the repository's scripted backend and controlled clock. */
public final class PreparedObservationProbe {
    private static final Duration BOUND = Duration.ofSeconds(10);
    private static final RuleId FIRST = new RuleId("first"), SECOND = new RuleId("second");
    private static Step.PrepareObservation prepare(RuleId id, int occurrence) {
        return new Step.PrepareObservation(id, RequestSelector.of(KnownKafkaIds.PRODUCE, "t", 0,
                new Occurrence(occurrence, OccurrenceScope.TOPIC_PARTITION)));
    }
    private static ScenarioOutcome run(ScriptedCluster cluster, StepScenarioRunner runner, Step... steps) {
        ProtocolAssertion assertion = new ProtocolAssertion() {
            public String name() { return "trace"; }
            public AssertionResult evaluate(List<ScenarioEvent> trace) { return AssertionResult.pass(name()); }
        };
        var spec = new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7));
        return new ScenarioExecutionService(cluster, runner).run(new Scenario("prepared", spec, Set.of(),
                List.of(steps), List.of(assertion), BOUND)).outcome();
    }
    private static void require(boolean ok, String message) {
        if (!ok) throw new AssertionError(message);
    }
    private static void positive() throws Exception {
        try (var time = new ManualTimeSource()) {
            var cluster = new ScriptedCluster().onTime(time);
            var recorded = new CountDownLatch(1);
            var runner = StepScenarioRunner.withWorkload(endpoints -> {
                cluster.only().request(KnownKafkaIds.PRODUCE, "t", 0);
                cluster.only().request(KnownKafkaIds.PRODUCE, "t", 0);
                recorded.countDown();
                return new WorkloadObservations() {};
            }).withTimeSource(time).withSignals((name, max) -> {
                require(recorded.await(30, TimeUnit.SECONDS), "workload watchdog");
                return true;
            });
            long before = time.nanoTime();
            var outcome = VirtualWaits.get(VirtualWaits.start(() -> run(cluster, runner, prepare(FIRST, 1), prepare(SECOND, 2),
                    new Step.StartWorkload(), new Step.AwaitSignal("recorded"), new Step.AwaitObservation(SECOND), new Step.AwaitObservation(FIRST),
                    new Step.AwaitObservation(SECOND), new Step.AwaitWorkload())));
            require(outcome instanceof ScenarioOutcome.Passed, "retained matches: " + outcome);
            require(time.nanoTime() == before, "clock moved");
            require(cluster.only().operations().equals(List.of("arm:first", "arm:second", "request", "request", "disarm:second", "disarm:first")), "unexpected operations: " + cluster.only().operations());
            var events = cluster.only().recordedEvents();
            require(events.stream().filter(ScenarioEvent.RuleMatched.class::isInstance).map(ScenarioEvent.RuleMatched.class::cast)
                    .map(ScenarioEvent.RuleMatched::ruleId).toList().equals(List.of(FIRST, SECOND)), "incorrect matches: " + events);
            require(events.stream().noneMatch(ScenarioEvent.FaultApplied.class::isInstance), "observations applied a fault");
        }
        System.out.println("PASS past matches remain readable in either order, repeatedly, without rearming or advancing time");
    }
    private static void missing() throws Exception {
        try (var time = new ManualTimeSource()) {
            var cluster = new ScriptedCluster().onTime(time);
            var recorded = new CountDownLatch(1);
            var runner = StepScenarioRunner.withWorkload(endpoints -> {
                cluster.only().request(KnownKafkaIds.PRODUCE, "t", 0);
                recorded.countDown();
                return new WorkloadObservations() {};
            }).withTimeSource(time);
            var outcome = VirtualWaits.endingExactlyAt(time, BOUND, () -> require(recorded.await(30, TimeUnit.SECONDS), "workload watchdog"),
                    () -> run(cluster, runner, prepare(FIRST, 2), new Step.StartWorkload(), new Step.AwaitObservation(FIRST), new Step.AwaitWorkload()));
            require(outcome instanceof ScenarioOutcome.Failed f && f.reason() == FailureReason.DEADLINE_EXCEEDED
                    && f.detail().contains("AwaitObservation"), "missing match did not fail at its deadline: " + outcome);
            require(cluster.only().operations().contains("disarm:first"), "unrestored observation");
        }
        System.out.println("PASS missing match waits to exact deadline and restores rule");
    }
    private static void noCursor() {
        try (var time = new ManualTimeSource()) {
            var cluster = new ScriptedCluster().onTime(time);
            cluster.noCursor = true;
            var runner = StepScenarioRunner.withWorkload(endpoints -> { throw new AssertionError("workload started before preparation succeeded"); }).withTimeSource(time);
            var outcome = run(cluster, runner, prepare(FIRST, 1), new Step.StartWorkload(), new Step.AwaitObservation(FIRST), new Step.AwaitWorkload());
            require(outcome instanceof ScenarioOutcome.InfrastructureError e && e.detail().contains("without a replay cursor"), "missing cursor: " + outcome);
            require(cluster.only().operations().equals(List.of("arm:first", "disarm:first")), "unexpected operations: " + cluster.only().operations());
        }
        System.out.println("PASS absent acknowledgement cursor prevents activation and restores rule");
    }
    public static void main(String[] args) throws Exception {
        positive();
        missing();
        noCursor();
    }
}
