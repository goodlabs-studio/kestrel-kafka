// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource;
import studio.goodlabs.kafka.kestrel.determinism.VirtualWaits;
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
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.scenario.Steps;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;

/** Shared executable BDD cases; used by JUnit and the dependency-free verification harness. */
final class WorkloadCheckpointCases {
    private static final Duration BOUND = Duration.ofSeconds(10);
    private static final Step START = new Step.StartWorkload(), FINISH = new Step.AwaitWorkload();
    private static final Step PAUSE = new Step.AwaitWorkloadCheckpoint("first"), RESUME = new Step.ResumeWorkload("first");
    private static final Step PAUSE2 = new Step.AwaitWorkloadCheckpoint("second"), RESUME2 = new Step.ResumeWorkload("second");
    private static final RuleId ERROR = new RuleId("late-error"), OBSERVE = new RuleId("late-observation");
    private static final KafkaErrorCode CODE = new KafkaErrorCode((short) 10);
    private static final RequestSelector SELECTOR = RequestSelector.of(KnownKafkaIds.PRODUCE, "t", 0,
            new Occurrence(1, OccurrenceScope.TOPIC_PARTITION));
    private static final Step ARM = new Step.Inject(new FaultRule(ERROR, SELECTOR, RequestPhase.BEFORE_APPLY, new RuleAction.ReturnError(CODE)));
    private static final Step PREPARE = new Step.PrepareObservation(OBSERVE, SELECTOR);
    private static final Step OBSERVATION = new Step.AwaitObservation(OBSERVE);

    private static void require(boolean ok, String message) {
        if (!ok) throw new AssertionError(message);
    }

    private static WorkloadObservations report() { return new WorkloadObservations() {}; }

    private static ScenarioOutcome run(ScriptedCluster cluster, StepScenarioRunner runner, Step... steps) {
        ProtocolAssertion assertion = new ProtocolAssertion() {
            @Override public String name() { return "trace"; }
            @Override public AssertionResult evaluate(List<ScenarioEvent> trace) { return AssertionResult.pass(name()); }
        };
        var spec = new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7));
        return new ScenarioExecutionService(cluster, runner).run(new Scenario("checkpoint", spec, Set.of(),
                List.of(steps), List.of(assertion), BOUND)).outcome();
    }

    static void lateArming() throws Exception {
        try (var time = new ManualTimeSource()) {
            var cluster = new ScriptedCluster().onTime(time);
            var runner = StepScenarioRunner.withWorkload((WorkloadDriver.Cooperative) (endpoints, checkpoints) -> {
                require(checkpoints.names().equals(List.of("first", "second")), "wrong selected checkpoint order");
                require(cluster.only().request(KnownKafkaIds.PRODUCE, "t", 0).isEmpty(), "initial request was faulted");
                checkpoints.checkpoint("first");
                require(cluster.only().request(KnownKafkaIds.PRODUCE, "t", 0).equals(Optional.of(CODE)), "late error was not armed before resume");
                checkpoints.checkpoint("second");
                require(cluster.only().request(KnownKafkaIds.PRODUCE, "t", 0).isEmpty(), "one-shot fault was reapplied");
                return report();
            }).withTimeSource(time);
            long before = time.nanoTime();
            var outcome = VirtualWaits.get(VirtualWaits.start(() -> run(cluster, runner, START, PAUSE, ARM, PREPARE,
                    RESUME, OBSERVATION, PAUSE2, RESUME2, FINISH)));
            require(outcome instanceof ScenarioOutcome.Passed, "phase run: " + outcome);
            require(time.nanoTime() == before, "logical clock moved");
            require(cluster.only().operations().equals(List.of("request", "arm:late-error", "arm:late-observation",
                    "request", "request", "disarm:late-observation", "disarm:late-error")), "wrong causal order: " + cluster.only().operations());
            var events = cluster.only().recordedEvents();
            var requests = events.stream().filter(ScenarioEvent.RequestObserved.class::isInstance).map(ScenarioEvent.RequestObserved.class::cast).toList();
            var applied = events.stream().filter(ScenarioEvent.FaultApplied.class::isInstance).map(ScenarioEvent.FaultApplied.class::cast).toList();
            var observed = events.stream().filter(ScenarioEvent.RuleMatched.class::isInstance).map(ScenarioEvent.RuleMatched.class::cast)
                    .filter(match -> match.ruleId().equals(OBSERVE)).toList();
            require(requests.size() == 3 && applied.size() == 1 && observed.size() == 1
                    && applied.get(0).ruleId().equals(ERROR) && applied.get(0).requestId().equals(requests.get(1).requestId())
                    && observed.get(0).requestId().equals(requests.get(1).requestId()), "wrong fault or observation attribution: " + events);
        }
    }

    static void validation() {
        List<List<Step>> invalid = List.of(
                List.of(START, PAUSE, FINISH), List.of(START, RESUME, FINISH),
                List.of(START, PAUSE, RESUME2, FINISH), List.of(START, PAUSE, PAUSE2, RESUME2, RESUME, FINISH),
                List.of(START, PAUSE, RESUME, PAUSE, RESUME, FINISH), List.of(PAUSE, RESUME, START, FINISH),
                List.of(START, PAUSE, FINISH, RESUME), List.of(START, RESUME, PAUSE, FINISH),
                List.of(START, ARM, FINISH), List.of(START, PAUSE, PREPARE, OBSERVATION, RESUME, FINISH),
                List.of(START, new Step.Repeat("repeat", 1, List.of(PAUSE, RESUME), Optional.empty()), FINISH));
        for (List<Step> steps : invalid) require(Steps.problem(steps).isPresent(), "accepted " + steps);
        require(Steps.problem(List.of(START, PAUSE, ARM, PREPARE, RESUME, OBSERVATION, FINISH)).isEmpty(), "valid pause refused");
        var cluster = new ScriptedCluster();
        var result = run(cluster, StepScenarioRunner.withWorkload(endpoints -> { throw new AssertionError("started"); }), START, PAUSE, RESUME, FINISH);
        require(result instanceof ScenarioOutcome.Invalid i && i.detail().contains("cooperative") && cluster.sessions.isEmpty(), "ordinary driver not refused before provisioning: " + result);
    }

    static void prematureCompletion() throws Exception {
        try (var time = new ManualTimeSource()) {
            var cluster = new ScriptedCluster().onTime(time);
            var runner = StepScenarioRunner.withWorkload((WorkloadDriver.Cooperative) (endpoints, checkpoints) -> report()).withTimeSource(time);
            var outcome = VirtualWaits.get(VirtualWaits.start(() -> run(cluster, runner, START, PAUSE, RESUME, FINISH)));
            require(outcome instanceof ScenarioOutcome.InfrastructureError e && e.detail().contains("before all mandatory checkpoints"), "early completion: " + outcome);
        }
    }

    static void wrongArrivalCannotBeHidden() throws Exception {
        try (var time = new ManualTimeSource()) {
            var cluster = new ScriptedCluster().onTime(time);
            var runner = StepScenarioRunner.withWorkload((WorkloadDriver.Cooperative) (endpoints, checkpoints) -> {
                try { checkpoints.checkpoint("second"); } catch (IllegalStateException ignored) { /* caller cannot hide violation */ }
                return report();
            }).withTimeSource(time);
            var outcome = VirtualWaits.get(VirtualWaits.start(() -> run(cluster, runner, START, PAUSE, RESUME, PAUSE2, RESUME2, FINISH)));
            require(outcome instanceof ScenarioOutcome.InfrastructureError e && e.detail().contains("unexpected workload checkpoint second"), "wrong arrival: " + outcome);
        }
    }

    static void missingArrival() throws Exception {
        try (var time = new ManualTimeSource()) {
            var cluster = new ScriptedCluster().onTime(time);
            var started = new CountDownLatch(1);
            var stopped = new AtomicBoolean();
            var runner = StepScenarioRunner.withWorkload((WorkloadDriver.Cooperative) (endpoints, checkpoints) -> {
                started.countDown();
                try { new CountDownLatch(1).await(); } finally { stopped.set(true); }
                throw new AssertionError("unreachable");
            }).withTimeSource(time);
            var outcome = VirtualWaits.endingExactlyAt(time, BOUND,
                    () -> require(started.await(30, TimeUnit.SECONDS), "workload not started"),
                    () -> run(cluster, runner, START, PAUSE, RESUME, FINISH));
            require(outcome instanceof ScenarioOutcome.Failed f && f.reason() == FailureReason.DEADLINE_EXCEEDED
                    && f.detail().contains("workload checkpoint first") && stopped.get(), "missing arrival: " + outcome);
        }
    }

    static void failedInterventionNeverResumes() throws Exception {
        try (var time = new ManualTimeSource()) {
            var cluster = new ScriptedCluster().onTime(time);
            cluster.failArmOf = ERROR.value();
            var resumed = new AtomicBoolean();
            var stopped = new AtomicBoolean();
            var runner = StepScenarioRunner.withWorkload((WorkloadDriver.Cooperative) (endpoints, checkpoints) -> {
                try {
                    checkpoints.checkpoint("first");
                    resumed.set(true);
                    return report();
                } finally { stopped.set(true); }
            }).withTimeSource(time);
            var outcome = VirtualWaits.get(VirtualWaits.start(() -> run(cluster, runner, START, PAUSE, ARM, RESUME, FINISH)));
            require(outcome instanceof ScenarioOutcome.InfrastructureError && !resumed.get() && stopped.get(), "failed intervention released actor: " + outcome);
        }
    }

    static void withdrawalBeforeResume() throws Exception {
        try (var time = new ManualTimeSource()) {
            var cluster = new ScriptedCluster().onTime(time);
            var runner = StepScenarioRunner.withWorkload((WorkloadDriver.Cooperative) (endpoints, checkpoints) -> {
                require(cluster.only().request(KnownKafkaIds.PRODUCE, "t", 0).equals(Optional.of(CODE)), "expected actual fault before withdrawal");
                checkpoints.checkpoint("first");
                require(cluster.only().request(KnownKafkaIds.PRODUCE, "t", 0).isEmpty(), "withdrawn rule still acts");
                return report();
            }).withTimeSource(time);
            var outcome = VirtualWaits.get(VirtualWaits.start(() -> run(cluster, runner, ARM, START, PAUSE, new Step.DisarmFault(ERROR), RESUME, FINISH)));
            require(outcome instanceof ScenarioOutcome.Passed, "withdrawal run: " + outcome);
            require(cluster.only().operations().equals(List.of("arm:late-error", "request", "disarm:late-error", "request")), "withdrawal order: " + cluster.only().operations());
        }
    }

    static void failedWithdrawalNeverResumes() throws Exception {
        try (var time = new ManualTimeSource()) {
            var cluster = new ScriptedCluster().onTime(time);
            cluster.failDisarm = true;
            var resumed = new AtomicBoolean();
            var runner = StepScenarioRunner.withWorkload((WorkloadDriver.Cooperative) (endpoints, checkpoints) -> {
                checkpoints.checkpoint("first");
                resumed.set(true);
                return report();
            }).withTimeSource(time);
            var outcome = VirtualWaits.get(VirtualWaits.start(() -> run(cluster, runner, ARM, START, PAUSE, new Step.DisarmFault(ERROR), RESUME, FINISH)));
            require(outcome instanceof ScenarioOutcome.InfrastructureError && !resumed.get(), "failed withdrawal released actor: " + outcome);
        }
    }

    static void cancellationNeverResumes() throws Exception {
        try (var time = new ManualTimeSource()) {
            var cluster = new ScriptedCluster().onTime(time);
            var resumed = new AtomicBoolean();
            var stopped = new AtomicBoolean();
            var intervening = new CountDownLatch(1);
            var runner = StepScenarioRunner.withWorkload((WorkloadDriver.Cooperative) (endpoints, checkpoints) -> {
                try {
                    checkpoints.checkpoint("first");
                    resumed.set(true);
                    return report();
                } finally { stopped.set(true); }
            }).withTimeSource(time).withSignals((name, max) -> {
                intervening.countDown();
                new CountDownLatch(1).await();
                return false;
            });
            var result = new java.util.concurrent.CompletableFuture<ScenarioOutcome>();
            Thread runThread = new Thread(() -> {
                try { result.complete(run(cluster, runner, START, PAUSE, new Step.AwaitSignal("intervene"), RESUME, FINISH)); }
                catch (Throwable failure) { result.completeExceptionally(failure); }
            });
            runThread.setDaemon(true);
            runThread.start();
            try {
                require(intervening.await(30, TimeUnit.SECONDS), "runner never entered intervention");
                runThread.interrupt();
                var outcome = VirtualWaits.get(result);
                require(outcome instanceof ScenarioOutcome.Cancelled && !resumed.get() && stopped.get(), "cancellation released actor: " + outcome);
            } finally { runThread.interrupt(); }
        }
    }

    public static void main(String[] args) throws Exception {
        validation(); System.out.println("PASS checkpoint validation and pre-provision refusal");
        lateArming(); System.out.println("PASS late fault and observation target only post-resume request");
        prematureCompletion(); System.out.println("PASS premature workload completion fails");
        wrongArrivalCannotBeHidden(); System.out.println("PASS wrong arrival cannot be hidden");
        missingArrival(); System.out.println("PASS missing arrival exact deadline and joined cancellation");
        failedInterventionNeverResumes(); System.out.println("PASS failed intervention never resumes workload");
        cancellationNeverResumes(); System.out.println("PASS cancelled intervention never resumes workload");
    }
}
