// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.HashSet;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import studio.goodlabs.kafka.kestrel.application.port.in.StepProgress;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource;
import studio.goodlabs.kafka.kestrel.domain.outcome.StepStatus;
import studio.goodlabs.kafka.kestrel.domain.outcome.EvidenceSummary;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.FailureReason;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolAssertion;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;
import studio.goodlabs.kafka.kestrel.determinism.VirtualWaits;

/** Shared native and dependency-free acceptance cases. */
public final class SchedulerProgressCases {
    private static void check(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    public static void orderedPublication() {
        StepProgress progress = StepProgress.create();
        progress.declare("a", "test");
        List<StepStatus> second = new ArrayList<>();
        progress.onChange(step -> {
            if (step.status() == StepStatus.RUNNING) progress.end("a", StepStatus.COMPLETED, "");
        });
        progress.onChange(step -> second.add(step.status()));
        progress.start("a");
        check(second.equals(List.of(StepStatus.RUNNING, StepStatus.COMPLETED)), "reentrant publication reordered transitions: " + second);
    }

    public static void terminalFreeze() {
        StepProgress progress = StepProgress.create();
        progress.declare("a", "test");
        progress.start("a");
        progress.finish();
        var frozen = progress.snapshot();
        progress.declare("late", "test");
        progress.start("late");
        progress.end("a", StepStatus.COMPLETED, "late");
        check(progress.snapshot().equals(frozen), "terminal progress changed");
        check(frozen.get(0).status() == StepStatus.CANCELLED, "unfinished step not cancelled");
    }

    public static void sameDeadlineCallbacksBeforeExpiry() throws Exception {
        ManualTimeSource time = new ManualTimeSource();
        long deadline = time.nanoTime() + 100;
        Object monitor = new Object();
        List<String> order = new ArrayList<>();
        CountDownLatch ended = new CountDownLatch(1);
        Thread actor = new Thread(() -> {
            synchronized (monitor) {
                try {
                    time.waitUntil(monitor, deadline);
                    order.add("wait returned");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally { ended.countDown(); }
            }
        });
        actor.setDaemon(true);
        actor.start();
        try {
            time.awaitWaiterWithDeadline(deadline);
            time.schedule(Duration.ofNanos(100), "evidence", () -> {
                synchronized (monitor) { order.add("evidence"); }
                time.schedule(Duration.ZERO, "follow-up", () -> {
                    synchronized (monitor) { order.add("follow-up"); }
                });
            });
            time.advance(Duration.ofNanos(100));
            check(ended.await(5, TimeUnit.SECONDS), "wait did not end");
            check(order.equals(List.of("evidence", "follow-up", "wait returned")), "deadline phase order: " + order);
            time.assertNoOutstandingWork();
        } finally { actor.interrupt(); actor.join(5000); }
    }

    /** A blocked observer does not permit another writer to reorder or a terminal snapshot to change. */
    public static void concurrentPublicationAndFreeze() throws Exception {
        StepProgress progress = StepProgress.create();
        progress.declare("a", "test");
        progress.declare("b", "test");
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        List<String> seen = new ArrayList<>();
        progress.onChange(step -> {
            if (step.path().equals("a") && step.status() == StepStatus.RUNNING) {
                entered.countDown();
                try { check(release.await(10, TimeUnit.SECONDS), "listener watchdog"); }
                catch (InterruptedException e) { throw new AssertionError(e); }
            }
            seen.add(step.path() + ":" + step.status());
        });
        var writer = VirtualWaits.start(() -> { progress.start("a"); return true; });
        try {
            check(entered.await(10, TimeUnit.SECONDS), "notification never started");
            progress.start("b");
            progress.end("b", StepStatus.COMPLETED, "");
            progress.finish();
            check(progress.changesSince(0).stream().map(step -> step.path() + ":" + step.status()).toList()
                    .equals(List.of("a:RUNNING", "b:RUNNING", "b:COMPLETED", "a:CANCELLED")), "journal order");
            progress.recordEvidence(EvidenceSummary.of(true, List.of(), Map.of()));
            check(progress.evidence().isEmpty(), "late evidence changed terminal state");
        } finally { release.countDown(); }
        VirtualWaits.get(writer);
        check(seen.equals(List.of("a:RUNNING", "b:RUNNING", "b:COMPLETED", "a:CANCELLED")), "publication order: " + seen);
    }

    /** Clock reads and task cancellation are defined at the actual commit boundary. */
    public static void rejectedCommitAndCancellation() {
        ManualTimeSource time = new ManualTimeSource();
        long start = time.nanoTime();
        List<String> seen = new ArrayList<>();
        var cancelled = time.schedule(Duration.ofNanos(100), "cancel", () -> seen.add("cancelled"));
        var later = time.schedule(Duration.ofNanos(200), "later", () -> seen.add("later"));
        check(!time.advanceToNextDeadlineIf(() -> true, move -> false), "rejected readiness moved time");
        check(time.nanoTime() == start && seen.isEmpty(), "commit gate bypassed");
        check(cancelled.cancel(), "pending timer not cancelled");
        check(time.advanceToNextDeadlineAsDriver(), "remaining deadline not advanced");
        check(time.nanoTime() == start + 200 && later.isDone() && seen.equals(List.of("later")), "cancelled deadline selected");
        time.assertNoOutstandingWork();
    }

    /** Given an operation completes exactly at the scenario deadline, then it cannot establish a pass. */
    public static void exactScenarioDeadline() throws Exception {
        try (var time = new ManualTimeSource()) {
            var cluster = new ScriptedCluster().onTime(time);
            cluster.mutationMillis = 100;
            ProtocolAssertion assertion = new ProtocolAssertion() {
                @Override public String name() { return "trace"; }
                @Override public AssertionResult evaluate(List<ScenarioEvent> trace) { return AssertionResult.pass(name()); }
            };
            var spec = new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7));
            var scenario = new Scenario("deadline-tie", spec, Set.of(), List.of(new Step.Mutate(
                    new ClusterMutation.MoveLeader(new TopicPartition("t", 0), new BrokerId(0)))), List.of(assertion), Duration.ofMillis(100));
            long deadline = time.nanoTime() + Duration.ofMillis(100).toNanos();
            var result = VirtualWaits.start(() -> new ScenarioExecutionService(cluster,
                    StepScenarioRunner.withoutWorkload().withTimeSource(time)).run(scenario));
            time.awaitWaiterWithDeadline(deadline);
            time.advance(Duration.ofMillis(100));
            var finished = VirtualWaits.get(result);
            check(finished.outcome() instanceof ScenarioOutcome.Failed failed && failed.reason() == FailureReason.DEADLINE_EXCEEDED,
                    "deadline tie did not fail: " + finished.outcome());
            check(finished.steps().get(0).status() == StepStatus.FAILED, "expired step reported completed");
        }
    }

    /** A deferred witness remains RUNNING until its actual backend read, not merely until registration. */
    public static void deferredWitnessProgress() {
        var topic = new TopicPartition("t", 0);
        var query = new StateQuery.PartitionOffsets(Set.of(topic));
        var capabilities = new HashSet<>(ScriptedCluster.WITH_HOLDS);
        capabilities.add(CoreCapabilities.STATE_INSPECTION);
        capabilities.add(query.capability());
        var cluster = new ScriptedCluster(capabilities);
        StepProgress progress = StepProgress.create();
        cluster.stateScript = request -> {
            check(progress.snapshot().get(0).status() == StepStatus.RUNNING, "deferred witness reported completed before state read");
            return StateSnapshot.unordered(query, new StateValue.PartitionOffsetsValue(
                    Map.of(topic, new StateValue.PartitionOffset(0, 5, OptionalLong.empty()))), "probe");
        };
        ProtocolAssertion assertion = new ProtocolAssertion() {
            @Override public String name() { return "trace"; }
            @Override public AssertionResult evaluate(List<ScenarioEvent> trace) { return AssertionResult.pass(name()); }
        };
        var spec = new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7));
        var scenario = new Scenario("deferred-progress", spec, Set.of(), List.of(
                new Step.Witness("w", StateRequest.unordered(query), Step.WitnessTiming.AFTER_WORKLOAD),
                new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(assertion), Duration.ofSeconds(10));
        var result = new ScenarioExecutionService(cluster, StepScenarioRunner.withWorkload(endpoints ->
                new studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations() {})).run(scenario, progress);
        check(result.outcome() instanceof ScenarioOutcome.Passed, "deferred witness run: " + result.outcome());
        check(result.steps().get(0).status() == StepStatus.COMPLETED, "deferred witness never completed");
        check(result.evidence().orElseThrow().witnesses().size() == 1, "deferred witness evidence missing");
    }

    /** Typed cancellation outranks a competing transport failure even if listed later. */
    public static void typedParallelOutcome() {
        var a = new TopicPartition("t", 0);
        var b = new TopicPartition("u", 0);
        var qa = new StateQuery.PartitionOffsets(Set.of(a));
        var qb = new StateQuery.PartitionOffsets(Set.of(b));
        var caps = new HashSet<>(ScriptedCluster.WITH_HOLDS);
        caps.add(CoreCapabilities.STATE_INSPECTION);
        caps.add(qa.capability());
        var cluster = new ScriptedCluster(caps);
        cluster.stateScript = request -> {
            if (request.query().equals(qa)) throw new BackendError.TransportFailure("transport", null);
            throw new BackendError.Cancelled("typed cancellation");
        };
        var progress = StepProgress.create();
        var scenario = parallelWitnessScenario(qa, qb);
        var result = new ScenarioExecutionService(cluster, StepScenarioRunner.withoutWorkload()).run(scenario, progress);
        check(result.outcome() instanceof ScenarioOutcome.Cancelled cancelled && cancelled.detail().contains("typed cancellation"),
                "typed cancellation lost: " + result.outcome());
        check(result.steps().stream().anyMatch(step -> step.path().equals("1.a.1") && step.status() == StepStatus.FAILED), "transport branch verdict lost");
        check(result.steps().stream().anyMatch(step -> step.path().equals("1.b.1") && step.status() == StepStatus.CANCELLED), "cancellation branch verdict lost");

        // The low-level runner must also retain the selected original throwable, not an outcome wrapper.
        var direct = new ScriptedCluster(caps);
        var cancellation = new BackendError.Cancelled("original typed cancellation");
        direct.stateScript = request -> {
            if (request.query().equals(qa)) throw new BackendError.TransportFailure("transport", null);
            throw cancellation;
        };
        try (var session = direct.start(scenario.cluster())) {
            try {
                StepScenarioRunner.withoutWorkload().run(scenario, session);
                throw new AssertionError("selected parallel exception did not propagate");
            } catch (BackendError.Cancelled actual) {
                check(actual == cancellation, "selected parallel exception was replaced");
            }
        }
    }

    /** Given an effect-unknown arm, restoration must not replace the original exception. */
    public static void typedFaultRestoration() {
        for (boolean installed : List.of(false, true)) {
            for (boolean cleanupFails : List.of(false, true)) {
                var cluster = new ScriptedCluster();
                var error = new BackendError.TransportFailure("original arm failure", null);
                if (installed) cluster.installThenFailArmOf = "second";
                else {
                    cluster.failArmOf = "second";
                    cluster.failArmWith = error;
                }
                cluster.failDisarm = cleanupFails;
                var first = fault("first", 1);
                var second = fault("second", 2);
                var scenario = new Scenario("typed-restoration", new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7)),
                        Set.of(), List.of(new Step.Inject(first), new Step.Inject(second)), List.of(new ProtocolAssertion() {
                            @Override public String name() { return "trace"; }
                            @Override public AssertionResult evaluate(List<ScenarioEvent> trace) { return AssertionResult.pass(name()); }
                        }), Duration.ofSeconds(10));
                var session = cluster.start(scenario.cluster());
                try {
                    StepScenarioRunner.withoutWorkload().run(scenario, session);
                    throw new AssertionError("typed arm failure did not propagate");
                } catch (BackendError.TransportFailure actual) {
                    check(installed ? actual.getMessage().contains("timed out after install") : actual == error,
                            "original arm exception replaced: " + actual);
                    if (cleanupFails) {
                        check(java.util.Arrays.stream(actual.getSuppressed()).anyMatch(e -> e.getMessage().contains("disarming first failed")),
                                "restoration failure lost");
                    } else {
                        check(cluster.only().armedRules().isEmpty(), "restoration left rules armed");
                        check(cluster.only().operations().contains("disarm:first"), "first rule was not disarmed");
                        if (installed) check(cluster.only().operations().contains("disarm:second"), "effect-unknown rule was not disarmed");
                    }
                } finally {
                    session.close();
                }
            }
        }
    }

    private static FaultRule fault(String id, int nth) {
        return new FaultRule(
                new RuleId(id),
                RequestSelector.of(
                        KnownKafkaIds.PRODUCE, "t", 0,
                        new Occurrence(nth,
                                OccurrenceScope.TOPIC_PARTITION)),
                RequestPhase.BEFORE_APPLY,
                new RuleAction.ReturnError(
                        new KafkaErrorCode((short) 10)));
    }

    private static Scenario parallelWitnessScenario(StateQuery qa, StateQuery qb) {
        var assertion = new ProtocolAssertion() {
            @Override public String name() { return "trace"; }
            @Override public AssertionResult evaluate(List<ScenarioEvent> trace) { return AssertionResult.pass(name()); }
        };
        var spec = new ClusterSpecification(1, List.of(new TopicSpec("t", 1), new TopicSpec("u", 1)), KafkaTarget.of(3, 7));
        return new Scenario("parallel-witnesses", spec, Set.of(), List.of(new Step.Parallel("p", List.of(
                new Step.Branch("a", List.of(new Step.Witness("a", StateRequest.unordered(qa), Step.WitnessTiming.WHEN_REACHED))),
                new Step.Branch("b", List.of(new Step.Witness("z", StateRequest.unordered(qb), Step.WitnessTiming.WHEN_REACHED)))),
                Step.JoinPolicy.WAIT_ALL)), List.of(assertion), Duration.ofSeconds(10));
    }

    /** Given branch b finishes first, final evidence still uses stable witness identities. */
    public static void reverseWitnessOrder() {
        var a = new TopicPartition("t", 0);
        var b = new TopicPartition("u", 0);
        var qa = new StateQuery.PartitionOffsets(Set.of(a));
        var qb = new StateQuery.PartitionOffsets(Set.of(b));
        var caps = new HashSet<>(ScriptedCluster.WITH_HOLDS);
        caps.add(CoreCapabilities.STATE_INSPECTION);
        caps.add(qa.capability());
        var cluster = new ScriptedCluster(caps);
        var progress = StepProgress.create();
        var bDone = new CountDownLatch(1);
        progress.onChange(step -> {
            if (step.path().equals("1.b.1") && step.status() == StepStatus.COMPLETED) bDone.countDown();
        });
        cluster.stateScript = request -> {
            if (request.query().equals(qa)) {
                try { check(bDone.await(5, TimeUnit.SECONDS), "second witness did not finish"); }
                catch (InterruptedException e) { throw new AssertionError(e); }
            }
            var tp = request.query().equals(qa) ? a : b;
            return StateSnapshot.unordered(request.query(), new StateValue.PartitionOffsetsValue(
                    Map.of(tp, new StateValue.PartitionOffset(0, 5, OptionalLong.empty()))), "probe");
        };
        var result = new ScenarioExecutionService(cluster, StepScenarioRunner.withoutWorkload()).run(parallelWitnessScenario(qa, qb), progress);
        check(result.outcome() instanceof ScenarioOutcome.Passed, "witness run failed: " + result.outcome());
        var completed = progress.changesSince(0).stream().filter(step -> step.status() == StepStatus.COMPLETED && step.path().endsWith(".1")).map(step -> step.path()).toList();
        check(completed.equals(List.of("1.b.1", "1.a.1")), "reverse completion premise: " + completed);
        var names = result.evidence().orElseThrow().witnesses().stream().map(witness -> witness.name()).toList();
        check(names.equals(List.of("a", "z")), "unstable witness order: " + names);
    }

    /** Structural snapshot order does not depend on which repeat actor declares its iteration first. */
    public static void repeatSnapshotOrder() {
        var progress = StepProgress.create();
        for (String path : List.of("1", "1.a.1", "1.b.1", "2", "1.b.1.1.1", "1.a.1.1.1", "1.b.1.2.1", "1.a.1.2.1")) progress.declare(path, "probe");
        var paths = progress.snapshot().stream().map(step -> step.path()).toList();
        check(paths.equals(List.of("1", "1.a.1", "1.a.1.1.1", "1.a.1.2.1", "1.b.1", "1.b.1.1.1", "1.b.1.2.1", "2")), "unstable repeat order: " + paths);
    }

    public static void cleanupFailureCannotBecomeCancellation() {
        var failure = new BackendError.Cancelled("original cancellation");
        failure.addSuppressed(new IllegalStateException("cleanup failed"));
        var outcome = ClusterGate.failed(failure, ClusterGate.Stage.RUN);
        check(outcome instanceof ScenarioOutcome.InfrastructureError, "cleanup failure hidden: " + outcome);
        check(outcome.toString().contains("original cancellation") && outcome.toString().contains("cleanup failed"), "diagnostics lost: " + outcome);
    }

    public static void main(String[] args) throws Exception {
        orderedPublication();
        terminalFreeze();
        sameDeadlineCallbacksBeforeExpiry();
        concurrentPublicationAndFreeze();
        rejectedCommitAndCancellation();
        exactScenarioDeadline();
        deferredWitnessProgress();
        typedParallelOutcome();
        typedFaultRestoration();
        reverseWitnessOrder();
        repeatSnapshotOrder();
        cleanupFailureCannotBecomeCancellation();
        System.out.println("SchedulerProgressCases: 12/12 passed");
    }
}
