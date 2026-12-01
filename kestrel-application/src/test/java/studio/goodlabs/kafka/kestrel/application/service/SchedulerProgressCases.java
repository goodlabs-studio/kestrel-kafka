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

    public static void main(String[] args) throws Exception {
        orderedPublication();
        terminalFreeze();
        sameDeadlineCallbacksBeforeExpiry();
        concurrentPublicationAndFreeze();
        rejectedCommitAndCancellation();
        exactScenarioDeadline();
        deferredWitnessProgress();
        System.out.println("SchedulerProgressCases: 7/7 passed");
    }
}
