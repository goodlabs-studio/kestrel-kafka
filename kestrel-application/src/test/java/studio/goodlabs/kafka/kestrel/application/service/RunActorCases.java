// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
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
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;

/** Shared acceptance cases, used both by JUnit and the standalone verifier. */
final class RunActorCases {
    private static final Duration DEADLINE = Duration.ofSeconds(10);
    private static final Duration CLEANUP = Duration.ofMillis(50);
    private static final Duration WATCHDOG = Duration.ofSeconds(15);

    private static void require(boolean ok, String detail) {
        if (!ok) throw new AssertionError(detail);
    }

    private static void reached(CountDownLatch latch) throws InterruptedException {
        require(latch.await(WATCHDOG.toMillis(), TimeUnit.MILLISECONDS), "test stimulus not reached");
    }

    private static void joined(Thread thread) throws InterruptedException {
        thread.join(WATCHDOG.toMillis());
        require(!thread.isAlive(), "actor failed to terminate: " + thread.getName());
    }

    /** Deliberately violates the cooperative cancellation contract, until the test opens its gate. */
    private static void ignoreCancellation(CountDownLatch gate) {
        while (true) {
            try {
                gate.await();
                return;
            } catch (InterruptedException ignored) {
                // Deliberate defect; scope must not rely on the actor preserving its interrupt.
            }
        }
    }

    private static Step prepare(String name) {
        return new Step.PrepareObservation(new RuleId(name), RequestSelector.of(KnownKafkaIds.PRODUCE, "t", 0,
                new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)));
    }

    private static Step.Branch branch(String name, Step... steps) { return new Step.Branch(name, List.of(steps)); }
    private static Step.Parallel parallel(String name, Step.Branch... branches) {
        return new Step.Parallel(name, List.of(branches), Step.JoinPolicy.WAIT_ALL);
    }

    private static ScenarioOutcome run(ScriptedCluster cluster, StepScenarioRunner runner, Step... steps) {
        ProtocolAssertion assertion = new ProtocolAssertion() {
            @Override public String name() { return "trace"; }
            @Override public AssertionResult evaluate(List<ScenarioEvent> trace) { return AssertionResult.pass(name()); }
        };
        var spec = new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7));
        return new ScenarioExecutionService(cluster, runner).run(new Scenario("actors", spec, Set.of(),
                List.of(steps), List.of(assertion), DEADLINE)).outcome();
    }

    static void batchRegistrationAndSeal() throws Exception {
        var scope = new RunActors();
        var entered = new CountDownLatch(2);
        var gate = new CountDownLatch(1);
        var completeBatch = new AtomicBoolean();
        var rejected = new AtomicBoolean();
        var lateRan = new AtomicBoolean();
        var late = scope.create(RunActors.Role.WORK, "late", () -> lateRan.set(true));
        var first = scope.create(RunActors.Role.WORK, "first", () -> {
            completeBatch.set(scope.snapshot().size() == 2);
            entered.countDown();
            try {
                gate.await();
            } catch (InterruptedException e) {
                try {
                    scope.start(List.of(late));
                } catch (IllegalStateException expected) {
                    rejected.set(true);
                }
            }
        });
        var second = scope.create(RunActors.Role.WORK, "second", () -> {
            entered.countDown();
            try { gate.await(); } catch (InterruptedException expected) { Thread.currentThread().interrupt(); }
        });
        try {
            scope.start(List.of(first, second));
            reached(entered);
            require(completeBatch.get(), "actor ran before its batch was registered");
            require(scope.stop(RunActors.Role.WORK, WATCHDOG).isEmpty(), "cooperative actors escaped");
            require(rejected.get() && !lateRan.get(), "sealed scope launched a descendant");
            require(first.state() == RunActors.State.EXITED && second.state() == RunActors.State.EXITED,
                    "actor termination not recorded");
            // A separate restoration scope remains available after the work scope seals.
            var restored = new AtomicBoolean();
            var restore = scope.create(RunActors.Role.RESTORATION, "restore", () -> restored.set(true));
            scope.start(List.of(restore));
            joined(restore.thread);
            require(restored.get() && scope.stop(RunActors.Role.RESTORATION, WATCHDOG).isEmpty(), "restoration not owned");
        } finally {
            gate.countDown();
            scope.stop(RunActors.Role.WORK, WATCHDOG);
            scope.stop(RunActors.Role.RESTORATION, WATCHDOG);
        }
    }

    static void nestedCancellationBeforeRestoration() throws Exception {
        var cluster = new ScriptedCluster();
        var entered = new CountDownLatch(3);
        var gate = new CountDownLatch(1);
        var exited = new AtomicInteger();
        var restoredAfterExit = new AtomicBoolean();
        cluster.onDisarm = id -> restoredAfterExit.set(exited.get() == 3);
        var runner = StepScenarioRunner.withoutWorkload().withSignals((name, max) -> {
            entered.countDown();
            try { gate.await(); return false; } finally { exited.incrementAndGet(); }
        });
        var task = new FutureTask<>(() -> run(cluster, runner, prepare("obs"), parallel("outer",
                branch("a", parallel("inner", branch("x", new Step.AwaitSignal("x")), branch("y", new Step.AwaitSignal("y")))),
                branch("b", new Step.AwaitSignal("b")))));
        var root = new Thread(task, "actor-case-root");
        root.setDaemon(true);
        root.start();
        try {
            reached(entered);
            root.interrupt();
            var outcome = task.get(WATCHDOG.toMillis(), TimeUnit.MILLISECONDS);
            require(outcome instanceof ScenarioOutcome.Cancelled, "nested cancellation: " + outcome);
            require(exited.get() == 3 && restoredAfterExit.get(), "restoration raced nested descendants");
            require(cluster.only().operationsAtClose().contains("disarm:obs"), "cooperative cancellation did not restore rule");
        } finally {
            gate.countDown();
            joined(root);
        }
    }

    static void swallowedInterruptCannotAdvanceBranch() throws Exception {
        var cluster = new ScriptedCluster();
        var entered = new CountDownLatch(2);
        var gate = new CountDownLatch(1);
        var later = new AtomicBoolean();
        var runner = StepScenarioRunner.withoutWorkload().withSignals((name, max) -> {
            if (name.equals("later")) {
                later.set(true);
                return true;
            }
            entered.countDown();
            try { gate.await(); } catch (InterruptedException ignored) { /* deliberate lost interrupt */ }
            return true;
        });
        var task = new FutureTask<>(() -> run(cluster, runner, parallel("p",
                branch("a", new Step.AwaitSignal("first"), new Step.AwaitSignal("later")),
                branch("b", new Step.AwaitSignal("other")))));
        var root = new Thread(task, "swallowed-interrupt-root");
        root.setDaemon(true);
        root.start();
        try {
            reached(entered);
            root.interrupt();
            var outcome = task.get(WATCHDOG.toMillis(), TimeUnit.MILLISECONDS);
            require(outcome instanceof ScenarioOutcome.Cancelled && !later.get(),
                    "branch advanced after cancellation: " + outcome + ", later=" + later.get());
        } finally {
            gate.countDown();
            joined(root);
        }
    }

    static void survivingBranchWithholdsRestoration() throws Exception {
        try (var time = new ManualTimeSource()) {
            var cluster = new ScriptedCluster().onTime(time);
            var entered = new CountDownLatch(1);
            var gate = new CountDownLatch(1);
            var stuck = new AtomicReference<Thread>();
            var runner = new StepScenarioRunner(null, Duration.ofSeconds(1), CLEANUP).withTimeSource(time).withSignals((name, max) -> {
                if (name.equals("other")) return true;
                stuck.set(Thread.currentThread());
                entered.countDown();
                ignoreCancellation(gate);
                return true;
            });
            long start = time.nanoTime();
            var call = VirtualWaits.start(() -> run(cluster, runner, prepare("obs"), parallel("p",
                    branch("stuck", new Step.AwaitSignal("stuck")), branch("other", new Step.AwaitSignal("other")))));
            try {
                reached(entered);
                time.awaitWaiterWithDeadline(start + DEADLINE.plus(CLEANUP).toNanos());
                time.advance(DEADLINE.plus(CLEANUP));
                var outcome = VirtualWaits.get(call);
                require(outcome instanceof ScenarioOutcome.InfrastructureError error && error.detail().contains("kestrel-branch")
                        && error.detail().contains("restoration withheld"), "surviving branch not diagnosed: " + outcome);
                require(stuck.get().isAlive() && cluster.only().operationsAtClose().stream().noneMatch(o -> o.startsWith("disarm:")),
                        "restoration ran concurrently with a surviving branch");
                require(cluster.closes.get() == 1, "session was not closed by its owner");
            } finally {
                gate.countDown();
                if (stuck.get() != null) joined(stuck.get());
            }
        }
    }

    static void cancelledRootNeedsNoLogicalTimeToDiagnoseSurvivor() throws Exception {
        try (var time = new ManualTimeSource()) {
            var cluster = new ScriptedCluster().onTime(time);
            var entered = new CountDownLatch(1);
            var gate = new CountDownLatch(1);
            var stuck = new AtomicReference<Thread>();
            var runner = new StepScenarioRunner(null, Duration.ofSeconds(1), CLEANUP).withTimeSource(time).withSignals((name, max) -> {
                if (name.equals("other")) return true;
                stuck.set(Thread.currentThread());
                entered.countDown();
                ignoreCancellation(gate);
                return true;
            });
            long start = time.nanoTime();
            var task = new FutureTask<>(() -> run(cluster, runner, prepare("obs"), parallel("p",
                    branch("stuck", new Step.AwaitSignal("stuck")), branch("other", new Step.AwaitSignal("other")))));
            var root = new Thread(task, "cancelled-root");
            root.setDaemon(true);
            root.start();
            try {
                reached(entered);
                root.interrupt();
                var outcome = task.get(WATCHDOG.toMillis(), TimeUnit.MILLISECONDS);
                require(outcome instanceof ScenarioOutcome.InfrastructureError error && error.detail().contains("restoration withheld"),
                        "cancelled root did not diagnose surviving actor: " + outcome);
                require(time.nanoTime() == start && stuck.get().isAlive(), "cancellation relied on logical-time advancement");
                require(cluster.only().operationsAtClose().stream().noneMatch(o -> o.startsWith("disarm:")),
                        "cancelled root restored while its branch survived");
            } finally {
                gate.countDown();
                joined(root);
                if (stuck.get() != null) joined(stuck.get());
            }
        }
    }

    static void survivingWorkloadWithholdsRestoration() throws Exception {
        try (var time = new ManualTimeSource()) {
            var cluster = new ScriptedCluster().onTime(time);
            var entered = new CountDownLatch(1);
            var gate = new CountDownLatch(1);
            var stuck = new AtomicReference<Thread>();
            var runner = new StepScenarioRunner(endpoints -> {
                stuck.set(Thread.currentThread());
                entered.countDown();
                ignoreCancellation(gate);
                return new WorkloadObservations() {};
            }, Duration.ofSeconds(1), CLEANUP).withTimeSource(time);
            long start = time.nanoTime();
            var call = VirtualWaits.start(() -> run(cluster, runner, prepare("obs"), new Step.StartWorkload(), new Step.AwaitWorkload()));
            try {
                reached(entered);
                time.awaitWaiterWithDeadline(start + DEADLINE.toNanos());
                time.advance(DEADLINE);
                var outcome = VirtualWaits.get(call);
                require(outcome instanceof ScenarioOutcome.InfrastructureError error && error.detail().contains("kestrel-workload")
                        && error.detail().contains("restoration withheld"), "surviving workload not diagnosed: " + outcome);
                require(stuck.get().isAlive() && cluster.only().operationsAtClose().stream().noneMatch(o -> o.startsWith("disarm:")),
                        "restoration ran concurrently with a surviving workload");
            } finally {
                gate.countDown();
                if (stuck.get() != null) joined(stuck.get());
            }
        }
    }

    static void timedOutRestorationCannotStartAnotherDisarm() throws Exception {
        try (var time = new ManualTimeSource()) {
            var cluster = new ScriptedCluster().onTime(time);
            var entered = new CountDownLatch(1);
            var gate = new CountDownLatch(1);
            var cleaner = new AtomicReference<Thread>();
            var calls = new AtomicInteger();
            cluster.onDisarm = id -> {
                calls.incrementAndGet();
                cleaner.set(Thread.currentThread());
                entered.countDown();
                ignoreCancellation(gate);
            };
            var runner = new StepScenarioRunner(null, Duration.ofSeconds(1), CLEANUP).withTimeSource(time);
            long start = time.nanoTime();
            var call = VirtualWaits.start(() -> run(cluster, runner, prepare("first"), prepare("second")));
            try {
                reached(entered);
                time.awaitWaiterWithDeadline(start + CLEANUP.toNanos());
                time.advance(CLEANUP);
                var outcome = VirtualWaits.get(call);
                require(outcome instanceof ScenarioOutcome.InfrastructureError error && error.detail().contains("restoration actors did not terminate"),
                        "restoration leak not diagnosed: " + outcome);
                require(cleaner.get().isAlive(), "test did not establish a surviving cleaner");
            } finally {
                gate.countDown();
                if (cleaner.get() != null) joined(cleaner.get());
            }
            require(calls.get() == 1, "a cancelled restoration actor started another disarm");
        }
    }

    static void restorationErrorIsNotAPass() {
        var cluster = new ScriptedCluster();
        cluster.onDisarm = id -> { throw new AssertionError("deliberate disarm error"); };
        var outcome = run(cluster, StepScenarioRunner.withoutWorkload(), prepare("obs"));
        require(outcome instanceof ScenarioOutcome.InfrastructureError error && error.detail().contains("deliberate disarm error"),
                "uncaught restoration error was lost: " + outcome);
    }

    public static void main(String[] args) throws Exception {
        batchRegistrationAndSeal(); System.out.println("PASS register batch, seal and join actors");
        nestedCancellationBeforeRestoration(); System.out.println("PASS nested cancellation precedes restoration");
        swallowedInterruptCannotAdvanceBranch(); System.out.println("PASS swallowed interrupt cannot advance branch");
        survivingBranchWithholdsRestoration(); System.out.println("PASS surviving branch prevents restoration");
        cancelledRootNeedsNoLogicalTimeToDiagnoseSurvivor(); System.out.println("PASS cancellation diagnoses survivor on frozen logical clock");
        survivingWorkloadWithholdsRestoration(); System.out.println("PASS surviving workload prevents restoration");
        timedOutRestorationCannotStartAnotherDisarm(); System.out.println("PASS restoration timeout seals future disarms");
        restorationErrorIsNotAPass(); System.out.println("PASS restoration error not lost");
    }
}
