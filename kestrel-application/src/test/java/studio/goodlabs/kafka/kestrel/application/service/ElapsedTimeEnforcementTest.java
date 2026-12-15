// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource;
import studio.goodlabs.kafka.kestrel.determinism.VirtualWaits;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import org.junit.jupiter.api.Tag;

/**
 * The run's own time is the engine's (algebra F7, slice S16): a wait the engine performs passes on the clock the run's deadline is measured on,
 * and a completion the engine does not drive is bounded below by the time its plan's intervals take, measured on that clock. Every test controls
 * time; none sleeps.
 */
@Tag("slice:S16")
class ElapsedTimeEnforcementTest {
    private static final Duration BOUND = Duration.ofMinutes(10);

    private static WorkloadDriver.Checkpoints checkpoints(WorkloadDriver.RunTime time) {
        return new WorkloadDriver.Checkpoints() {
            @Override public List<String> names() { return List.of(); }
            @Override public void checkpoint(String name) { throw new AssertionError("no checkpoint is selected"); }
            @Override public WorkloadDriver.RunTime time() { return time; }
        };
    }

    /** What a runner offers its workload, over a manual clock: readings are the clock's and the wait ends when the clock reaches the deadline. */
    private static WorkloadDriver.RunTime over(ManualTimeSource time) {
        return new WorkloadDriver.RunTime() {
            @Override public long nanoTime() { return time.nanoTime(); }
            @Override public void sleepUntil(long deadlineNanos) throws InterruptedException {
                var lock = new java.util.concurrent.locks.ReentrantLock();
                var condition = lock.newCondition();
                lock.lock();
                try { while (deadlineNanos - time.nanoTime() > 0) time.awaitUntil(lock, condition, deadlineNanos); } finally { lock.unlock(); }
            }
        };
    }

    @Test void aCompletionOfAWorkloadTheEngineDoesNotDriveIsRefusedUntilItsIntervalsHavePassedOnTheRunsClock() throws Exception {
        try (var time = new ManualTimeSource()) {
            var published = new CountDownLatch(1);
            var control = new ExternalWorkloadControl<String>(new Object(), ClientProfile.undeclared(), Set.of(), 5000, change -> {
                if (change instanceof ExternalWorkloadControl.EndpointsPublished) published.countDown();
            });
            var workload = VirtualWaits.start(() -> control.run(new BootstrapEndpoints(List.of("127.0.0.1:9092")), checkpoints(over(time))));
            assertTrue(published.await(30, TimeUnit.SECONDS), "the workload was never activated");

            // The consumer completes at once, and says whatever it likes about the time it took: nothing the engine measured has passed.
            var early = assertThrows(ExternalWorkloadControl.Rejected.class, () -> control.complete("done", null));
            assertEquals(ExternalWorkloadControl.Refusal.INVALID, early.reason());
            assertTrue(early.getMessage().contains("before the 5000 ms"), early.getMessage());
            time.advance(Duration.ofMillis(4999));
            assertThrows(ExternalWorkloadControl.Rejected.class, () -> control.complete("done", null), "one millisecond short is still early");
            assertFalse(control.snapshot().completed(), "a refused completion changes nothing");

            time.advance(Duration.ofMillis(1));
            assertTrue(control.complete("done", null));
            assertInstanceOf(ExternalWorkloadControl.Done.class, VirtualWaits.get(workload));
        }
    }

    @Test void aWorkloadWhoseDeclaredIntervalsAreZeroCompletesAtOnceAsBefore() throws Exception {
        try (var time = new ManualTimeSource()) {
            var published = new CountDownLatch(1);
            var control = new ExternalWorkloadControl<String>(new Object(), ClientProfile.undeclared(), Set.of(), 0, change -> {
                if (change instanceof ExternalWorkloadControl.EndpointsPublished) published.countDown();
            });
            var workload = VirtualWaits.start(() -> control.run(new BootstrapEndpoints(List.of("127.0.0.1:9092")), checkpoints(over(time))));
            assertTrue(published.await(30, TimeUnit.SECONDS));
            assertTrue(control.complete("done", null));
            VirtualWaits.get(workload);
        }
    }

    @Test void theRunnerGivesItsWorkloadTheTimeItsOwnDeadlineIsMeasuredOnSoAWaitPassesByAdvancingItAndNotByWaiting() throws Exception {
        try (var time = new ManualTimeSource()) {
            var cluster = new ScriptedCluster().onTime(time);
            var started = new long[1];
            var runner = StepScenarioRunner.withWorkload((WorkloadDriver.Cooperative) (endpoints, checkpoints) -> {
                var run = checkpoints.time();
                started[0] = run.nanoTime();
                run.sleepUntil(started[0] + Duration.ofSeconds(5).toNanos());
                return new WorkloadObservations() {};
            }).withTimeSource(time);
            long before = time.nanoTime();
            var outcome = VirtualWaits.endingExactlyAt(time, Duration.ofSeconds(5), () -> run(cluster, runner));
            assertInstanceOf(ScenarioOutcome.Passed.class, outcome, outcome.toString());
            assertEquals(before, started[0], "the workload read the runner's clock");
            assertEquals(before + Duration.ofSeconds(5).toNanos(), time.nanoTime(), "the run took exactly the time that was advanced");
        }
    }

    private static ScenarioOutcome run(ScriptedCluster cluster, StepScenarioRunner runner) {
        ProtocolAssertion assertion = new ProtocolAssertion() {
            @Override public String name() { return "trace"; }
            @Override public AssertionResult evaluate(List<ScenarioEvent> trace) { return AssertionResult.pass(name()); }
        };
        var spec = new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7));
        return new ScenarioExecutionService(cluster, runner).run(new Scenario("elapsed", spec, Set.of(),
                List.of(new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(assertion), BOUND)).outcome();
    }
}
