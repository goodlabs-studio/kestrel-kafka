// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.api.OperationBinding.Capabilities;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource;
import studio.goodlabs.kafka.kestrel.determinism.VirtualWaits;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ControlLaneReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.IntervalReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReportContract;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;

/**
 * The engine enforces elapsed time (algebra F7, consolidation slice S16): a bare {@code WaitInterval} is performed by the engine itself on the run's
 * clock and never handed to a binding, and an observation interval a binding performs is measured by the engine around the invocation, so a
 * binding that returns early is {@code Invalid} however it reports itself. Every test controls the clock; none sleeps.
 */
class ElapsedIntervalEnforcementTest {
    private static final BootstrapEndpoints ENDPOINTS = new BootstrapEndpoints(List.of("127.0.0.1:9092"));

    private static WorkloadDriver.Checkpoints checkpoints(ManualTimeSource time) {
        var run = new WorkloadDriver.RunTime() {
            @Override public long nanoTime() { return time.nanoTime(); }
            @Override public void sleepUntil(long deadlineNanos) throws InterruptedException {
                var lock = new java.util.concurrent.locks.ReentrantLock();
                var condition = lock.newCondition();
                lock.lock();
                try { while (deadlineNanos - time.nanoTime() > 0) time.awaitUntil(lock, condition, deadlineNanos); } finally { lock.unlock(); }
            }
        };
        return new WorkloadDriver.Checkpoints() {
            @Override public List<String> names() { return List.of(); }
            @Override public void checkpoint(String name) { throw new AssertionError("no checkpoint is selected"); }
            @Override public WorkloadDriver.RunTime time() { return run; }
        };
    }

    /** A binding script: it records what it is handed and answers each action as the behaviour under test says. */
    private static final class Script implements OperationBinding {
        final List<String> handed = new ArrayList<>();
        final List<Object> reports = new ArrayList<>();
        final Function<ActorWorkload.Action, Void> perform;
        final Capabilities capabilities;

        Script(Capabilities capabilities, Function<ActorWorkload.Action, Void> perform) { this.capabilities = capabilities; this.perform = perform; }

        @Override public ClientProfile clientProfile() { return ClientProfile.undeclared(); }
        @Override public Capabilities capabilities() { return capabilities; }
        @Override public Session open(ActorWorkload plan, BootstrapEndpoints endpoints, BindingContext context) {
            return new Session() {
                @Override public void execute(ActionId id, ActorWorkload.Action inputs) {
                    handed.add(inputs.getClass().getSimpleName());
                    perform.apply(inputs);
                    if (inputs instanceof ActorWorkload.NoAcks quiet)
                        reports.add(new ControlLaneReport.Quiet(id, quiet.actor(), Duration.ofMillis(quiet.durationMillis()).toNanos(), 0));
                    if (inputs instanceof ActorWorkload.AwaitAcks await)
                        reports.add(new ClientOperationReport(List.of(new ClientOperationReport.Produced(id, await.actor(), List.of(new ClientOperationReport.Ack("t", 0, 0, null, "v", ""))))));
                    if (inputs instanceof ActorWorkload.NoCommittedRecords window)
                        reports.add(new ActorReadReport(List.of(new ActorReadReport.Read(id, ActorReadReport.Kind.NO_COMMITTED_RECORDS, ReadIsolation.READ_COMMITTED,
                                window.durationMillis(), List.of()))));
                }
                @Override public List<WorkloadObservations> reports() {
                    var merged = new ArrayList<WorkloadObservations>();
                    var control = reports.stream().filter(ControlLaneReport.Receipt.class::isInstance).map(ControlLaneReport.Receipt.class::cast).toList();
                    if (!control.isEmpty()) merged.add(new ControlLaneReport(control));
                    reports.stream().filter(ActorReadReport.class::isInstance).map(ActorReadReport.class::cast).forEach(merged::add);
                    reports.stream().filter(ClientOperationReport.class::isInstance).map(ClientOperationReport.class::cast).forEach(merged::add);
                    return merged;
                }
                @Override public void close() {}
            };
        }
    }

    private static ActorWorkload plan(ActorWorkload.Action... middle) {
        var actions = new ArrayList<ActorWorkload.Action>();
        actions.add(new ActorWorkload.Open("writer"));
        actions.addAll(List.of(middle));
        actions.add(new ActorWorkload.Close("writer"));
        return new PlanBuilder().operations(actions).build("t",List.of(ActorWorkload.Actor.producer("writer", 1)), List.of());
    }

    private static final ActorWorkload.Action QUEUE = new ActorWorkload.QueueProduce("writer", List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "v")));

    @Test void aBareWaitIsPerformedByTheEngineOnTheRunsClockEndingExactlyWhenItsTimeHasPassedAndNoBindingIsHandedIt() throws Exception {
        try (var time = new ManualTimeSource()) {
            var plan = plan(new ActorWorkload.WaitInterval(5000));
            var binding = new Script(Capabilities.performing(ActorWorkload.Open.class, ActorWorkload.Close.class), action -> null);
            var completion = new AtomicReference<ActorReportContract.Completion>();
            var driver = ManagedActorExecution.consumerDriver(plan, binding, List.of(), "run-1", Duration.ofMinutes(5), ManagedActorExecution.Lane.SILENT, completion::set);

            var observations = VirtualWaits.endingExactlyAt(time, Duration.ofSeconds(5), () -> driver.run(ENDPOINTS, checkpoints(time)));

            assertEquals(List.of("Open", "Close"), binding.handed, "the wait is the engine's: the binding was never invoked for it");
            var report = assertInstanceOf(IntervalReport.class, completion.get().reports().stream().filter(IntervalReport.class::isInstance).findFirst().orElseThrow());
            assertEquals(1, report.intervals().size());
            assertEquals(new IntervalReport.Interval(plan.ids().get(1), 5000, 5000), report.intervals().get(0), "the receipt reports the time requested and the time measured");
            assertEquals(report, observations, "the evidence the run's assertions read holds the engine's measurement");
        }
    }

    @Test void anObservationIntervalABindingPerformsIsMeasuredAroundTheInvocationAndAHonestBindingPasses() throws Exception {
        try (var time = new ManualTimeSource()) {
            var plan = plan(QUEUE, new ActorWorkload.NoAcks("writer", 2000), new ActorWorkload.AwaitAcks("writer", 1000));
            // an honest binding really observes for the interval: here, as the engine's clock sees it, it takes two seconds
            var honest = new Script(Capabilities.performing(ActorWorkload.Open.class, ActorWorkload.Close.class, ActorWorkload.QueueProduce.class,
                    ActorWorkload.NoAcks.class, ActorWorkload.AwaitAcks.class), action -> {
                if (action instanceof ActorWorkload.NoAcks quiet) time.advance(Duration.ofMillis(quiet.durationMillis()));
                return null;
            });
            var completion = new AtomicReference<ActorReportContract.Completion>();
            ManagedActorExecution.consumerDriver(plan, honest, List.of(), "run-1", Duration.ofMinutes(5), ManagedActorExecution.Lane.SILENT, completion::set)
                    .run(ENDPOINTS, checkpoints(time));
            var report = completion.get().reports().stream().filter(IntervalReport.class::isInstance).map(IntervalReport.class::cast).findFirst().orElseThrow();
            assertEquals(2000, report.intervals().get(0).requestedMillis());
            assertEquals(2000, report.intervals().get(0).elapsedMillis());
        }
    }

    /** The negative control of the one above: the same plan and the same report, from a binding that does not take the time. */
    @Test void aBindingThatReturnsFromAnObservationIntervalEarlyIsInvalidHoweverItReportsItsElapsedTime() throws Exception {
        try (var time = new ManualTimeSource()) {
            var plan = plan(QUEUE, new ActorWorkload.NoAcks("writer", 2000), new ActorWorkload.AwaitAcks("writer", 1000));
            var lazy = new Script(Capabilities.performing(ActorWorkload.Open.class, ActorWorkload.Close.class, ActorWorkload.QueueProduce.class,
                    ActorWorkload.NoAcks.class, ActorWorkload.AwaitAcks.class), action -> null);
            var completion = new AtomicReference<ActorReportContract.Completion>();
            var driver = ManagedActorExecution.consumerDriver(plan, lazy, List.of(), "run-1", Duration.ofMinutes(5), ManagedActorExecution.Lane.SILENT, completion::set);
            // its Quiet receipt says two seconds went by (see Script); the engine's clock says none did
            var refused = assertThrows(WorkloadDriver.Rejected.class, () -> driver.run(ENDPOINTS, checkpoints(time)));
            assertTrue(refused.getMessage().contains("declares an interval of 2000 ms and the engine measured 0 ms"), refused.getMessage());
            assertEquals(null, completion.get(), "an early interval never delivers a completion");
        }
    }

    @Test void aWindowThatClaimsItReadForItsWholeDurationButTookNoTimeIsInvalidToo() throws Exception {
        try (var time = new ManualTimeSource()) {
            var plan = plan(new ActorWorkload.NoCommittedRecords(0, 3000));
            var lazy = new Script(Capabilities.performing(ActorWorkload.Open.class, ActorWorkload.Close.class, ActorWorkload.NoCommittedRecords.class), action -> null);
            // the managed hosting hands whole actions; the rule is the same for a window as for NoAcks
            var driver = ManagedActorExecution.driver(plan, lazy, completion -> { throw new AssertionError("an early window must not complete"); });
            var refused = assertThrows(WorkloadDriver.Rejected.class, () -> driver.run(ENDPOINTS, checkpoints(time)));
            assertTrue(refused.getMessage().contains("3000 ms"), refused.getMessage());
        }
    }

    @Test void anIntervalThatTookLongerThanDeclaredIsFineBecauseTheObligationIsAFloor() throws Exception {
        try (var time = new ManualTimeSource()) {
            var plan = plan(new ActorWorkload.NoCommittedRecords(0, 3000));
            var slow = new Script(Capabilities.performing(ActorWorkload.Open.class, ActorWorkload.Close.class, ActorWorkload.NoCommittedRecords.class),
                    action -> { time.advance(Duration.ofMillis(3500)); return null; });
            var completion = new AtomicReference<ActorReportContract.Completion>();
            ManagedActorExecution.driver(plan, slow, completion::set).run(ENDPOINTS, checkpoints(time));
            var interval = completion.get().reports().stream().filter(IntervalReport.class::isInstance).map(IntervalReport.class::cast).findFirst().orElseThrow().intervals().get(0);
            assertEquals(3000, interval.requestedMillis());
            assertEquals(3500, interval.elapsedMillis());
        }
    }
}
