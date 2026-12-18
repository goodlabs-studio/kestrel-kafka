// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.outcome.FailureReason;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioResult;
import studio.goodlabs.kafka.kestrel.domain.outcome.StepStatus;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorBinding;
import org.junit.jupiter.api.Tag;

/**
 * Run synchronization (#525, S3, workflows W6 and W7): a consumer waits for endpoints, checkpoints and the end of a run
 * through the run's own bounded waits and events, never with a loop of its own. Waits synchronize on recorded events; the
 * only real time is the bound a wait is given.
 */
@Tag("slice:S3")
class RunSynchronizationTest {
    private static final Duration BOUND = ExternalRunCases.BOUND;
    private static final Duration SHORT = Duration.ofMillis(20);

    /** A kestrel over the lifecycle-only backend double, closed with the fixture. */
    private record Fixture(ExternalRunCases.Provider backend, BackendRegistry registry, Kestrel kestrel) implements AutoCloseable {
        static Fixture open() {
            var backend = new ExternalRunCases.Provider();
            var registry = BackendRegistry.of(List.of(backend));
            return new Fixture(backend, registry, Kestrel.builder().sharedRegistry(registry).build());
        }

        ExternalRun start() {
            return start(ExternalRunCases.ACTORS);
        }

        ExternalRun start(ActorBinding actors) {
            return start(actors, ExternalRunCases.definition());
        }

        ExternalRun start(ActorBinding actors, studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario definition) {
            return kestrel.scenarios().startExternal(ExecutionRequest.of(definition)
                    .on(ExecutionTarget.of(backend.name())).external(ExternalWorkloadBinding.actors(ExternalRunCases.CLIENT, actors)));
        }

        @Override public void close() {
            kestrel.close();
            registry.close();
        }
    }

    private static <T extends RunEvent> int indexOf(List<RunEvent> events, Class<T> type) {
        for (int i = 0; i < events.size(); i++) if (type.isInstance(events.get(i))) return i;
        return fail("no " + type.getSimpleName() + " in " + events);
    }

    @Test void everyRunExposesOneLifecycleStateWhateverItsHandleAndExternalRunKeepsItsOwnControlLaneState() throws Exception {
        try (var f = Fixture.open(); var run = f.start()) {
            Run<?> common = run;
            run.awaitEndpoints(BOUND);
            assertEquals(RunHandle.State.RUNNING, common.lifecycle(), "the common lifecycle, readable through Run");
            assertTrue(run.state().bootstrapServers().size() > 0, "ExternalRun.state() is still the control-lane state, which does not collide");
            run.cancel();
            common.await(BOUND);
            assertEquals(RunHandle.State.TERMINAL, common.lifecycle());
        }
    }

    @Test void endpointsAndCheckpointsAreAwaitedWithoutPolling() throws Exception {
        try (var f = Fixture.open(); var run = f.start()) {
            assertEquals(List.of("test-double:9092"), run.awaitEndpoints(BOUND));
            assertEquals(List.of("cut"), run.checkpoints());
            run.signalBarrier("ready");
            run.arriveAndAwaitResume("cut", ExternalRunCases.RECEIPT, BOUND);
            assertEquals(List.of("cut"), run.state().resumed(), "the wait returned because the engine granted resume");
            run.complete(ExternalRunCases.complete(true));
            var result = run.await(BOUND);
            assertInstanceOf(ScenarioOutcome.Passed.class, result.scenario().outcome());

            var events = run.events().after(0);
            for (int i = 0; i < events.size(); i++) assertEquals(i + 1, events.get(i).sequence(), "gap-free from 1");
            assertEquals(new RunEvent.StateChanged(1, RunHandle.State.CREATED), events.get(0));
            assertInstanceOf(RunEvent.Terminal.class, events.get(events.size() - 1), "the terminal event is last");
            assertSame(result, ((RunEvent.Terminal) events.get(events.size() - 1)).result());
            var published = events.get(indexOf(events, RunEvent.EndpointsPublished.class));
            assertEquals(new RunEvent.EndpointsPublished(published.sequence(), List.of("test-double:9092")), published);
            var resumed = events.get(indexOf(events, RunEvent.CheckpointResumed.class));
            assertEquals(new RunEvent.CheckpointResumed(resumed.sequence(), "cut"), resumed);
            assertTrue(indexOf(events, RunEvent.StateChanged.class) < indexOf(events, RunEvent.EndpointsPublished.class));
            assertTrue(indexOf(events, RunEvent.EndpointsPublished.class) < indexOf(events, RunEvent.BarrierSignalled.class));
            assertTrue(indexOf(events, RunEvent.BarrierSignalled.class) < indexOf(events, RunEvent.CheckpointArrived.class));
            assertTrue(indexOf(events, RunEvent.CheckpointArrived.class) < indexOf(events, RunEvent.InterventionRecorded.class));
            assertTrue(indexOf(events, RunEvent.InterventionRecorded.class) < indexOf(events, RunEvent.CheckpointResumed.class));
            assertTrue(indexOf(events, RunEvent.CheckpointResumed.class) < indexOf(events, RunEvent.CompletionAccepted.class));
            assertTrue(indexOf(events, RunEvent.CompletionAccepted.class) < indexOf(events, RunEvent.Terminal.class));
        }
    }

    @Test void aConditionThatAlreadyHoldsIsSatisfiedAtOnceAndARepeatedArrivalIsHarmless() throws Exception {
        try (var f = Fixture.open(); var run = f.start()) {
            run.awaitEndpoints(BOUND);
            run.signalBarrier("ready");
            run.arriveAndAwaitResume("cut", ExternalRunCases.RECEIPT, BOUND);
            var again = run.awaitCondition(new RunCondition.CheckpointResumed("cut"), BOUND);
            assertEquals(AwaitResult.Kind.SATISFIED, again.kind());
            assertTrue(again.terminal().isEmpty(), "the run has not ended");
            run.arriveAndAwaitResume("cut", ExternalRunCases.RECEIPT, BOUND);
            assertEquals(List.of("test-double:9092"), run.awaitEndpoints(BOUND), "the endpoints stay what the run published");
        }
    }

    @Test void aTimedOutWaitSaysNothingAboutTheRunAndIsRepeatable() throws Exception {
        try (var f = Fixture.open(); var run = f.start()) {
            run.awaitEndpoints(BOUND);
            var waited = run.awaitCondition(new RunCondition.CheckpointArrived("cut"), SHORT);
            assertEquals(AwaitResult.Kind.TIMED_OUT, waited.kind());
            assertTrue(waited.terminal().isEmpty() && run.outcome().isEmpty(), "a timeout is not cancellation");
            run.signalBarrier("ready");
            assertThrows(IllegalArgumentException.class, () -> run.awaitCondition(new RunCondition.Terminal(), Duration.ZERO));
            assertThrows(IllegalArgumentException.class, () -> run.awaitEndpoints(Duration.ofMillis(-1)));
            run.arriveAndAwaitResume("cut", ExternalRunCases.RECEIPT, BOUND);
            assertTrue(run.outcome().isEmpty(), "the run still executes");
        }
    }

    @Test void aRunThatEndsBeforeTheConditionReturnsItsResultAtOnce() throws Exception {
        try (var f = Fixture.open(); var run = f.start(new ActorBinding("test-adapter", List.of()))) {
            var waited = run.awaitCondition(new RunCondition.CheckpointArrived("cut"), BOUND);
            assertEquals(AwaitResult.Kind.TERMINAL_FIRST, waited.kind());
            assertInstanceOf(ScenarioOutcome.Invalid.class, waited.terminal().orElseThrow().scenario().outcome());
            var ended = assertThrows(RunEndedException.class, () -> run.awaitEndpoints(BOUND));
            assertEquals(AwaitResult.Kind.TERMINAL_FIRST, ended.kind());
            assertSame(run.await(BOUND), ended.result().orElseThrow());
            assertThrows(RunEndedException.class, () -> run.arriveAndAwaitResume("cut", BOUND));
            var terminal = run.awaitCondition(new RunCondition.Terminal(), BOUND);
            assertEquals(AwaitResult.Kind.SATISFIED, terminal.kind());
            assertSame(run.await(BOUND), terminal.terminal().orElseThrow());
        }
    }

    @Test void aRunThatEndsByItsOwnDeadlineEndsAPendingWaitAtOnceAsAFailureNeverAPass() throws Exception {
        try (var f = Fixture.open(); var run = f.start(ExternalRunCases.ACTORS, ExternalRunCases.definition(Duration.ofMillis(300)))) {
            run.awaitEndpoints(BOUND);
            // Nothing signals the barrier the run awaits: its deadline ends the run while this wait, with a bound far beyond it, is pending.
            var waited = run.awaitCondition(new RunCondition.CheckpointArrived("cut"), Duration.ofMinutes(10));
            assertEquals(AwaitResult.Kind.TERMINAL_FIRST, waited.kind(), "the wait ended because the run did, not because of its bound");
            var failed = assertInstanceOf(ScenarioOutcome.Failed.class, waited.terminal().orElseThrow().scenario().outcome());
            assertEquals(FailureReason.DEADLINE_EXCEEDED, failed.reason());
            assertSame(run.await(BOUND), waited.terminal().orElseThrow());
            assertThrows(RunEndedException.class, () -> run.arriveAndAwaitResume("cut", ExternalRunCases.RECEIPT, BOUND));
            assertEquals(List.of(), run.state().resumed());
        }
    }

    @Test void anArrivalDoesNotAuthorizeResumeAndALateConsumerRecoversWhatHappenedFromTheRunsState() throws Exception {
        try (var f = Fixture.open(); var run = f.start()) {
            run.awaitEndpoints(BOUND);
            run.arrive("cut", ExternalRunCases.RECEIPT);
            // The barrier the engine waits for is not given: the arrival is recorded and the engine has granted nothing.
            assertEquals(AwaitResult.Kind.SATISFIED, run.awaitCondition(new RunCondition.CheckpointArrived("cut"), BOUND).kind());
            assertEquals(AwaitResult.Kind.TIMED_OUT, run.awaitCondition(new RunCondition.CheckpointResumed("cut"), SHORT).kind());
            assertEquals(List.of("cut"), run.state().arrived());
            assertEquals(List.of(), run.state().resumed());
            // Resume happens with no one subscribed to anything.
            run.signalBarrier("ready");
            assertEquals(AwaitResult.Kind.SATISFIED, run.awaitCondition(new RunCondition.CheckpointResumed("cut"), BOUND).kind());
            // A consumer that starts reading now recovers it from the run's state and from the retained history, with no event stream cursor of its own.
            assertEquals(List.of("cut"), run.state().resumed());
            assertEquals(AwaitResult.Kind.SATISFIED, run.awaitCondition(new RunCondition.CheckpointResumed("cut"), SHORT).kind());
            assertTrue(run.events().after(0).stream().anyMatch(e -> e instanceof RunEvent.CheckpointResumed));
        }
    }

    @Test void cancellationEndsAWaitAtOnceAndNeverRewritesATerminalResult() throws Exception {
        try (var f = Fixture.open(); var run = f.start()) {
            run.awaitEndpoints(BOUND);
            run.cancel();
            var waited = run.awaitCondition(new RunCondition.CheckpointArrived("cut"), BOUND);
            assertEquals(AwaitResult.Kind.CANCELLED, waited.kind());
            assertInstanceOf(ScenarioOutcome.Cancelled.class, run.await(BOUND).scenario().outcome());
            assertThrows(RunEndedException.class, () -> run.arriveAndAwaitResume("cut", ExternalRunCases.RECEIPT, BOUND));
        }
        try (var f = Fixture.open(); var run = f.start()) {
            run.awaitEndpoints(BOUND);
            run.signalBarrier("ready");
            run.arriveAndAwaitResume("cut", ExternalRunCases.RECEIPT, BOUND);
            run.complete(ExternalRunCases.complete(true));
            var recorded = run.await(BOUND);
            var events = run.events().after(0).size();
            run.cancel(); // racing a terminal result: it has no effect
            assertSame(recorded, run.await(BOUND));
            assertInstanceOf(ScenarioOutcome.Passed.class, recorded.scenario().outcome());
            assertEquals(events, run.events().after(0).size(), "nothing follows the terminal event");
            assertEquals(AwaitResult.Kind.SATISFIED, run.awaitCondition(new RunCondition.Terminal(), BOUND).kind());
        }
    }

    @Test void aHostedRunExposesTheSameEventsAndConditions() throws Exception {
        var inStep = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var run = new RunHandle<WorkloadObservations>(TestProvenance.of(), progress -> {
            progress.declare("1", "witness");
            progress.start("1");
            inStep.countDown();
            try { release.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            progress.end("1", StepStatus.COMPLETED, "");
            return new ScenarioResult(new ScenarioOutcome.Passed(List.of()), Optional.empty());
        }, () -> null);
        run.start();
        try {
            assertTrue(inStep.await(5, TimeUnit.SECONDS));
            assertEquals(AwaitResult.Kind.TIMED_OUT, run.awaitCondition(new RunCondition.StepFinished("1"), SHORT).kind());
            release.countDown();
            assertEquals(AwaitResult.Kind.SATISFIED, run.awaitCondition(new RunCondition.StepFinished("1"), BOUND).kind());
            var ended = run.awaitCondition(new RunCondition.Terminal(), BOUND);
            assertEquals(AwaitResult.Kind.SATISFIED, ended.kind());
            assertSame(run.await(BOUND), ended.terminal().orElseThrow());
            // a condition no hosted run can reach ends with the run, never with the bound
            assertEquals(AwaitResult.Kind.TERMINAL_FIRST, run.awaitCondition(new RunCondition.EndpointsPublished(), BOUND).kind());
            var events = run.events().after(0);
            assertEquals(new RunEvent.StateChanged(1, RunHandle.State.CREATED), events.get(0));
            assertEquals(new RunEvent.StateChanged(2, RunHandle.State.RUNNING), events.get(1));
            assertTrue(indexOf(events, RunEvent.StepChanged.class) < indexOf(events, RunEvent.Terminal.class));
            var last = events.get(events.size() - 1);
            assertInstanceOf(RunEvent.Terminal.class, last);
            assertEquals(last, run.events().next(last.sequence() - 1, SHORT).orElseThrow());
            assertTrue(run.events().next(last.sequence(), BOUND).isEmpty(), "nothing follows the terminal event, and the wait does not run out the bound");
        } finally {
            release.countDown();
            run.close();
        }
    }

    @Test void theEventWindowIsBoundedAndALostCursorIsNeverASilentSkip() throws Exception {
        var log = new RunEventLog(2);
        log.stateChanged(RunHandle.State.CREATED);
        log.stateChanged(RunHandle.State.RUNNING);
        log.barrierSignalled("a");
        log.barrierSignalled("b");
        assertEquals(List.of(new RunEvent.BarrierSignalled(3, "a"), new RunEvent.BarrierSignalled(4, "b")), log.after(2));
        var lost = assertThrows(RunEvents.ObservationLost.class, () -> log.after(1));
        assertEquals(1, lost.requestedAfter());
        assertEquals(3, lost.oldestRetained());
        assertThrows(RunEvents.ObservationLost.class, () -> log.next(0, SHORT));
        assertThrows(IllegalArgumentException.class, () -> log.after(5), "a cursor beyond the last event was never issued");
        assertThrows(IllegalArgumentException.class, () -> log.after(-1));
        assertEquals(List.of(), log.after(4));
        assertTrue(log.next(4, SHORT).isEmpty(), "no event yet: a timeout, not a statement about the run");
        log.checkpointArrived("cut");
        assertEquals(Optional.of(new RunEvent.CheckpointArrived(5, "cut")), log.next(4, BOUND));
        // the facts a condition rests on outlive the window
        log.endpointsPublished(List.of("a:1"));
        log.barrierSignalled("c");
        log.barrierSignalled("d");
        assertEquals(AwaitResult.Kind.SATISFIED, log.await(new RunCondition.CheckpointArrived("cut"), BOUND).kind());
        assertEquals(AwaitResult.Kind.SATISFIED, log.await(new RunCondition.EndpointsPublished(), BOUND).kind());
        assertEquals(Optional.of(List.of("a:1")), log.endpoints());
    }

    @Test void aWaitThatEndsBecauseTheRunEndedAfterCancellationWasRequestedReportsCancellationInEitherOrder() throws Exception {
        // C225, driven in an explicit order on the log itself: both facts hold before the waiter looks, so what it reports cannot depend on timing.
        var failedAfterCancel = new RunEventLog();
        failedAfterCancel.cancelRequested();
        failedAfterCancel.terminal(new RunHandle.Result<WorkloadObservations>(new ScenarioResult(
                new ScenarioOutcome.Failed(FailureReason.DEADLINE_EXCEEDED, List.of(), "ended by its own deadline"), Optional.empty()),
                Optional.empty(), Optional.empty(), TestProvenance.of()));
        assertEquals(AwaitResult.Kind.CANCELLED, failedAfterCancel.await(new RunCondition.CheckpointResumed("cut"), BOUND).kind(),
                "cancellation was requested for the run before it ended: it is the reason, not the end");
        var cancelledOutcome = new RunEventLog();
        cancelledOutcome.cancelRequested();
        cancelledOutcome.terminal(new RunHandle.Result<WorkloadObservations>(new ScenarioResult(
                new ScenarioOutcome.Cancelled("cancelled", List.of()), Optional.empty()), Optional.empty(), Optional.empty(), TestProvenance.of()));
        assertEquals(AwaitResult.Kind.CANCELLED, cancelledOutcome.await(new RunCondition.CheckpointResumed("cut"), BOUND).kind());
        var endedOnItsOwn = new RunEventLog();
        endedOnItsOwn.terminal(new RunHandle.Result<WorkloadObservations>(new ScenarioResult(
                new ScenarioOutcome.Failed(FailureReason.DEADLINE_EXCEEDED, List.of(), "ended by its own deadline"), Optional.empty()),
                Optional.empty(), Optional.empty(), TestProvenance.of()));
        assertEquals(AwaitResult.Kind.TERMINAL_FIRST, endedOnItsOwn.await(new RunCondition.CheckpointResumed("cut"), BOUND).kind(),
                "no cancellation was requested: the run's own end");
    }
}
