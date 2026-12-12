// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.in.AwaitQuery;
import studio.goodlabs.kafka.kestrel.application.port.in.Awaited;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterHandle;
import studio.goodlabs.kafka.kestrel.application.port.in.EventMatch;
import studio.goodlabs.kafka.kestrel.application.port.in.FinishedTrace;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityRegistry;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterRequest;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource;
import studio.goodlabs.kafka.kestrel.determinism.VirtualWaits;

/**
 * ADR-0014 amendment P1 to P4, as acceptance scenarios over the handle: one canonical await by position, and a
 * trace finisher that is evidence and never a verdict. The cluster is the scripted double, which records events
 * with a gap-free sequence and delivers them late from another thread.
 */
class ClusterHandleAwaitFinishTest {

    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7));
    private static final Duration LONG = Duration.ofSeconds(10);
    private static final Duration DRAIN = Duration.ofMillis(400);

    private final ScriptedCluster cluster = new ScriptedCluster();
    private final ExecutorService threads = Executors.newCachedThreadPool();
    /** Every wait of the handle and every latency of the backend is on this time: it moves only when a test advances it. */
    private final ManualTimeSource time = new ManualTimeSource();
    private ClusterHandle handle;

    @BeforeEach
    void virtualTime() {
        cluster.useTime(time);
        cluster.deliveryLagMillis = 0;
    }

    private ClusterHandle open() {
        handle = new ClusterOpeningService(cluster, CompatibilityRegistry.knowingNothing(), DRAIN, time)
                .open(ClusterRequest.of(SPEC))
                .opened()
                .orElseThrow();
        return handle;
    }

    private ScriptedCluster.Session session() {
        return cluster.only();
    }

    @AfterEach
    void release() {
        threads.shutdownNow();
        try {
            if (handle != null) {
                handle.close();
            }
        } catch (RuntimeException ignored) {
            // a test that made close fail releases the session itself
        }
        cluster.failClose = false;
        for (ScriptedCluster.Session s : cluster.sessions) {
            s.close();
        }
        VirtualWaits.assertQuiescent(threads, time);
    }

    private static AwaitQuery fromStartOf(EventMatch.Type type) {
        return AwaitQuery.fromStart(EventMatch.ofType(type));
    }

    // ---- finish --------------------------------------------------------------------------------

    @Test
    void givenABackendThatEstablishesASubscriptionLate_whenTheTraceIsFinished_thenTheClusterIsNotClosedUntilTheSubscriptionIsEstablished()
            throws Exception {
        open();
        session().request(KnownKafkaIds.PRODUCE, "t", 0);
        cluster.subscribeLatencyMillis = 300; // the subscription is registered long after the call that asked for it returned
        long start = time.nanoTime();

        Future<FinishedTrace> finishing = VirtualWaits.start(handle::finish);
        time.awaitWaiterWithDeadline(start + Duration.ofMillis(300).toNanos()); // the backend's own 300 ms before it registers
        assertThat(session().isClosed()).as("nothing is released while the subscription is not yet established").isFalse();
        time.advance(Duration.ofMillis(300));
        FinishedTrace finished = VirtualWaits.get(finishing);

        assertThat(finished).as("a subscription that the backend registered after the close would be answered NotFound")
                .isInstanceOfSatisfying(FinishedTrace.Complete.class,
                        complete -> assertThat(complete.trace().events()).hasSize(1));
    }

    // ---- await -----------------------------------------------------------------------------

    @Test
    void givenAnEventThatAlreadyHappened_whenAwaitStartsLate_thenItStillMatchesFromThePosition() {
        open();
        session().request(KnownKafkaIds.PRODUCE, "t", 0);

        Awaited result = handle.events().await(fromStartOf(EventMatch.Type.REQUEST_OBSERVED), LONG);

        assertThat(result).isInstanceOfSatisfying(Awaited.Matched.class, matched -> {
            assertThat(matched.event()).isInstanceOf(ScenarioEvent.RequestObserved.class);
            assertThat(matched.at()).isEqualTo(ReplayPosition.from(matched.event().sequence()));
        });
    }

    @Test
    void givenNoEventYet_whenItArrivesDuringTheWait_thenAwaitReturnsIt() throws Exception {
        open();
        long start = time.nanoTime();
        Future<Awaited> pending = VirtualWaits.start(() -> handle.events().await(fromStartOf(EventMatch.Type.REQUEST_OBSERVED), LONG));
        time.awaitWaiterWithDeadline(start + LONG.toNanos()); // the await is blocked, with its own bound
        session().request(KnownKafkaIds.PRODUCE, "t", 0);

        assertThat(VirtualWaits.get(pending)).isInstanceOf(Awaited.Matched.class);
    }

    @Test
    void givenAPositionPastTheEarlierEvents_whenAwaitStarts_thenOnlyLaterEventsCount() throws Exception {
        open();
        session().request(KnownKafkaIds.PRODUCE, "t", 0);
        long next = session().recordedEvents().size() + 1L;

        Awaited result = VirtualWaits.endingExactlyAt(time, Duration.ofMillis(200), () -> handle.events()
                .await(new AwaitQuery(ReplayPosition.from(next), EventMatch.ofType(EventMatch.Type.REQUEST_OBSERVED)),
                        Duration.ofMillis(200)));

        assertThat(result).as("the earlier request is before the position").isInstanceOf(Awaited.TimedOut.class);
    }

    @Test
    void givenNothingMatches_whenTheBoundPasses_thenTimedOutSaysNothingAboutAbsence() throws Exception {
        open();
        session().request(KnownKafkaIds.PRODUCE, "t", 0);

        // The backend replays the recorded event to the subscription before the await starts waiting, so the wait has looked at it
        // before its time is up and nothing delivered later can wake it while the bound is measured.
        cluster.replayInline = true;
        Awaited result = VirtualWaits.endingExactlyAt(time, Duration.ofMillis(200),
                () -> handle.events().await(fromStartOf(EventMatch.Type.FAULT_APPLIED), Duration.ofMillis(200)));

        assertThat(result).isInstanceOfSatisfying(Awaited.TimedOut.class, timedOut ->
                assertThat(timedOut.lastObserved())
                        .as("the position after the last event it looked at, where a later wait resumes")
                        .isEqualTo(ReplayPosition.from(session().recordedEvents().size() + 1L)));
    }

    @Test
    void givenTheBackendNoLongerRetainsAnEvent_whenAwaitNeedsIt_thenLostNeverTimedOut() {
        open();
        session().request(KnownKafkaIds.PRODUCE, "t", 0);
        cluster.loseAfter = 1;
        session().request(KnownKafkaIds.PRODUCE, "t", 0);

        Awaited result = handle.events().await(fromStartOf(EventMatch.Type.FAULT_APPLIED), LONG);

        assertThat(result).isInstanceOf(Awaited.Lost.class);
    }

    @Test
    void givenAGapInTheStream_whenAwaitReadsIt_thenTheEvidenceIsLostNotSkipped() {
        open();
        cluster.gapAt = 2;
        session().request(KnownKafkaIds.PRODUCE, "t", 0);
        session().request(KnownKafkaIds.PRODUCE, "t", 0);

        Awaited result = handle.events().await(fromStartOf(EventMatch.Type.FAULT_APPLIED), LONG);

        assertThat(result).isInstanceOf(Awaited.Lost.class);
    }

    @Test
    void givenAClosedHandle_whenAwaitStarts_thenItThrowsClosed() {
        open();
        handle.close();

        assertThatThrownBy(() -> handle.events().await(fromStartOf(EventMatch.Type.REQUEST_OBSERVED), LONG))
                .isInstanceOf(BackendError.Closed.class);
    }

    @Test
    void givenAWaitInFlight_whenTheHandleCloses_thenItReturnsClosedWithAPosition() throws Exception {
        open();
        long start = time.nanoTime();
        Future<Awaited> pending = VirtualWaits.start(() -> handle.events().await(fromStartOf(EventMatch.Type.FAULT_APPLIED), LONG));
        time.awaitWaiterWithDeadline(start + LONG.toNanos());
        handle.close();

        assertThat(VirtualWaits.get(pending)).isInstanceOf(Awaited.Closed.class);
    }

    @Test
    void givenAWaitInFlight_whenTheCallerIsInterrupted_thenItIsCancelledAndTheFlagSurvives() throws Exception {
        open();
        long start = time.nanoTime();
        Future<Boolean> pending = threads.submit(() -> {
            try {
                handle.events().await(fromStartOf(EventMatch.Type.FAULT_APPLIED), LONG);
                return false;
            } catch (BackendError.Cancelled e) {
                return Thread.currentThread().isInterrupted();
            }
        });
        time.awaitWaiterWithDeadline(start + LONG.toNanos()); // blocked in the await: the interrupt cancels a wait, not a start
        threads.shutdownNow();

        assertThat(pending.get(10, TimeUnit.SECONDS)).as("cancelled, with the interrupt flag kept").isTrue();
    }

    @Test
    void anAwaitNeedsAPositiveBound() {
        open();

        assertThatThrownBy(() -> handle.events().await(fromStartOf(EventMatch.Type.RULE_ARMED), Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void theClosedVocabularyFiltersByTypeRequestRuleCauseAndApi() {
        open();
        session().request(KnownKafkaIds.PRODUCE, "t", 0);
        ScenarioEvent.RequestObserved observed = (ScenarioEvent.RequestObserved) session().recordedEvents().get(0);

        assertThat(EventMatch.ofType(EventMatch.Type.REQUEST_OBSERVED).withRequest(observed.requestId()).matches(observed))
                .isTrue();
        assertThat(EventMatch.ofType(EventMatch.Type.FAULT_APPLIED).matches(observed)).isFalse();
        assertThat(EventMatch.any().withApi(KnownKafkaIds.PRODUCE).matches(observed)).isTrue();
        assertThat(EventMatch.any().withApi(KnownKafkaIds.FETCH).matches(observed)).isFalse();
        assertThat(EventMatch.any().withCausedBy(observed.eventId()).matches(observed)).isFalse();
    }

    // ---- finish ----------------------------------------------------------------------------

    @Test
    void givenAnOpenHandle_whenFinishIsCalled_thenTheSessionIsReleasedAndTheTraceIsComplete() {
        open();
        session().request(KnownKafkaIds.PRODUCE, "t", 0);
        int events = session().recordedEvents().size();

        FinishedTrace finished = handle.finish();

        assertThat(cluster.closes.get()).isEqualTo(1);
        assertThat(finished).isInstanceOfSatisfying(FinishedTrace.Complete.class, complete -> {
            assertThat(complete.trace().complete()).isTrue();
            assertThat(complete.trace().events()).hasSize(events);
            assertThat(complete.trace().events().get(0).sequence()).isEqualTo(1);
        });
    }

    @Test
    void givenFinishWasCalled_whenItIsCalledAgain_thenTheSameResultComesBackAndNothingClosesTwice() {
        open();
        session().request(KnownKafkaIds.PRODUCE, "t", 0);

        FinishedTrace first = handle.finish();
        FinishedTrace second = handle.finish();

        assertThat(second).isSameAs(first);
        assertThat(cluster.closes.get()).isEqualTo(1);
    }

    @Test
    void givenAPlainClose_whenFinishIsCalled_thenItCannotClaimCompleteness() {
        open();
        session().request(KnownKafkaIds.PRODUCE, "t", 0);
        handle.close();

        FinishedTrace finished = handle.finish();

        assertThat(finished).isInstanceOfSatisfying(FinishedTrace.Incomplete.class, incomplete ->
                assertThat(incomplete.reason()).isEqualTo(FinishedTrace.Reason.CLOSED_BEFORE_FINISH));
    }

    @Test
    void givenTheBackendLostAnEvent_whenFinishDrains_thenTheTraceIsIncompleteLostWithItsPrefix() {
        open();
        session().request(KnownKafkaIds.PRODUCE, "t", 0);
        session().request(KnownKafkaIds.PRODUCE, "t", 0);
        cluster.loseAfter = 1;

        FinishedTrace finished = handle.finish();

        assertThat(finished).isInstanceOfSatisfying(FinishedTrace.Incomplete.class, incomplete -> {
            assertThat(incomplete.reason()).isEqualTo(FinishedTrace.Reason.LOST);
            assertThat(incomplete.prefix()).hasSize(1);
        });
    }

    @Test
    void givenAGapInTheStream_whenFinishDrains_thenTheTraceIsIncompleteGap() {
        open();
        cluster.gapAt = 2;
        session().request(KnownKafkaIds.PRODUCE, "t", 0);
        session().request(KnownKafkaIds.PRODUCE, "t", 0);

        FinishedTrace finished = handle.finish();

        assertThat(finished).isInstanceOfSatisfying(FinishedTrace.Incomplete.class, incomplete ->
                assertThat(incomplete.reason()).isEqualTo(FinishedTrace.Reason.GAP));
    }

    @Test
    void givenAStreamThatNeverCompletes_whenFinishDrains_thenItIsNoCompletionNeverComplete() throws Exception {
        open();
        session().request(KnownKafkaIds.PRODUCE, "t", 0);
        cluster.neverComplete = true;

        FinishedTrace finished = VirtualWaits.endingExactlyAt(time, DRAIN, handle::finish);

        assertThat(finished).isInstanceOfSatisfying(FinishedTrace.Incomplete.class, incomplete ->
                assertThat(incomplete.reason()).isEqualTo(FinishedTrace.Reason.NO_COMPLETION));
    }

    @Test
    void givenACloseThatFails_whenFinishIsCalled_thenItThrowsAndTheHandleStaysOpenForAnotherTry() {
        open();
        session().request(KnownKafkaIds.PRODUCE, "t", 0);
        cluster.failClose = true;

        assertThatThrownBy(() -> handle.finish()).isInstanceOf(BackendError.TransportFailure.class);

        cluster.failClose = false;
        assertThat(handle.finish()).as("the failed attempt recorded nothing").isInstanceOf(FinishedTrace.Complete.class);
        assertThat(cluster.closes.get()).isEqualTo(1);
    }

    @Test
    void givenASubscriptionThatCannotStart_whenFinishIsCalled_thenTheClusterIsNotReleased() {
        open();
        cluster.failSubscribe = true;

        assertThatThrownBy(() -> handle.finish()).isInstanceOf(IllegalStateException.class);

        assertThat(cluster.closes.get()).as("nothing is released before the recording subscription exists").isZero();
        assertThat(session().isClosed()).isFalse();
    }

    @Test
    void givenACallerInterruptedWhileDraining_whenFinishReturns_thenItIsIncompleteCancelledAndTheFlagSurvives() throws Exception {
        open();
        session().request(KnownKafkaIds.PRODUCE, "t", 0);
        cluster.neverComplete = true;
        Duration drain = Duration.ofMinutes(5);
        ClusterHandle slow = new ClusterOpeningService(cluster, CompatibilityRegistry.knowingNothing(), drain, time)
                .open(ClusterRequest.of(SPEC))
                .opened()
                .orElseThrow();
        long start = time.nanoTime();
        Future<Object[]> pending = threads.submit(() -> {
            FinishedTrace finished = slow.finish();
            return new Object[] {finished, Thread.currentThread().isInterrupted()};
        });
        time.awaitWaiterWithDeadline(start + drain.toNanos()); // draining: the backend never completes the trace
        threads.shutdownNow();

        Object[] result = pending.get(10, TimeUnit.SECONDS);
        assertThat(result[0]).isInstanceOfSatisfying(FinishedTrace.Incomplete.class, incomplete ->
                assertThat(incomplete.reason()).isEqualTo(FinishedTrace.Reason.CANCELLED));
        assertThat(result[1]).isEqualTo(true);
    }

    @Test
    void finishClassifiesNoOutcomeAndRunsNoAssertion_itReturnsEvidenceOnly() {
        open();

        FinishedTrace finished = handle.finish();

        assertThat(finished).isInstanceOfAny(FinishedTrace.Complete.class, FinishedTrace.Incomplete.class);
        assertThat(FinishedTrace.class.getPermittedSubclasses()).hasSize(2);
    }

    @Test
    void aHandleWithNoFinisherOrAwaitThrowsCapabilityMissingRatherThanDoingNothing() {
        ClusterHandle bare = new ClusterHandle() {
            public studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSessionId id() {
                return null;
            }

            public studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints bootstrapEndpoints() {
                return null;
            }

            public studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities capabilities() {
                return null;
            }

            public java.util.Optional<studio.goodlabs.kafka.kestrel.domain.compatibility.ClusterCompatibility> compatibility() {
                return java.util.Optional.empty();
            }

            public studio.goodlabs.kafka.kestrel.application.port.in.FaultLifecycle faults() {
                return null;
            }

            public studio.goodlabs.kafka.kestrel.application.port.in.ClusterSpi spi() {
                return null;
            }

            public studio.goodlabs.kafka.kestrel.application.port.out.ClusterMutationPort mutations() {
                return null;
            }

            public studio.goodlabs.kafka.kestrel.application.port.out.ClusterObservationPort observations() {
                return null;
            }

            public void close() {}
        };

        assertThatThrownBy(bare::events).isInstanceOf(BackendError.CapabilityMissing.class);
        assertThatThrownBy(bare::finish).isInstanceOf(BackendError.CapabilityMissing.class);
    }
}
