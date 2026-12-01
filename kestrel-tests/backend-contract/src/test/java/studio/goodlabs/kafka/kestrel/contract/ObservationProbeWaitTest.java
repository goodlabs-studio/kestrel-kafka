// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource;
import studio.goodlabs.kafka.kestrel.domain.event.HoldCause;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/**
 * An observation wait ends with what it waits for or with its real-time watchdog, never because the backend happens to be idle:
 * a correct double that is momentarily quiet is waiting for what another actor, or a controlled clock, is about to cause.
 */
class ObservationProbeWaitTest {

    private static final Duration WATCHDOG = Duration.ofSeconds(10);
    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("contract-topic", 1)), KafkaTarget.of(3, 7));

    private final java.util.List<Thread> threads = new java.util.concurrent.CopyOnWriteArrayList<>();

    @AfterEach
    void noThreadOutlivesTheTest() throws InterruptedException {
        for (Thread thread : threads) {
            thread.interrupt();
            thread.join(WATCHDOG.toMillis());
            assertThat(thread.isAlive()).as("%s ended", thread.getName()).isFalse();
        }
    }

    private Thread start(String name, Runnable body) {
        Thread thread = new Thread(body, name);
        threads.add(thread);
        thread.start();
        return thread;
    }

    private static void awaitBlocked(Thread thread) {
        long deadline = System.nanoTime() + WATCHDOG.toNanos();
        while (thread.getState() != Thread.State.WAITING && thread.getState() != Thread.State.TIMED_WAITING) {
            if (!thread.isAlive() || System.nanoTime() > deadline) {
                throw new AssertionError(thread.getName() + " was expected to be blocked in a wait; it is " + thread.getState());
            }
            Thread.onSpinWait();
        }
    }

    private static ObservingBackend flawless() {
        return new ObservingBackend(ObservingBackend.ALL_OBSERVATION, 64, ObservingBackend.Flaw.NONE);
    }

    /**
     * A double that is only idle waits for what another actor is about to cause: the wait is still blocked while nothing is
     * recorded, and ends with the event when it is. (A double that concluded whenever it was idle would have returned empty at once.)
     */
    @Test
    void aFlawlessDoubleThatIsIdleKeepsWaitingAndSeesTheEventAnotherActorCauses() throws Exception {
        ObservingBackend backend = flawless();
        try (ClusterSession session = backend.start(SPEC)) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());
            AtomicReference<Optional<ScenarioEvent.RequestObserved>> found = new AtomicReference<>();
            Thread waiter = start("waiter", () -> found.set(probe.awaitFirst(ScenarioEvent.RequestObserved.class, WATCHDOG)));
            awaitBlocked(waiter);
            assertThat(waiter.isAlive()).as("idle is not completion: the wait goes on").isTrue();

            backend.traffic().sendRequest(session); // the other actor's stimulus
            waiter.join(WATCHDOG.toMillis());
            assertThat(waiter.isAlive()).isFalse();
            assertThat(found.get()).as("the late event is seen").isPresent();
        }
    }

    /**
     * A timed hold on a controlled clock: the event that resolves it is caused by the clock reaching the bound, which the test
     * advances only after the waiter is blocked. The wait stays blocked while the clock does not move and ends with the
     * {@code BOUND_EXPIRED} resolution when it does.
     */
    @Test
    void aWaitOnAControlledClockEndsWithTheEventTheAdvanceCauses() throws Exception {
        Duration bound = Duration.ofSeconds(30);
        ManualTimeSource time = new ManualTimeSource();
        java.util.Set<studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId> advertised = new java.util.HashSet<>(ObservingBackend.ALL_CAPABILITIES);
        ObservingBackend backend = new ObservingBackend(advertised, 64, ObservingBackend.Flaw.NONE).withVirtualTime(time);
        FaultRule rule = new FaultRule(
                new RuleId("timed-hold"),
                RequestSelector.of(KnownKafkaIds.PRODUCE, "contract-topic", 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                RequestPhase.BEFORE_APPLY,
                RuleAction.HoldRequest.after(bound));
        try (ClusterSession session = backend.start(SPEC)) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());
            session.faults().arm(rule);
            HoldTraffic traffic = backend.holdTraffic();
            traffic.start(session, HoldTraffic.Api.PRODUCE);
            assertThat(probe.awaitFirst(ScenarioEvent.FaultApplied.class, WATCHDOG)).as("the hold is established").isPresent();

            AtomicReference<Optional<ScenarioEvent.RequestHoldResolved>> found = new AtomicReference<>();
            Thread waiter = start("waiter", () -> found.set(probe.awaitFirst(ScenarioEvent.RequestHoldResolved.class, WATCHDOG)));
            awaitBlocked(waiter);
            time.advance(bound.minusMillis(1));
            awaitBlocked(waiter);
            assertThat(waiter.isAlive()).as("the clock is a millisecond short of the bound: nothing is resolved yet").isTrue();

            time.advance(Duration.ofMillis(1));
            waiter.join(WATCHDOG.toMillis());
            assertThat(waiter.isAlive()).isFalse();
            assertThat(found.get()).isPresent();
            assertThat(found.get().get().cause()).isEqualTo(HoldCause.BOUND_EXPIRED);
        }
        backend.assertNoOutstandingVirtualWork();
    }

    private static ScenarioEvent armed(long sequence) {
        return new ScenarioEvent.RuleArmed(
                new studio.goodlabs.kafka.kestrel.domain.event.EventId("e" + sequence), sequence, java.time.Instant.EPOCH,
                new RuleId("r"), Optional.empty());
    }

    /**
     * The logical deadline of a wait on a controlled clock is met exactly at its bound: one nanosecond short, the wait is still
     * blocked in the wait for exactly that deadline; at the bound it ends, reporting the absence of what it waited for. An hour
     * of logical time passes without an hour of real time, and the test never waits for any of it.
     */
    @Test
    void aLogicalDeadlineEndsTheWaitExactlyAtItsBoundWithoutRealElapsedTime() throws Exception {
        Duration bound = Duration.ofHours(1);
        ManualTimeSource time = new ManualTimeSource();
        ObservationProbe probe = ObservationProbe.unattached(Long.MAX_VALUE, time);
        long start = time.nanoTime();
        AtomicReference<Boolean> arrived = new AtomicReference<>();
        Thread waiter = start("waiter", () -> arrived.set(probe.awaitEvents(1, bound)));

        time.awaitWaiterWithDeadline(start + bound.toNanos());
        time.advance(bound.minusNanos(1));
        time.awaitWaiterWithDeadline(start + bound.toNanos());
        assertThat(waiter.isAlive()).as("one nanosecond before the bound the wait is still blocked in the wait for it").isTrue();

        time.advance(Duration.ofNanos(1));
        waiter.join(WATCHDOG.toMillis());
        assertThat(waiter.isAlive()).isFalse();
        assertThat(arrived.get()).as("the bound passed with nothing delivered: false, never taken for success").isFalse();
        time.assertNoOutstandingWork();
    }

    /** An event that is delivered before the bound ends the wait with the event, and the clock is never asked to move. */
    @Test
    void anEventDeliveredBeforeTheLogicalBoundEndsTheWaitWithTheEvent() throws Exception {
        ManualTimeSource time = new ManualTimeSource();
        ObservationProbe probe = ObservationProbe.unattached(Long.MAX_VALUE, time);
        long start = time.nanoTime();
        AtomicReference<Boolean> arrived = new AtomicReference<>();
        Thread waiter = start("waiter", () -> arrived.set(probe.awaitEvents(1, Duration.ofSeconds(30))));
        time.awaitWaiterWithDeadline(start + Duration.ofSeconds(30).toNanos());

        probe.onNext(armed(1));
        waiter.join(WATCHDOG.toMillis());
        assertThat(arrived.get()).isTrue();
        assertThat(time.nanoTime()).as("nothing advanced the clock").isEqualTo(start);
        time.assertNoOutstandingWork();
    }

    /**
     * Incomplete evidence is never a pass: with one of the two events delivered, every way of waiting for the second (by count, by
     * sequence, by condition, by end of stream) reports false once its bound has passed, and an ended stream that fell short is
     * not a pass either.
     */
    @Test
    void incompleteEvidenceCannotReportAFalsePass() throws Exception {
        Duration bound = Duration.ofSeconds(30);
        ManualTimeSource time = new ManualTimeSource();
        ObservationProbe probe = ObservationProbe.unattached(Long.MAX_VALUE, time);
        long start = time.nanoTime();
        probe.onNext(armed(1));
        AtomicReference<Boolean> byCount = new AtomicReference<>();
        AtomicReference<Boolean> bySequence = new AtomicReference<>();
        AtomicReference<Boolean> byCondition = new AtomicReference<>();
        AtomicReference<Boolean> byEnd = new AtomicReference<>();
        Thread a = start("by-count", () -> byCount.set(probe.awaitEvents(2, bound)));
        Thread b = start("by-sequence", () -> bySequence.set(probe.awaitSequence(2, bound)));
        Thread c = start("by-condition", () -> byCondition.set(probe.awaitMatching(events -> events.size() >= 2, bound)));
        Thread d = start("by-end", () -> byEnd.set(probe.awaitEnd(bound)));
        time.awaitWaiters(4);

        time.advance(bound);
        for (Thread thread : List.of(a, b, c, d)) {
            thread.join(WATCHDOG.toMillis());
            assertThat(thread.isAlive()).as(thread.getName()).isFalse();
        }
        assertThat(List.of(byCount.get(), bySequence.get(), byCondition.get(), byEnd.get())).containsOnly(false);
        assertThat(time.nanoTime() - start).isEqualTo(bound.toNanos());

        probe.onComplete(); // a stream that ended short of the evidence is still not the evidence
        assertThat(probe.awaitEvents(2, bound)).isFalse();
        assertThat(probe.awaitSequence(2, bound)).isFalse();
        time.assertNoOutstandingWork();
    }

    /**
     * Nothing concludes a wait on a controlled clock that nobody advances (broken synchronization): the independent real-time
     * watchdog stops it. It is an infrastructure failure of its own type, never an {@link AssertionError} that could be taken for
     * a contract assertion, and it never reports absence: the logical deadline was not reached.
     */
    @Test
    void aWaitThatNothingConcludesIsStoppedByTheIndependentRealTimeWatchdog() throws Exception {
        ManualTimeSource time = new ManualTimeSource();
        ObservationProbe probe = ObservationProbe.unattached(Long.MAX_VALUE, time, Duration.ofMillis(200));
        long start = time.nanoTime();
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        Thread waiter = start("waiter", () -> {
            try {
                probe.awaitEvents(1, Duration.ofMillis(50));
            } catch (Throwable t) {
                thrown.set(t);
            }
        });

        waiter.join(WATCHDOG.toMillis());
        assertThat(waiter.isAlive()).isFalse();
        assertThat(thrown.get()).isInstanceOf(ObservationProbe.WatchdogExpired.class).isNotInstanceOf(AssertionError.class);
        assertThat(time.nanoTime()).as("the logical deadline was never reached").isEqualTo(start);
        time.assertNoOutstandingWork();
    }

    @Test
    void oneWatchdogFailureCannotPoisonTheNextWait() throws Exception {
        ManualTimeSource time = new ManualTimeSource();
        ObservationProbe probe = ObservationProbe.unattached(Long.MAX_VALUE, time, Duration.ofMillis(100));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> probe.awaitEvents(1, Duration.ofMillis(10)))
                .isInstanceOf(ObservationProbe.WatchdogExpired.class);
        Duration bound = Duration.ofSeconds(5);
        AtomicReference<Boolean> found = new AtomicReference<>();
        Thread waiter = start("second-wait", () -> found.set(probe.awaitEvents(1, bound)));
        try {
            time.awaitWaiterWithDeadline(time.nanoTime() + bound.toNanos());
            time.advance(bound);
            waiter.join(WATCHDOG.toMillis());
            assertThat(waiter.isAlive()).isFalse();
            assertThat(found.get()).isFalse();
        } finally {
            waiter.interrupt();
            waiter.join(WATCHDOG.toMillis());
        }
        time.assertNoOutstandingWork();
    }

}
