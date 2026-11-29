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
}
