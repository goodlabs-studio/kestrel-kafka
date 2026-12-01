// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import java.util.ArrayList;
import java.util.List;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/**
 * Required of a backend that advertises {@link CoreCapabilities#OBSERVATION} (ADR-0006): a
 * recorder with a gap-free sequence that starts at 1, strict replay, a live position, and a loss
 * that fails only the affected subscription and is never concealed. Skipped only when the
 * capability is not advertised.
 *
 * <p>Observation is independent of fault injection, so these tests cause events with whatever the
 * backend's test class supplies (ordinary traffic, or armed rules as a fallback) and say nothing
 * about which event types arise. A <em>witness</em> subscriber, which the test keeps current by
 * waiting for it after every stimulus, supplies what was recorded, so no test assumes delivery is
 * synchronous: a subscriber that is not kept current may legitimately lose events, and only the
 * subscribers a test deliberately holds back are expected to.
 */
public interface ObservationContract extends ObservationFixture {

    private ObservationProbe witness(ClusterSession session) {
        return ObservationProbe.subscribe(session, ReplayPosition.startOfSession());
    }

    private static List<Long> sequences(List<ScenarioEvent> events) {
        return events.stream().map(ScenarioEvent::sequence).toList();
    }

    @Test
    default void armReturnsTheCursorOfExactlyItsRuleArmedEvent() {
        assumeAdvertised(CoreCapabilities.OBSERVATION);
        assumeAdvertised(CoreCapabilities.FAULT_ARMING);

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ArmedRule armed = session.faults().arm(ContractSamples.faultRule("rule-1"));

            assertThat(armed.replayCursor())
                    .as("observation is negotiated, so arm must return the RuleArmed sequence")
                    .isPresent();
            ObservationProbe probe =
                    ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));
            assertThat(probe.awaitEvents(1, observationTimeout())).isTrue();
            ScenarioEvent first = probe.events().get(0);
            assertThat(first).isInstanceOf(ScenarioEvent.RuleArmed.class);
            assertThat(first.sequence()).isEqualTo(armed.replayCursor().getAsLong());
            assertThat(((ScenarioEvent.RuleArmed) first).ruleId()).isEqualTo(armed.id());
        }
    }

    @Test
    default void sequencesStartAtOneAreGapFreeAndStrictlyIncreasing() {
        assumeAdvertised(CoreCapabilities.OBSERVATION);

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe witness = witness(session);
            long last = stimulate(session, witness, 5);

            List<Long> sequences = sequences(catchUp(witness, last));
            assertThat(sequences).hasSize((int) last);
            for (int i = 0; i < sequences.size(); i++) {
                assertThat(sequences.get(i)).isEqualTo(i + 1L);
            }
        }
    }

    @Test
    default void aLateSubscriberReplaysExactlyWhatWasRecordedBeforeItSubscribed() {
        assumeAdvertised(CoreCapabilities.OBSERVATION);

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe witness = witness(session);
            long last = stimulate(session, witness, 3);
            List<ScenarioEvent> recorded = catchUp(witness, last);

            ObservationProbe late = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());

            assertThat(catchUp(late, last)).isEqualTo(recorded);
        }
    }

    @Test
    default void aLiveSubscriptionSeesOnlyWhatIsRecordedAfterItWasEstablished() {
        assumeAdvertised(CoreCapabilities.OBSERVATION);

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe witness = witness(session);
            long before = stimulate(session, witness, 2);
            int seenBefore = catchUp(witness, before).size();

            ObservationProbe live = ObservationProbe.subscribe(session, ReplayPosition.live());
            long last = stimulate(session, witness, 2);
            List<ScenarioEvent> all = catchUp(witness, last);
            List<ScenarioEvent> after = all.subList(seenBefore, all.size());

            assertThat(catchUp(live, last)).isEqualTo(after);
        }
    }

    @Test
    default void anEvictedPositionFailsAtOnceAndNeverStartsFromTheOldestRetained() {
        assumeAdvertised(CoreCapabilities.OBSERVATION);

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe witness = witness(session);
            stimulate(session, witness, observationRetention() + 1);

            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());

            assertThat(probe.awaitEnd(observationTimeout())).isTrue();
            assertThat(probe.events()).as("nothing is delivered from a position that was evicted").isEmpty();
            assertThat(probe.error().orElseThrow(() -> new AssertionError("the subscription did not fail")))
                    .isInstanceOfSatisfying(BackendError.ObservationLost.class, lost -> {
                        assertThat(lost.requested()).isEqualTo(1);
                        assertThat(lost.oldestRetained()).isGreaterThan(1);
                    });
        }
    }

    @Test
    default void aSubscriberThatFallsBehindFailsAtTheEvictedEventAndIsNeverHandedALaterOne() {
        assumeAdvertised(CoreCapabilities.OBSERVATION);

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe witness = witness(session);
            ObservationProbe lagging = ObservationProbe.subscribe(session, ReplayPosition.startOfSession(), 1);
            stimulate(session, witness, 1);
            assertThat(lagging.awaitEvents(1, observationTimeout())).isTrue();

            stimulate(session, witness, observationRetention() + 1);
            lagging.request(Long.MAX_VALUE);

            assertThat(lagging.awaitEnd(observationTimeout())).isTrue();
            List<Long> delivered = sequences(lagging.events());
            for (int i = 0; i < delivered.size(); i++) {
                assertThat(delivered.get(i)).as("no event is skipped").isEqualTo(i + 1L);
            }
            assertThat(lagging.error().orElseThrow(() -> new AssertionError("the subscription did not fail")))
                    .isInstanceOfSatisfying(BackendError.ObservationLost.class, lost ->
                            assertThat(lost.requested()).isEqualTo(delivered.size() + 1L));
        }
    }

    @Test
    default void aLossFailsOnlyTheAffectedSubscriptionNotOneThatKeptUp() {
        assumeAdvertised(CoreCapabilities.OBSERVATION);

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe current = witness(session);
            ObservationProbe lagging = ObservationProbe.subscribe(session, ReplayPosition.startOfSession(), 1);
            stimulate(session, current, 1);
            assertThat(lagging.awaitEvents(1, observationTimeout())).isTrue();
            stimulate(session, current, observationRetention() + 1);
            lagging.request(Long.MAX_VALUE);
            assertThat(lagging.awaitEnd(observationTimeout())).isTrue();
            assertThat(lagging.error()).containsInstanceOf(BackendError.ObservationLost.class);

            long last = stimulate(session, current, 1);
            catchUp(current, last);

            assertThat(current.error()).as("the subscriber that kept up is unaffected").isEmpty();
            List<Long> sequences = sequences(current.events());
            for (int i = 0; i < sequences.size(); i++) {
                assertThat(sequences.get(i)).isEqualTo(i + 1L);
            }
        }
    }

    @Test
    default void closingTheSessionDrainsWhatIsStillRetainedThenCompletes() {
        assumeAdvertised(CoreCapabilities.OBSERVATION);

        ClusterSession session = createBackend().start(sampleSpec());
        ObservationProbe witness = witness(session);
        ObservationProbe slow = ObservationProbe.subscribe(session, ReplayPosition.startOfSession(), 1);
        long last = stimulate(session, witness, 3);
        List<ScenarioEvent> recorded = catchUp(witness, last);
        assertThat(slow.awaitEvents(1, observationTimeout())).isTrue();

        session.close();
        slow.request(Long.MAX_VALUE);

        assertThat(slow.awaitEnd(observationTimeout())).isTrue();
        assertThat(witness.awaitEnd(observationTimeout())).isTrue();
        assertThat(slow.error()).isEmpty();
        assertThat(slow.completed()).isTrue();
        // Closing may itself record events (a backend that observes connections records them closed by
        // shutdown), so what is drained is everything recorded up to the end, not what was there before.
        assertThat(witness.events()).startsWith(recorded.toArray(ScenarioEvent[]::new));
        assertThat(slow.events()).isEqualTo(witness.events());
    }

    @Test
    default void aNormalCompletionNeverConcealsAGap() {
        assumeAdvertised(CoreCapabilities.OBSERVATION);

        ClusterSession session = createBackend().start(sampleSpec());
        ObservationProbe witness = witness(session);
        ObservationProbe slow = ObservationProbe.subscribe(session, ReplayPosition.startOfSession(), 1);
        stimulate(session, witness, 1);
        assertThat(slow.awaitEvents(1, observationTimeout())).isTrue();
        stimulate(session, witness, observationRetention() + 1);

        session.close();
        slow.request(Long.MAX_VALUE);

        assertThat(slow.awaitEnd(observationTimeout())).isTrue();
        assertThat(slow.completed()).as("closing must not complete a stream that missed events").isFalse();
        assertThat(slow.error()).containsInstanceOf(BackendError.ObservationLost.class);
    }

    /** How many live subscriptions the concurrency test opens: few, so it never presses a backend's limit on them. */
    int CONCURRENT_SUBSCRIPTIONS = 4;

    @Test
    default void subscribingWhileEventsAreRecordedConcurrentlyNeverShowsAGapOrADuplicate() throws InterruptedException {
        assumeAdvertised(CoreCapabilities.OBSERVATION);

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe witness = witness(session);
            int steps = 24;
            Duration timeout = observationTimeout();
            // A two-way handshake per subscription: the producer records some events and signals that it
            // has reached a gate; the test establishes a subscription and waits until the backend reports it
            // established; only then does the producer resume. So every subscription is established after
            // some recording and before more, however the threads are scheduled.
            CountDownLatch[] reached = new CountDownLatch[CONCURRENT_SUBSCRIPTIONS];
            CountDownLatch[] resumed = new CountDownLatch[CONCURRENT_SUBSCRIPTIONS];
            for (int i = 0; i < reached.length; i++) {
                reached[i] = new CountDownLatch(1);
                resumed[i] = new CountDownLatch(1);
            }
            AtomicReference<Throwable> producerFailure = new AtomicReference<>();
            AtomicReference<ObservationProbe> current = new AtomicReference<>();
            AtomicLong lastRecorded = new AtomicLong();
            long[] recordedAtGate = new long[CONCURRENT_SUBSCRIPTIONS];
            Thread producer = RunWaits.fork("observation-contract-producer", () -> {
                try {
                    int gate = 0;
                    for (int step = 0; step < steps; step++) {
                        if (step % 4 == 1 && gate < reached.length) {
                            recordedAtGate[gate] = lastRecorded.get();
                            reached[gate].countDown();
                            if (!RunWaits.await(resumed[gate], timeout.toNanos(), java.util.concurrent.TimeUnit.NANOSECONDS)) {
                                throw new AssertionError("the subscription was never established");
                            }
                            gate++;
                        }
                        long boundary = produceOne(session, step);
                        lastRecorded.set(boundary);
                        // One subscriber is kept demonstrably current, so continuity is really exercised.
                        ObservationProbe keptCurrent = current.get();
                        if (keptCurrent != null) {
                            keptCurrent.awaitSequence(boundary, timeout);
                        }
                    }
                } catch (Throwable t) {
                    producerFailure.set(t);
                }
            });
            List<ObservationProbe> live = new ArrayList<>();
            try {
                for (int i = 0; i < CONCURRENT_SUBSCRIPTIONS; i++) {
                    assertThat(RunWaits.await(reached[i], timeout.toNanos(), java.util.concurrent.TimeUnit.NANOSECONDS))
                            .as("the producer reached gate %d", i)
                            .isTrue();
                    ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());
                    assertThat(probe.awaitSubscribed(timeout)).as("subscription %d was established", i).isTrue();
                    live.add(probe);
                    current.compareAndSet(null, probe);
                    resumed[i].countDown();
                }
            } finally {
                // However the test ends, the producer is never left waiting.
                for (CountDownLatch gate : resumed) {
                    gate.countDown();
                }
                try {
                    RunWaits.join(producer, timeout.toMillis());
                    if (producer.isAlive()) {
                        throw new IllegalStateException("the producer did not finish within " + timeout);
                    }
                } finally {
                    if (producer.isAlive()) producer.interrupt();
                }
            }
            assertThat(producerFailure.get()).isNull();
            long last = lastRecorded.get();
            // Subscribers other than the one kept current may legitimately lose events in this burst, and say so.
            boolean witnessCurrent = witness.awaitSequence(last, timeout);
            List<ScenarioEvent> recorded = witness.events();

            ObservationProbe kept = live.get(0);
            assertThat(kept.awaitSequence(last, timeout)).as("the subscriber kept current received everything").isTrue();
            assertThat(kept.error()).as("the subscriber kept current did not fail").isEmpty();
            assertThat(kept.events()).isNotEmpty();
            assertThat(kept.events().get(0).sequence())
                    .as("a live subscription starts after what was recorded when it was established")
                    .isGreaterThan(recordedAtGate[0]);

            for (ObservationProbe probe : live) {
                probe.awaitSequence(last, timeout);
                List<ScenarioEvent> seen = probe.events();
                for (int i = 1; i < seen.size(); i++) {
                    assertThat(seen.get(i).sequence())
                            .as("a subscription never skips or repeats an event")
                            .isEqualTo(seen.get(i - 1).sequence() + 1);
                }
                probe.error().ifPresent(error -> assertThat(error).isInstanceOf(BackendError.ObservationLost.class));
                if (probe.error().isEmpty()) {
                    // At least everything recorded when the producer finished. Events can follow it (a client closing
                    // a connection is recorded when the close is noticed, after the request returned), so what was
                    // recorded after that moment is not part of the comparison: a stream is judged up to `last`.
                    assertThat(probe.lastSequence()).as("a subscription that did not fail received everything")
                            .isGreaterThanOrEqualTo(last);
                    if (witnessCurrent && !seen.isEmpty()) {
                        long first = seen.get(0).sequence();
                        assertThat(seen.stream().filter(e -> e.sequence() <= last).toList())
                                .as("a live subscription misses nothing after its first event")
                                .isEqualTo(recorded.stream().filter(e -> e.sequence() >= first && e.sequence() <= last).toList());
                    }
                }
            }
        }
    }
}
