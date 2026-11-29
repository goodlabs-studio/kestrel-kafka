// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/**
 * A preparation is settled by the evidence that each of its requests was answered (ADR-0006: synchronise on a
 * completion boundary), never by the trace being quiet for a while.
 */
class ResponsesRecordedTest {

    private static EventId id(long sequence) {
        return new EventId("e" + sequence);
    }

    private static ScenarioEvent request(long seq, String request, boolean unknown) {
        return new ScenarioEvent.RequestObserved(id(seq), seq, Instant.EPOCH, new RequestId(request),
                KnownKafkaIds.PRODUCE, (short) 9, 0, List.of(), false, Optional.empty(), Optional.empty(),
                Optional.empty(), OptionalInt.empty(), unknown, Optional.empty(), Optional.empty());
    }

    private static ScenarioEvent response(long seq, String request, long cause) {
        return new ScenarioEvent.ResponseWritten(id(seq), seq, Instant.EPOCH, new RequestId(request), Optional.empty(),
                Optional.of(id(cause)));
    }

    private static ScenarioEvent matched(long seq, String request, long cause) {
        return new ScenarioEvent.RuleMatched(id(seq), seq, Instant.EPOCH, new RuleId("r"), new RequestId(request), "s",
                Optional.of(id(cause)));
    }

    private static ScenarioEvent applied(long seq, String request, long cause) {
        return new ScenarioEvent.FaultApplied(id(seq), seq, Instant.EPOCH, new RuleId("r"), new RequestId(request),
                RequestPhase.BEFORE_APPLY, "CloseConnection", Optional.of(id(cause)));
    }

    private static ScenarioEvent closed(long seq, String request, long cause) {
        return new ScenarioEvent.ConnectionClosed(id(seq), seq, Instant.EPOCH, ConnectionCloseReason.FAULT,
                Optional.of(new RequestId(request)), Optional.of(id(cause)));
    }

    private static final Duration WATCHDOG = Duration.ofSeconds(10);

    /** A probe that has been given {@code events}, with the stream still open. */
    private static ObservationProbe probeWith(ScenarioEvent... events) {
        ObservationProbe probe = ObservationProbe.unattached(0);
        for (ScenarioEvent event : events) {
            probe.onNext(event);
        }
        return probe;
    }

    private static void awaitBlocked(Thread t) {
        long deadline = System.nanoTime() + WATCHDOG.toNanos();
        while (t.getState() != Thread.State.WAITING && t.getState() != Thread.State.TIMED_WAITING) {
            if (!t.isAlive() || System.nanoTime() > deadline) {
                throw new AssertionError("the wait was expected to block, and the thread is " + t.getState());
            }
            Thread.onSpinWait();
        }
    }

    @Test
    void aResponseRecordedAfterTheWaitBeganIsWaitedForAndEndsItTheMomentItArrives() throws Exception {
        ObservationProbe probe = probeWith(request(1, "a", false), response(2, "a", 1), request(3, "b", false));
        java.util.concurrent.atomic.AtomicReference<Throwable> failure = new java.util.concurrent.atomic.AtomicReference<>();
        Thread waiter = new Thread(() -> {
            try {
                ResponsesRecorded.await(probe, 0, () -> 4, WATCHDOG);
            } catch (Throwable t) {
                failure.set(t);
            }
        }, "waiter");
        waiter.start();
        try {
            awaitBlocked(waiter);
            assertThat(waiter.isAlive()).as("the request of b has no response: the wait goes on, however long it takes").isTrue();

            probe.onNext(response(4, "b", 3));
            waiter.join(WATCHDOG.toMillis());
            assertThat(waiter.isAlive()).isFalse();
            assertThat(failure.get()).isNull();
        } finally {
            waiter.interrupt();
            waiter.join(WATCHDOG.toMillis());
        }
    }

    @Test
    void aResponseThatNeverComesFailsTheFixtureNamingTheRequestOnceTheStreamEnds() {
        ObservationProbe probe = probeWith(request(1, "a", false), response(2, "a", 1), request(3, "b", false));
        probe.onComplete(); // the evidence is concluded: nothing more will come

        assertThatThrownBy(() -> ResponsesRecorded.await(probe, 0, () -> 3, WATCHDOG))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("b (api")
                .hasMessageContaining("no ResponseWritten");
    }

    @Test
    void aTraceThatHasNotCaughtUpWithTheRecordedBoundaryIsNotSettled() {
        // Every request in the delivered prefix is answered, but the backend has recorded more than was delivered.
        ObservationProbe probe = probeWith(request(1, "a", false), response(2, "a", 1));
        probe.onComplete();

        assertThatThrownBy(() -> ResponsesRecorded.await(probe, 0, () -> 3, WATCHDOG))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("sequence 3");
    }

    @Test
    void aFailedStreamIsReportedAsThatNotAsAMissingResponse() {
        ObservationProbe probe = probeWith(request(1, "a", false));
        probe.onError(new IllegalStateException("lost"));

        assertThatThrownBy(() -> ResponsesRecorded.await(probe, 0, () -> 1, WATCHDOG))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("stream failed");
    }

    @Test
    void requestsThatAreLegitimatelyUnansweredDoNotBlock() {
        // "u": responseAttributionUnknown (the documented ApiVersions/Metadata tolerance); "c": its connection was
        // closed by a fault.
        ObservationProbe probe = probeWith(
                request(1, "u", true), request(2, "c", false), matched(3, "c", 2), applied(4, "c", 3),
                closed(5, "c", 4), request(6, "a", false), response(7, "a", 6));

        ResponsesRecorded.await(probe, 0, () -> 7, WATCHDOG);
    }

    @Test
    void anEmptyTraceWithNothingRecordedIsSettled() {
        ResponsesRecorded.await(probeWith(), 0, () -> 0, WATCHDOG);
    }

    @Test
    void aTraceReadFromLaterOnIgnoresResponsesToEarlierRequestsAndSettlesWhenNothingNewWasRecorded() {
        // Read from sequence 8 on: the request of sequence 7 is not here, and the preparation recorded nothing.
        ResponsesRecorded.await(probeWith(), 7, () -> 7, WATCHDOG);
        // A late response to an earlier request is no request of this preparation.
        ResponsesRecorded.await(probeWith(response(8, "earlier", 7)), 7, () -> 8, WATCHDOG);
    }
}
