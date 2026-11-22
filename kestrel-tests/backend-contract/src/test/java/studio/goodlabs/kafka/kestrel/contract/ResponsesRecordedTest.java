package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.atomic.AtomicLong;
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

    private static final Duration POLL = Duration.ofMillis(5);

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

    /** A scripted live trace: the response of the last request becomes visible only after a delay, or never. */
    private static final class Scripted {
        final long start = System.nanoTime();
        final long delayNanos;
        final boolean ever;

        Scripted(Duration delay, boolean ever) {
            this.delayNanos = delay.toNanos();
            this.ever = ever;
        }

        boolean late() {
            return ever && System.nanoTime() - start >= delayNanos;
        }

        List<ScenarioEvent> events() {
            List<ScenarioEvent> events =
                    new ArrayList<>(List.of(request(1, "a", false), response(2, "a", 1), request(3, "b", false)));
            if (late()) {
                events.add(response(4, "b", 3));
            }
            return events;
        }

        long recorded() {
            return late() ? 4 : 3;
        }
    }

    @Test
    void aResponseRecordedLongAfterTheOldQuietIntervalIsStillWaitedFor() {
        Scripted trace = new Scripted(Duration.ofMillis(400), true);

        ResponsesRecorded.await(trace::events, 0, trace::recorded, Duration.ofSeconds(5), POLL);

        // It returned only because the response of "b" was in the trace it judged; a quiet interval of 3 x 50 ms
        // would have returned at about 150 ms, with that response still to come.
        assertThat(trace.late()).isTrue();
        assertThat(System.nanoTime() - trace.start).isGreaterThanOrEqualTo(Duration.ofMillis(400).toNanos());
    }

    @Test
    void aResponseThatNeverComesFailsTheFixtureNamingTheRequestAndNeverProceeds() {
        Scripted trace = new Scripted(Duration.ZERO, false);

        assertThatThrownBy(() -> ResponsesRecorded.await(trace::events, 0, trace::recorded, Duration.ofMillis(300), POLL))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("b (api")
                .hasMessageContaining("no ResponseWritten");
    }

    @Test
    void aTraceThatHasNotCaughtUpWithTheRecordedBoundaryIsNotSettled() {
        // Every request in the delivered prefix is answered, but the backend has recorded more than was delivered.
        List<ScenarioEvent> events = List.of(request(1, "a", false), response(2, "a", 1));
        AtomicLong recorded = new AtomicLong(3);

        assertThatThrownBy(() -> ResponsesRecorded.await(() -> events, 0, recorded::get, Duration.ofMillis(200), POLL))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("sequence 3");
    }

    @Test
    void requestsThatAreLegitimatelyUnansweredDoNotBlock() {
        // "u": responseAttributionUnknown (the documented ApiVersions/Metadata tolerance); "c": its connection was
        // closed by a fault.
        List<ScenarioEvent> events = List.of(
                request(1, "u", true), request(2, "c", false), matched(3, "c", 2), applied(4, "c", 3),
                closed(5, "c", 4), request(6, "a", false), response(7, "a", 6));

        ResponsesRecorded.await(() -> events, 0, () -> 7, Duration.ofMillis(200), POLL);
    }

    @Test
    void anEmptyTraceWithNothingRecordedIsSettled() {
        ResponsesRecorded.await(List::of, 0, () -> 0, Duration.ofMillis(200), POLL);
    }

    @Test
    void aTraceReadFromLaterOnIgnoresResponsesToEarlierRequestsAndSettlesWhenNothingNewWasRecorded() {
        // Read from sequence 8 on: the request of sequence 7 is not here, and the preparation recorded nothing.
        ResponsesRecorded.await(List::of, 7, () -> 7, Duration.ofMillis(200), POLL);
        // A late response to an earlier request is no request of this preparation.
        List<ScenarioEvent> events = List.of(response(8, "earlier", 7));
        ResponsesRecorded.await(() -> events, 7, () -> 8, Duration.ofMillis(200), POLL);
    }
}
