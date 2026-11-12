package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import java.util.List;
import java.util.Optional;

/** Checks of the ordering and causality guarantees (ADR-0006) shared by the per-event contracts. */
final class ObservationAsserts {

    private ObservationAsserts() {}

    /** An event's rank within one request: observed, matched, applied, then the response or the close. */
    private static int rank(ScenarioEvent event) {
        if (event instanceof ScenarioEvent.RequestObserved) {
            return 0;
        }
        if (event instanceof ScenarioEvent.RuleMatched) {
            return 1;
        }
        if (event instanceof ScenarioEvent.FaultApplied) {
            return 2;
        }
        return 3;
    }

    private static Optional<RequestId> requestOf(ScenarioEvent event) {
        if (event instanceof ScenarioEvent.RequestObserved e) {
            return Optional.of(e.requestId());
        }
        if (event instanceof ScenarioEvent.RuleMatched e) {
            return Optional.of(e.requestId());
        }
        if (event instanceof ScenarioEvent.FaultApplied e) {
            return Optional.of(e.requestId());
        }
        if (event instanceof ScenarioEvent.ResponseWritten e) {
            return Optional.of(e.requestId());
        }
        if (event instanceof ScenarioEvent.ConnectionClosed e) {
            return e.requestId();
        }
        return Optional.empty();
    }

    /** One request's events are delivered in order, and every event follows the event that caused it. */
    static void assertOrderAndCausality(List<ScenarioEvent> delivered) {
        for (int i = 0; i < delivered.size(); i++) {
            ScenarioEvent event = delivered.get(i);
            if (event.causedBy().isPresent()) {
                EventId cause = event.causedBy().get();
                int causeIndex = indexOf(delivered, cause);
                assertThat(causeIndex)
                        .as("%s names a cause that was delivered before it", event)
                        .isGreaterThanOrEqualTo(0)
                        .isLessThan(i);
                assertThat(delivered.get(causeIndex).sequence()).isLessThan(event.sequence());
            }
            Optional<RequestId> request = requestOf(event);
            if (request.isPresent()) {
                for (int j = 0; j < i; j++) {
                    ScenarioEvent earlier = delivered.get(j);
                    if (requestOf(earlier).equals(request)) {
                        assertThat(rank(earlier))
                                .as("%s must not be delivered before %s of the same request", event, earlier)
                                .isLessThanOrEqualTo(rank(event));
                    }
                }
            }
        }
    }

    private static int indexOf(List<ScenarioEvent> delivered, EventId id) {
        for (int i = 0; i < delivered.size(); i++) {
            if (delivered.get(i).eventId().equals(id)) {
                return i;
            }
        }
        return -1;
    }
}
