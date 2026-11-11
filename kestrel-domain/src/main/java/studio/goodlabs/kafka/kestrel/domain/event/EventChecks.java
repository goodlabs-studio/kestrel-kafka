package studio.goodlabs.kafka.kestrel.domain.event;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

/** Validation for the fields every {@link ScenarioEvent} carries. */
final class EventChecks {

    private EventChecks() {}

    static void common(EventId eventId, long sequence, Instant timestamp, Optional<EventId> causedBy) {
        Objects.requireNonNull(eventId, "eventId");
        Objects.requireNonNull(timestamp, "timestamp");
        Objects.requireNonNull(causedBy, "causedBy");
        if (sequence < 0) {
            throw new IllegalArgumentException("sequence must be non-negative: " + sequence);
        }
        if (causedBy.isPresent() && causedBy.get().equals(eventId)) {
            throw new IllegalArgumentException("an event cannot cause itself: " + eventId);
        }
    }
}
