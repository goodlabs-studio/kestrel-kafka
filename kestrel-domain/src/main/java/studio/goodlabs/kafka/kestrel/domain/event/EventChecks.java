// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.event;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

/** Validation for the fields every {@link ScenarioEvent} carries. */
final class EventChecks {

    private EventChecks() {}

    /** The contract (ADR-0006) says this event is always caused by another: the cause must be named. */
    static void requireCause(Optional<EventId> causedBy, String event, String cause) {
        if (causedBy.isEmpty()) {
            throw new IllegalArgumentException(event + " must reference the " + cause + " that caused it");
        }
    }

    /** The contract says this event has no cause: it is where a chain starts. */
    static void requireNoCause(Optional<EventId> causedBy, String event) {
        if (causedBy.isPresent()) {
            throw new IllegalArgumentException(event + " is not caused by another event: " + causedBy.get());
        }
    }

    static void common(EventId eventId, long sequence, Instant timestamp, Optional<EventId> causedBy) {
        Objects.requireNonNull(eventId, "eventId");
        Objects.requireNonNull(timestamp, "timestamp");
        Objects.requireNonNull(causedBy, "causedBy");
        if (sequence < 1) {
            throw new IllegalArgumentException("sequence starts at 1: " + sequence);
        }
        if (causedBy.isPresent() && causedBy.get().equals(eventId)) {
            throw new IllegalArgumentException("an event cannot cause itself: " + eventId);
        }
    }
}
