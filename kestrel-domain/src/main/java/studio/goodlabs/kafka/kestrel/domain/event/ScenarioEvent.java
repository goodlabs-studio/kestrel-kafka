package studio.goodlabs.kafka.kestrel.domain.event;

import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

/**
 * Something a backend observed. Identity is split across three ids because they answer
 * different questions:
 *
 * <ul>
 *   <li>{@code eventId}: this observation.
 *   <li>{@code ruleId}: the installed rule the event concerns, where there is one. One rule
 *       may match many requests.
 *   <li>{@code requestId}: the individual Kafka request, where there is one. {@link RuleArmed}
 *       happens before any request exists, so it has none.
 * </ul>
 *
 * <p><b>Ordering.</b> {@code sequence} is assigned by the backend per session and records the
 * order in which observations were <em>recorded</em>. It is not processing order and implies no
 * causality: two independent requests can execute concurrently while their observations
 * receive consecutive sequence numbers. Causality is expressed only by {@code causedBy} and by
 * the per-request order {@code RequestObserved} &rarr; {@code FaultApplied} &rarr;
 * {@code ResponseDelivered} or {@code ConnectionClosed}. Sequence numbers exist to support
 * replay from a position and gap detection.
 */
public sealed interface ScenarioEvent {

    EventId eventId();

    long sequence();

    Instant timestamp();

    /** The observation that caused this one, if any. A cause is always delivered first. */
    Optional<EventId> causedBy();

    /** A rule was installed and acknowledged by the backend. Rule-level: no request. */
    record RuleArmed(EventId eventId, long sequence, Instant timestamp, RuleId ruleId, Optional<EventId> causedBy)
            implements ScenarioEvent {
        public RuleArmed {
            EventChecks.common(eventId, sequence, timestamp, causedBy);
            Objects.requireNonNull(ruleId, "ruleId");
        }
    }

    /** A request reached the backend. {@code matchedRule} is present if a rule's selector matched it. */
    record RequestObserved(
            EventId eventId,
            long sequence,
            Instant timestamp,
            RequestId requestId,
            KafkaApiKey api,
            Optional<RuleId> matchedRule,
            Optional<EventId> causedBy)
            implements ScenarioEvent {
        public RequestObserved {
            EventChecks.common(eventId, sequence, timestamp, causedBy);
            Objects.requireNonNull(requestId, "requestId");
            Objects.requireNonNull(api, "api");
            Objects.requireNonNull(matchedRule, "matchedRule");
        }
    }

    /** A rule's action executed against a request at {@code phase}. */
    record FaultApplied(
            EventId eventId,
            long sequence,
            Instant timestamp,
            RuleId ruleId,
            RequestId requestId,
            RequestPhase phase,
            Optional<EventId> causedBy)
            implements ScenarioEvent {
        public FaultApplied {
            EventChecks.common(eventId, sequence, timestamp, causedBy);
            Objects.requireNonNull(ruleId, "ruleId");
            Objects.requireNonNull(requestId, "requestId");
            Objects.requireNonNull(phase, "phase");
        }
    }

    /** The response for a request was written to its connection. */
    record ResponseDelivered(
            EventId eventId,
            long sequence,
            Instant timestamp,
            RequestId requestId,
            Optional<KafkaErrorCode> error,
            Optional<EventId> causedBy)
            implements ScenarioEvent {
        public ResponseDelivered {
            EventChecks.common(eventId, sequence, timestamp, causedBy);
            Objects.requireNonNull(requestId, "requestId");
            Objects.requireNonNull(error, "error");
        }
    }

    /** A connection closed. {@code requestId} is present when the close is tied to a specific request. */
    record ConnectionClosed(
            EventId eventId, long sequence, Instant timestamp, Optional<RequestId> requestId, Optional<EventId> causedBy)
            implements ScenarioEvent {
        public ConnectionClosed {
            EventChecks.common(eventId, sequence, timestamp, causedBy);
            Objects.requireNonNull(requestId, "requestId");
        }
    }
}
