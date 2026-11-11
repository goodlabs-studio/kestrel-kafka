package studio.goodlabs.kafka.kestrel.application.port.out;

import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import java.util.concurrent.Flow;

/**
 * Observations of what the backend did. Capability: {@code CoreCapabilities.OBSERVATION}.
 *
 * <p><b>Guarantees.</b>
 *
 * <ul>
 *   <li>Events of one request are delivered in order: observed, fault applied, then response
 *       delivered or connection closed.
 *   <li>An event is delivered after the event that caused it ({@code causedBy}).
 *   <li>Events of independent requests may be delivered in either relative order. The
 *       {@code sequence} number records the order of observation only; it implies neither
 *       processing order nor causality.
 * </ul>
 *
 * <p><b>Replay and retention.</b> A subscription starts at a sequence number, so a subscriber
 * that attaches late, or one that reconnects, loses nothing within the retention window.
 * Retention is bounded. Assertion-critical events are never dropped silently: if the backend
 * cannot keep the stream reliable (a gap, an overrun, a requested position that has aged out),
 * the stream fails with a {@link BackendError} instead of continuing with missing events.
 * The scenario then ends as an infrastructure error.
 */
public interface ClusterObservationPort {

    /**
     * Subscribes to events whose sequence is at least {@code fromSequence}. Zero replays
     * everything still retained.
     *
     * @throws BackendError.CapabilityMissing if the session does not support observation
     */
    Flow.Publisher<ScenarioEvent> events(long fromSequence);
}
