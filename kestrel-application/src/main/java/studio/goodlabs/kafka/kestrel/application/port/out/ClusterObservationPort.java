// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.out;

import studio.goodlabs.kafka.kestrel.application.port.Consumer;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import java.util.concurrent.Flow;

/**
 * Observations of what the backend did (ADR-0006). Capability: {@code CoreCapabilities.OBSERVATION},
 * plus one {@code observation.event.<type>} capability for each event type a scenario reads.
 *
 * <p><b>Guarantees, per subscription.</b>
 *
 * <ul>
 *   <li>Events arrive in sequence order, each at most once, with <em>no gaps</em>, or the
 *       subscription ends with a terminal failure.
 *   <li>Events of one request are delivered in order: observed, rule matched, fault applied,
 *       then response written or connection closed.
 *   <li>An event is delivered after the event that caused it ({@code causedBy}).
 *   <li>Events of independent requests may be delivered in either relative order. The
 *       {@code sequence} number records the order of observation only; it implies neither
 *       processing order nor causality.
 * </ul>
 *
 * <p><b>Replay and retention.</b> Each session has a backend-local recorder with count-bounded
 * retention (16,384 events by default). A subscription names a {@link ReplayPosition}. Positions
 * are strict: if the event at the requested position was evicted, the stream fails at once with
 * {@link BackendError.ObservationLost}. A subscriber that falls so far behind that the next
 * event it needs was evicted fails at that point; it is never handed a later event with the
 * missing ones skipped. A loss fails <em>that subscription only</em>; a failed subscription does
 * not resume, and the consumer recovers by resubscribing from the last sequence seen plus one,
 * deduplicating by sequence. Events are immutable once recorded, and each subscriber receives its
 * own copy.
 *
 * <p>When the session closes, each subscription drains the events it still needs if they are
 * retained and then completes; if a needed event was evicted it ends with
 * {@code ObservationLost}. A normal completion never conceals a gap.
 */
@Consumer
public interface ClusterObservationPort {

    /**
     * Subscribes to events from {@code position}. A failure, including an immediate
     * {@link BackendError.ObservationLost} for an evicted position, is delivered through
     * {@code onError} on the returned publisher's subscriber.
     *
     * @throws BackendError.CapabilityMissing if the session does not support observation
     */
    Flow.Publisher<ScenarioEvent> events(ReplayPosition position);
}
