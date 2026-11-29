// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.in;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionId;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.HoldCause;
import studio.goodlabs.kafka.kestrel.domain.event.HoldId;
import studio.goodlabs.kafka.kestrel.domain.event.HoldState;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;

/**
 * A type filter is a closed vocabulary, and the hold events are not in it: a wait for a connection close in a session that also
 * holds responses must find the close, not fail on the hold events that precede it (found by the retention rows C207, #56).
 */
class EventMatchHoldEventsTest {

    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");

    @Test
    void aTypeFilterNeverFailsOnAHoldEventAndNeverMatchesIt() {
        ScenarioEvent.ResponseWithheld withheld = new ScenarioEvent.ResponseWithheld(
                new EventId("e4"), 4, NOW, new HoldId("hold-1"), new RuleId("w1"), new RequestId("req-1"), Optional.of(new EventId("e3")));
        ScenarioEvent.ResponseReleased released = new ScenarioEvent.ResponseReleased(
                new EventId("e5"), 5, NOW, new HoldId("hold-1"), new RequestId("req-1"), HoldState.DISCARDED, HoldCause.CONNECTION_LOST,
                Optional.of(new EventId("e4")));
        ScenarioEvent.ConnectionClosed closed = new ScenarioEvent.ConnectionClosed(
                new EventId("e6"), 6, NOW, ConnectionCloseReason.PEER, Optional.empty(), Optional.of(new ConnectionId("conn-1")), Optional.empty());

        EventMatch connectionClosed = EventMatch.ofType(EventMatch.Type.CONNECTION_CLOSED);

        assertThat(connectionClosed.matches(withheld)).isFalse();
        assertThat(connectionClosed.matches(released)).isFalse();
        assertThat(connectionClosed.matches(closed)).isTrue();
        assertThat(EventMatch.any().matches(withheld)).as("an unfiltered match still matches every event").isTrue();
    }
}
