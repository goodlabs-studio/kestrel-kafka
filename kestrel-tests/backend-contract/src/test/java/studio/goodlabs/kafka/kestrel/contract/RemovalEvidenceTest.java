// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;

/**
 * The rule the removal contract applies to the observation stream, on streams made by hand. The regression it
 * exists for: a client closing a connection of its own just before a legitimate removal put {@code PEER} closes in
 * the stream, and the contract failed a backend that did nothing wrong.
 */
class RemovalEvidenceTest {

    private static ScenarioEvent.ConnectionClosed closed(long sequence, ConnectionCloseReason reason, Optional<EventId> causedBy) {
        return new ScenarioEvent.ConnectionClosed(
                new EventId("evt-" + sequence), sequence, Instant.parse("2026-11-17T17:45:10Z"), reason, Optional.empty(), causedBy);
    }

    @Test
    void unrelatedPeerClosesBesideALegitimateRemovalAreNotAFailure() {
        List<ScenarioEvent> stream = List.of(
                closed(13, ConnectionCloseReason.PEER, Optional.empty()),
                closed(14, ConnectionCloseReason.PEER, Optional.empty()),
                closed(17, ConnectionCloseReason.BROKER_REMOVED, Optional.empty()),
                closed(18, ConnectionCloseReason.PEER, Optional.empty()));

        assertThatCode(() -> RemovalEvidence.assertRecorded(stream)).doesNotThrowAnyException();
    }

    @Test
    void aStreamWithoutTheRemovalFailsWhateverElseItHolds() {
        List<ScenarioEvent> stream = List.of(
                closed(13, ConnectionCloseReason.PEER, Optional.empty()),
                closed(14, ConnectionCloseReason.PEER, Optional.empty()));

        assertThatThrownBy(() -> RemovalEvidence.assertRecorded(stream))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("not recorded as BROKER_REMOVED");
        assertThatThrownBy(() -> RemovalEvidence.assertRecorded(List.of())).isInstanceOf(AssertionError.class);
    }

    @Test
    void aRemovalAttributedToAFaultOrARequestFails() {
        List<ScenarioEvent> stream = List.of(closed(5, ConnectionCloseReason.BROKER_REMOVED, Optional.of(new EventId("evt-4"))));

        assertThatThrownBy(() -> RemovalEvidence.assertRecorded(stream))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("never attributed to a request or to a fault");
    }
}
