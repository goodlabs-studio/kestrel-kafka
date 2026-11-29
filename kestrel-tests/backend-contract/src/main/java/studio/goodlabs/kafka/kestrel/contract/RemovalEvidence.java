// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;

/**
 * What the observation stream must show after a broker was removed. It asserts what the removal must produce, and
 * deliberately nothing about what else the stream holds: a {@code ConnectionClosed} carries no connection identity,
 * so the closes of unrelated connections (a client closing its own, a probe finishing) cannot be told from the
 * removal's by anything but timing, and a "nothing else was closed" assertion is a race with the test's own traffic.
 */
final class RemovalEvidence {

    private RemovalEvidence() {}

    /**
     * The removal was recorded as such: at least one close with the reason {@code BROKER_REMOVED}, and none of those
     * attributed to a request or a rule, which would make a removal look like a client's or a fault's doing.
     */
    static void assertRecorded(List<ScenarioEvent> events) {
        List<ScenarioEvent.ConnectionClosed> removals = events.stream()
                .filter(ScenarioEvent.ConnectionClosed.class::isInstance)
                .map(ScenarioEvent.ConnectionClosed.class::cast)
                .filter(closed -> closed.reason() == ConnectionCloseReason.BROKER_REMOVED)
                .toList();
        assertThat(removals)
                .as("the removal of a broker closed a connection that was not recorded as BROKER_REMOVED")
                .isNotEmpty();
        assertThat(removals)
                .as("a connection ended by the removal is never attributed to a request or to a fault")
                .allMatch(closed -> closed.requestId().isEmpty() && closed.causedBy().isEmpty());
    }
}
