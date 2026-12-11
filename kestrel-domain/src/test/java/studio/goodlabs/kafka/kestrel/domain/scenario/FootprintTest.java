// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** A footprint is compared by set inclusion, never analysed: each kind of interference is a dimension a slot must state. */
class FootprintTest {
    private static final Footprint READ = Footprint.requests(1, 2, 3).onTopics("orders").openingConnection();

    @Test void anEmptyFootprintIsCoveredByAnythingAndCoversNothingElse() {
        assertTrue(Footprint.EMPTY.isEmpty());
        assertTrue(Footprint.EMPTY.coveredBy(Footprint.EMPTY));
        assertFalse(READ.coveredBy(Footprint.EMPTY));
    }

    @Test void aFootprintIsCoveredOnlyWhenEveryDimensionIs() {
        assertTrue(READ.coveredBy(READ));
        assertTrue(READ.coveredBy(Footprint.requests(1, 2, 3, 18).onTopics("orders", "other").openingConnection().consumingTime()));
        assertFalse(READ.coveredBy(Footprint.requests(1, 3).onTopics("orders").openingConnection()), "an API key the slot does not state");
        assertFalse(READ.coveredBy(Footprint.requests(1, 2, 3).onTopics("other").openingConnection()), "a topic the slot does not state");
        assertFalse(READ.coveredBy(Footprint.requests(1, 2, 3).onTopics("orders")), "a connection the slot does not state");
        assertFalse(READ.usingExistingClient().coveredBy(READ), "the client of an existing actor the slot does not state");
        assertFalse(READ.consumingTime().coveredBy(READ), "time the slot does not state");
    }

    @Test void thePartitionsOfASlotNarrowWhatItCovers() {
        var partitionZero = Footprint.requests(2).onTopics("orders").onPartitions(0);
        var wholeTopic = Footprint.requests(2).onTopics("orders");
        assertTrue(partitionZero.coveredBy(wholeTopic), "a whole-topic slot covers one partition");
        assertTrue(partitionZero.coveredBy(partitionZero));
        assertFalse(wholeTopic.coveredBy(partitionZero), "a partition slot does not cover every partition");
        assertFalse(Footprint.requests(2).onTopics("orders").onPartitions(1).coveredBy(partitionZero));
    }

    @Test void theAnyTopicSlotCoversEveryTopic() {
        assertTrue(READ.coveredBy(Footprint.requests(1, 2, 3).onTopics(Footprint.ANY_TOPIC).openingConnection()));
    }

    @Test void aFootprintIntersectsAFaultSelectorByApiKeyAndTopic() {
        assertTrue(READ.intersects(1, Optional.empty()));
        assertTrue(READ.intersects(1, Optional.of("orders")));
        assertFalse(READ.intersects(1, Optional.of("payments")));
        assertFalse(READ.intersects(0, Optional.empty()), "a Produce fault is not matched by a read");
        assertTrue(Footprint.requests(3).onTopics(Footprint.ANY_TOPIC).intersects(3, Optional.of("anything")));
    }

    @Test void aFootprintIsAValueWithValidatedParts() {
        assertEquals(Set.of(1, 2), Footprint.requests(2, 1).apiKeys());
        assertThrows(IllegalArgumentException.class, () -> Footprint.requests(-1));
        assertThrows(IllegalArgumentException.class, () -> Footprint.EMPTY.onPartitions(0), "partitions of no topic");
        assertThrows(IllegalArgumentException.class, () -> Footprint.EMPTY.onTopics(" "));
    }
}
