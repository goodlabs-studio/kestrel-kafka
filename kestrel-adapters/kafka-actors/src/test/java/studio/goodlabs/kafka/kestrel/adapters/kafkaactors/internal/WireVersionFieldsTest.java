// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.PartitionReadOperation;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.WirePartitionRead;

/**
 * An exact-wire request is sent at the version it states, with the fields it states (#525, S20). Which versions exist is the target's
 * to say at preflight; a field the stated version has no place for is never dropped by the serializer instead: the exchange is refused
 * with the reason, before anything is sent.
 */
class WireVersionFieldsTest {
    @Test void aLeaderEpochIsNeverDroppedFromAListOffsetsRequestOfAVersionWithoutOne() {
        var refused = assertThrows(IllegalStateException.class, () -> WireOperations.listOffset(null, "orders", 0, 3, -1, 5, 1000));
        assertTrue(refused.getMessage().contains("ListOffsets") && refused.getMessage().contains("3") && refused.getMessage().contains("epoch"), refused.getMessage());
    }

    @Test void aLeaderEpochIsNeverDroppedFromAFetchRequestOfAVersionWithoutOne() {
        var read = new WirePartitionRead("raw", 0, PartitionReadOperation.FETCH, 8, 7, 0, 1000);
        var refused = assertThrows(IllegalStateException.class, () -> WireOperations.fetch(null, "orders", read));
        assertTrue(refused.getMessage().contains("Fetch") && refused.getMessage().contains("8") && refused.getMessage().contains("epoch"), refused.getMessage());
    }

    @Test void noEpochIsAlwaysSendableAndAVersionWithOneAcceptsIt() {
        // the guard is only about the epoch: with none stated (-1), the request goes on to the connection (here absent, so it fails there and not in the guard)
        assertDoesNotThrowGuard(() -> WireOperations.listOffset(null, "orders", 0, 3, -1, -1, 1000));
        assertDoesNotThrowGuard(() -> WireOperations.listOffset(null, "orders", 0, 4, -1, 5, 1000));
        assertDoesNotThrowGuard(() -> WireOperations.fetch(null, "orders", new WirePartitionRead("raw", 0, PartitionReadOperation.FETCH, 8, -1, 0, 1000)));
        assertDoesNotThrowGuard(() -> WireOperations.fetch(null, "orders", new WirePartitionRead("raw", 0, PartitionReadOperation.FETCH, 9, 7, 0, 1000)));
    }

    private static void assertDoesNotThrowGuard(org.junit.jupiter.api.function.Executable call) {
        // past the guard the call needs a connection, which this test does not have: a NullPointerException is "got past the guard"
        assertThrows(NullPointerException.class, call);
    }
}
