// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.identity;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/** The symbolic reference to the topic an action addresses (#525, S17): the workload's primary topic, or one cluster topic by name. */
class TopicRefTest {
    @Test void theDefaultAddressIsThePrimaryTopicAndResolvesToWhateverTheWorkloadNamesAsPrimary() {
        assertTrue(TopicRef.primary().isPrimary());
        assertEquals("orders", TopicRef.primary().resolve("orders"));
    }

    @Test void aNamedReferenceResolvesToItsOwnTopicWhateverThePrimaryIs() {
        var audit = TopicRef.named("audit");
        assertFalse(audit.isPrimary());
        assertEquals("audit", audit.resolve("orders"));
        assertEquals("audit", audit.name());
    }

    @Test void theWireFormIsTheTopicNameWithTheEmptyStringForPrimaryAndRoundTrips() {
        assertEquals("", TopicRef.primary().wire());
        assertEquals("audit", TopicRef.named("audit").wire());
        assertEquals(TopicRef.primary(), TopicRef.fromWire(""));
        assertEquals(TopicRef.named("audit"), TopicRef.fromWire("audit"));
    }

    @Test void aBlankNameIsRefusedBecauseThePrimaryTopicHasOneSpelling() {
        assertThrows(IllegalArgumentException.class, () -> TopicRef.named(""));
        assertThrows(IllegalArgumentException.class, () -> TopicRef.named("  "));
        assertThrows(NullPointerException.class, () -> TopicRef.named(null));
    }
}
