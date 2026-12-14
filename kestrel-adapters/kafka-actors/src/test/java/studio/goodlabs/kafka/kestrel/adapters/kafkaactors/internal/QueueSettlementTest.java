// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Ack;

/**
 * Kafka does not order producer callbacks across partitions or topics, and a queue can now address several topics: the acknowledgements of a drained queue are
 * correlated with their records by submission index, reported in the order queued, and the order they arrived in is kept apart. No sleeps: callbacks are delivered by the
 * test in the order it chooses.
 */
class QueueSettlementTest {
    private static Ack ack(String topic, int partition, long offset, String value) { return new Ack(topic, partition, offset, null, value, ""); }

    private static final Ack A = ack("orders", 0, 0, "a"), B = ack("orders", 1, 0, "b"), C = ack("audit", 0, 0, "c");

    private static QueueSettlement queued() {
        var settlement = new QueueSettlement();
        assertEquals(0, settlement.submit("orders", 0, "a"));
        assertEquals(1, settlement.submit("orders", 1, "b"));
        assertEquals(2, settlement.submit("audit", 0, "c"));
        return settlement;
    }

    @Test void successfulCallbacksThatArriveOutOfSubmissionOrderAcrossTopicsAndPartitionsAreReportedInTheOrderQueued() {
        var settlement = queued();
        settlement.complete(2, C);
        assertFalse(settlement.isSettled());
        settlement.complete(0, A);
        settlement.complete(1, B);
        assertTrue(settlement.isSettled());
        assertEquals(List.of(A, B, C), settlement.settle(), "the receipt is in the order the records were queued");
        assertEquals(List.of(C, A, B), settlement.arrival(), "the order the callbacks arrived in is kept as evidence, not normalised away");
    }

    @Test void aCallbackForARecordThatWasNeverSubmittedIsADefectNotAnAcknowledgement() {
        var settlement = queued();
        assertThrows(IllegalStateException.class, () -> settlement.complete(3, ack("orders", 0, 1, "x")));
        assertThrows(IllegalStateException.class, () -> settlement.complete(-1, A));
    }

    @Test void aCallbackThatIsNotAnAnswerForTheRecordAtItsIndexIsADefect() {
        var settlement = queued();
        assertThrows(IllegalStateException.class, () -> settlement.complete(0, B), "another partition");
        assertThrows(IllegalStateException.class, () -> settlement.complete(0, ack("audit", 0, 0, "a")), "another topic");
        assertThrows(IllegalStateException.class, () -> settlement.complete(0, ack("orders", 0, 0, "z")), "another value");
    }

    @Test void aDuplicateCallbackIsADefectAndKeepsTheFirstAnswer() {
        var settlement = queued();
        settlement.complete(0, A);
        assertThrows(IllegalStateException.class, () -> settlement.complete(0, ack("orders", 0, 7, "a")));
        assertEquals(1, settlement.completed());
    }

    @Test void aRecordWithNoCallbackIsNeverSettledAndNeverReportedAsAcknowledged() {
        var settlement = queued();
        settlement.complete(0, A);
        settlement.complete(2, C);
        assertFalse(settlement.isSettled());
        assertThrows(IllegalStateException.class, settlement::settle);
        assertThrows(IllegalStateException.class, () -> new QueueSettlement().settle(), "nothing was queued");
    }

    @Test void aRefusedRecordIsRecordedAtItsOwnIndexSoALaterRefusalNeverReordersTheReceipt() {
        var settlement = queued();
        var refused = new Ack("orders", 1, -1, null, "b", "not-attempted: org.apache.kafka.common.errors.TimeoutException");
        settlement.complete(2, C);
        settlement.complete(1, refused);
        settlement.complete(0, A);
        assertEquals(List.of(A, refused, C), settlement.settle());
    }

    @Test void aSettledQueueIsForgottenSoTheNextDrainStartsAtIndexZero() {
        var settlement = queued();
        settlement.complete(0, A);
        settlement.complete(1, B);
        settlement.complete(2, C);
        settlement.settle();
        settlement.clear();
        assertEquals(0, settlement.size());
        assertEquals(0, settlement.submit("orders", 0, "a"));
    }
}
