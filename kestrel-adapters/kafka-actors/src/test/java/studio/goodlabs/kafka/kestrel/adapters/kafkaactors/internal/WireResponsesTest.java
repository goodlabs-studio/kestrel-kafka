// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.common.message.AddPartitionsToTxnResponseData;
import org.apache.kafka.common.message.OffsetCommitResponseData;
import org.apache.kafka.common.message.ProduceResponseData;
import org.apache.kafka.common.message.TxnOffsetCommitResponseData;
import org.apache.kafka.common.protocol.Errors;
import org.junit.jupiter.api.Test;

/** A result code is read only for the entity the request named; mismatched, missing, repeated or extra entities are rejected. */
class WireResponsesTest {
    private static OffsetCommitResponseData commit(String topic, int... partitions) {
        var parts = new ArrayList<OffsetCommitResponseData.OffsetCommitResponsePartition>();
        for (int p : partitions) parts.add(new OffsetCommitResponseData.OffsetCommitResponsePartition().setPartitionIndex(p).setErrorCode((short) 0));
        return new OffsetCommitResponseData().setTopics(List.of(new OffsetCommitResponseData.OffsetCommitResponseTopic().setName(topic).setPartitions(parts)));
    }

    private static TxnOffsetCommitResponseData txn(String topic, int... partitions) {
        var parts = new ArrayList<TxnOffsetCommitResponseData.TxnOffsetCommitResponsePartition>();
        for (int p : partitions) parts.add(new TxnOffsetCommitResponseData.TxnOffsetCommitResponsePartition().setPartitionIndex(p).setErrorCode((short) 0));
        return new TxnOffsetCommitResponseData().setTopics(List.of(new TxnOffsetCommitResponseData.TxnOffsetCommitResponseTopic().setName(topic).setPartitions(parts)));
    }

    private static ProduceResponseData produce(String topic, int... partitions) {
        var data = new ProduceResponseData();
        var parts = new ArrayList<ProduceResponseData.PartitionProduceResponse>();
        for (int p : partitions) parts.add(new ProduceResponseData.PartitionProduceResponse().setIndex(p).setErrorCode((short) 0));
        data.responses().add(new ProduceResponseData.TopicProduceResponse().setName(topic).setPartitionResponses(parts));
        return data;
    }

    @Test void aMatchingOffsetCommitResultIsRead() {
        var data = commit("orders", 0);
        data.topics().get(0).partitions().get(0).setErrorCode((short) 25);
        assertEquals(25, WireResponses.offsetCommit(data, "orders", 0));
    }

    @Test void anOffsetCommitForAnotherTopicPartitionOrWithExtrasIsRejected() {
        assertThrows(IllegalStateException.class, () -> WireResponses.offsetCommit(commit("other", 0), "orders", 0));
        assertThrows(IllegalStateException.class, () -> WireResponses.offsetCommit(commit("orders", 1), "orders", 0));
        assertThrows(IllegalStateException.class, () -> WireResponses.offsetCommit(commit("orders", 0, 1), "orders", 0));
        assertThrows(IllegalStateException.class, () -> WireResponses.offsetCommit(new OffsetCommitResponseData(), "orders", 0));
    }

    @Test void aTxnOffsetCommitForAnotherTopicPartitionOrWithExtrasIsRejected() {
        assertEquals(0, WireResponses.txnOffsetCommit(txn("orders", 0), "orders", 0));
        assertThrows(IllegalStateException.class, () -> WireResponses.txnOffsetCommit(txn("other", 0), "orders", 0));
        assertThrows(IllegalStateException.class, () -> WireResponses.txnOffsetCommit(txn("orders", 1), "orders", 0));
        assertThrows(IllegalStateException.class, () -> WireResponses.txnOffsetCommit(txn("orders", 0, 1), "orders", 0));
        assertThrows(IllegalStateException.class, () -> WireResponses.txnOffsetCommit(new TxnOffsetCommitResponseData(), "orders", 0));
    }

    private static AddPartitionsToTxnResponseData enrol(String topic, int... partitions) {
        var results = new AddPartitionsToTxnResponseData.AddPartitionsToTxnPartitionResultCollection();
        for (int p : partitions) results.add(new AddPartitionsToTxnResponseData.AddPartitionsToTxnPartitionResult().setPartitionIndex(p).setPartitionErrorCode((short) 0));
        var topics = new AddPartitionsToTxnResponseData.AddPartitionsToTxnTopicResultCollection();
        topics.add(new AddPartitionsToTxnResponseData.AddPartitionsToTxnTopicResult().setName(topic).setResultsByPartition(results));
        return new AddPartitionsToTxnResponseData().setResultsByTopicV3AndBelow(topics);
    }

    @Test void anEnrolmentResultMustNameExactlyTheEnrolledPartition() {
        assertEquals(0, WireResponses.enrolment(enrol("orders", 0), "orders", 0));
        var fenced = enrol("orders", 0);
        fenced.resultsByTopicV3AndBelow().iterator().next().resultsByPartition().iterator().next().setPartitionErrorCode(Errors.PRODUCER_FENCED.code());
        assertEquals(Errors.PRODUCER_FENCED.code(), WireResponses.enrolment(fenced, "orders", 0));
        assertThrows(IllegalStateException.class, () -> WireResponses.enrolment(new AddPartitionsToTxnResponseData(), "orders", 0));
        assertThrows(IllegalStateException.class, () -> WireResponses.enrolment(enrol("other", 0), "orders", 0));
        assertThrows(IllegalStateException.class, () -> WireResponses.enrolment(enrol("orders", 1), "orders", 0));
        assertThrows(IllegalStateException.class, () -> WireResponses.enrolment(enrol("orders", 0, 1), "orders", 0));
    }

    @Test void anEnrolmentResponseRepeatingTheRequestedPartitionIsRejectedBeforeAnyMapConversion() {
        // A repeated entry is only visible in the original collection; a map keyed by partition would have collapsed it.
        assertThrows(IllegalStateException.class, () -> WireResponses.enrolment(enrol("orders", 0, 0), "orders", 0));
    }

    @Test void anEnrolmentResponseCarryingTransactionGroupedResultsIsRejected() {
        var data = enrol("orders", 0);
        data.resultsByTransaction().add(new AddPartitionsToTxnResponseData.AddPartitionsToTxnResult().setTransactionalId("txn"));
        assertThrows(IllegalStateException.class, () -> WireResponses.enrolment(data, "orders", 0));
    }

    @Test void aProduceResultForAnotherEntityIsRejected() {
        assertEquals(0, WireResponses.produce(produce("orders", 0), "orders", 0));
        assertThrows(IllegalStateException.class, () -> WireResponses.produce(produce("other", 0), "orders", 0));
        assertThrows(IllegalStateException.class, () -> WireResponses.produce(produce("orders", 3), "orders", 0));
        assertThrows(IllegalStateException.class, () -> WireResponses.produce(produce("orders", 0, 1), "orders", 0));
        assertThrows(IllegalStateException.class, () -> WireResponses.produce(new ProduceResponseData(), "orders", 0));
    }
}
