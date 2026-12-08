// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import java.util.List;
import org.apache.kafka.common.message.AddPartitionsToTxnResponseData;
import org.apache.kafka.common.message.OffsetCommitResponseData;
import org.apache.kafka.common.message.ProduceResponseData;
import org.apache.kafka.common.message.TxnOffsetCommitResponseData;

/**
 * Interprets an exact-wire response only for the entity the request named. A response that names another topic or partition, omits
 * the requested one, repeats it or carries extra entities is not a successful (or failed) execution of the request: it is rejected
 * before any result code is read, so a code that belongs to a different entity can never be taken for this one's.
 */
final class WireResponses {
    private WireResponses() {}

    /** The single partition result for {@code topic}/{@code partition} of an OffsetCommit response. */
    static int offsetCommit(OffsetCommitResponseData data, String topic, int partition) {
        var topics = data.topics().stream().filter(t -> topic.equals(t.name())).toList();
        require(topics.size() == 1 && data.topics().size() == 1, "OffsetCommit response does not name exactly topic " + topic);
        var parts = topics.get(0).partitions();
        require(parts.size() == 1 && parts.get(0).partitionIndex() == partition, "OffsetCommit response does not name exactly partition " + partition);
        return parts.get(0).errorCode();
    }

    /** The single partition result for {@code topic}/{@code partition} of a TxnOffsetCommit response. */
    static int txnOffsetCommit(TxnOffsetCommitResponseData data, String topic, int partition) {
        var topics = data.topics().stream().filter(t -> topic.equals(t.name())).toList();
        require(topics.size() == 1 && data.topics().size() == 1, "TxnOffsetCommit response does not name exactly topic " + topic);
        var parts = topics.get(0).partitions();
        require(parts.size() == 1 && parts.get(0).partitionIndex() == partition, "TxnOffsetCommit response does not name exactly partition " + partition);
        return parts.get(0).errorCode();
    }

    /**
     * The single result for {@code topic}/{@code partition} of a version 3 AddPartitionsToTxn response, read from the original response
     * data so that repeated topics or partitions, extra entities and a transaction-grouped body (a different version) are all rejected
     * before any error code is read.
     */
    static int enrolment(AddPartitionsToTxnResponseData data, String topic, int partition) {
        require(data.resultsByTransaction().isEmpty(), "AddPartitionsToTxn response carries transaction-grouped results, not the version 3 body");
        var topics = data.resultsByTopicV3AndBelow();
        require(topics.size() == 1 && topics.iterator().next().name().equals(topic), "AddPartitionsToTxn response does not name exactly topic " + topic);
        var parts = topics.iterator().next().resultsByPartition();
        require(parts.size() == 1 && parts.iterator().next().partitionIndex() == partition, "AddPartitionsToTxn response does not name exactly partition " + partition);
        return parts.iterator().next().partitionErrorCode();
    }

    /** The single partition result for {@code topic}/{@code partition} of a Produce response. */
    static int produce(ProduceResponseData data, String topic, int partition) {
        var topics = data.responses().stream().filter(t -> topic.equals(t.name())).toList();
        require(topics.size() == 1 && data.responses().size() == 1, "Produce response does not name exactly topic " + topic);
        List<ProduceResponseData.PartitionProduceResponse> parts = topics.get(0).partitionResponses();
        require(parts.size() == 1 && parts.get(0).index() == partition, "Produce response does not name exactly partition " + partition);
        return parts.get(0).errorCode();
    }

    private static void require(boolean ok, String message) {
        if (!ok) throw new IllegalStateException(message);
    }
}
