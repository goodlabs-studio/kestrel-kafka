// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.message.EndTxnRequestData;
import org.apache.kafka.common.message.FindCoordinatorRequestData;
import org.apache.kafka.common.message.InitProducerIdRequestData;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.record.MemoryRecords;
import org.apache.kafka.common.record.RecordBatch;
import org.apache.kafka.common.record.SimpleRecord;
import org.apache.kafka.common.requests.AddPartitionsToTxnRequest;
import org.apache.kafka.common.requests.AddPartitionsToTxnResponse;
import org.apache.kafka.common.requests.EndTxnRequest;
import org.apache.kafka.common.requests.EndTxnResponse;
import org.apache.kafka.common.requests.FindCoordinatorRequest;
import org.apache.kafka.common.requests.FindCoordinatorResponse;
import org.apache.kafka.common.requests.InitProducerIdRequest;
import org.apache.kafka.common.requests.InitProducerIdResponse;
import org.apache.kafka.common.requests.ProduceRequest;
import org.apache.kafka.common.requests.ProduceResponse;

/**
 * One classic transactional producer driven by exact requests: its identity (producer id, epoch, next sequence) belongs to this
 * object, the transaction coordinator is reached on one socket and the partition leader on another, and every call returns the
 * actual response error without retry or rerouting. Not a Kafka client: a native transactional producer is a different obligation.
 */
final class TransactionWire {
    private static final String CLIENT = "kestrel-wire";
    private final String transactionalId;
    private final String topic;
    private WireConnection coordinator;
    private WireConnection leader;
    private long producerId = -1;
    private short epoch = -1;
    private int sequence;

    TransactionWire(String transactionalId, String topic, WireConnection bootstrap) {
        this.transactionalId = transactionalId;
        this.topic = topic;
        this.coordinator = bootstrap;
    }

    long producerId() { return producerId; }

    /** AddOffsetsToTxn (v3) enrolling {@code group} in the open transaction at this transaction's coordinator. Returns the error. */
    int addOffsets(String group, int timeoutMillis) throws IOException {
        var data = new org.apache.kafka.common.message.AddOffsetsToTxnRequestData().setTransactionalId(transactionalId)
                .setProducerId(producerId).setProducerEpoch(epoch).setGroupId(group);
        return coordinator.call(org.apache.kafka.common.requests.AddOffsetsToTxnResponse.class, ApiKeys.ADD_OFFSETS_TO_TXN, (short) 3,
                new org.apache.kafka.common.requests.AddOffsetsToTxnRequest.Builder(data), CLIENT, timeoutMillis).data().errorCode();
    }

    /** TxnOffsetCommit (v3) of partition zero at {@code offset}, sent on {@code groupCoordinator} with this producer identity. Returns the partition error. */
    int commitOffset(WireConnection groupCoordinator, String group, long offset, int timeoutMillis) throws IOException {
        var partition = new org.apache.kafka.common.message.TxnOffsetCommitRequestData.TxnOffsetCommitRequestPartition()
                .setPartitionIndex(0).setCommittedOffset(offset).setCommittedLeaderEpoch(-1).setCommittedMetadata("");
        var data = new org.apache.kafka.common.message.TxnOffsetCommitRequestData().setTransactionalId(transactionalId).setGroupId(group)
                .setProducerId(producerId).setProducerEpoch(epoch).setGenerationId(-1).setMemberId("")
                .setTopics(List.of(new org.apache.kafka.common.message.TxnOffsetCommitRequestData.TxnOffsetCommitRequestTopic().setName(topic)
                        .setPartitions(List.of(partition))));
        var response = groupCoordinator.call(org.apache.kafka.common.requests.TxnOffsetCommitResponse.class, ApiKeys.TXN_OFFSET_COMMIT, (short) 3,
                new org.apache.kafka.common.requests.TxnOffsetCommitRequest.Builder(data), CLIENT, timeoutMillis);
        return response.data().topics().stream().flatMap(t -> t.partitions().stream()).findFirst()
                .orElseThrow(() -> new IllegalStateException("TxnOffsetCommit response names no partition")).errorCode();
    }
    short epoch() { return epoch; }

    void close() {
        coordinator.close();
        if (leader != null) leader.close();
    }

    int discover(int timeoutMillis) throws IOException {
        var data = new FindCoordinatorRequestData().setKeyType(FindCoordinatorRequest.CoordinatorType.TRANSACTION.id()).setKey(transactionalId);
        var response = coordinator.call(FindCoordinatorResponse.class, ApiKeys.FIND_COORDINATOR, (short) 3,
                new FindCoordinatorRequest.Builder(data), CLIENT, timeoutMillis);
        if (response.data().errorCode() != 0) return response.data().errorCode();
        var next = WireConnection.open(response.data().host() + ":" + response.data().port(), timeoutMillis);
        coordinator.close();
        coordinator = next;
        return 0;
    }

    /** InitProducerId; the response identity replaces this producer's. Returns the error. */
    int init(int version, int transactionTimeoutMillis, boolean requireNewIdentity, int timeoutMillis) throws IOException {
        var data = new InitProducerIdRequestData().setTransactionalId(transactionalId).setTransactionTimeoutMs(transactionTimeoutMillis)
                .setProducerId(-1).setProducerEpoch((short) -1);
        var response = coordinator.call(InitProducerIdResponse.class, ApiKeys.INIT_PRODUCER_ID, (short) version,
                new InitProducerIdRequest.Builder(data), CLIENT, timeoutMillis);
        int error = response.data().errorCode();
        if (error == 0) {
            if (requireNewIdentity && response.data().producerId() == producerId && response.data().producerEpoch() == epoch)
                throw new IllegalStateException("InitProducerId did not issue a new identity");
            producerId = response.data().producerId();
            epoch = response.data().producerEpoch();
            sequence = 0;
        }
        return error;
    }

    /** AddPartitionsToTxn (v3) for partition zero with this identity. */
    int enrol(int timeoutMillis) throws IOException {
        var builder = AddPartitionsToTxnRequest.Builder.forClient(transactionalId, producerId, epoch, List.of(new TopicPartition(topic, 0)));
        var response = coordinator.call(AddPartitionsToTxnResponse.class, ApiKeys.ADD_PARTITIONS_TO_TXN, (short) 3, builder, CLIENT, timeoutMillis);
        return response.errors().values().stream().flatMap(m -> m.values().stream()).findFirst()
                .orElseThrow(() -> new IllegalStateException("AddPartitionsToTxn response names no partition")).code();
    }

    /** A transactional Produce (v7) of one record at the next sequence, sent to the partition leader. */
    int produce(String value, int timeoutMillis) throws IOException {
        if (leader == null) leader = WireConnection.open(WireOperations.leaderAddress(coordinator, topic, 0, timeoutMillis), timeoutMillis);
        var records = MemoryRecords.withTransactionalRecords(RecordBatch.CURRENT_MAGIC_VALUE, 0L, Compression.NONE, producerId, epoch, sequence,
                RecordBatch.NO_PARTITION_LEADER_EPOCH, new SimpleRecord(value.getBytes(StandardCharsets.UTF_8)));
        var data = new ProduceRequestData().setTransactionalId(transactionalId).setAcks((short) -1).setTimeoutMs(timeoutMillis);
        data.topicData().add(new ProduceRequestData.TopicProduceData().setName(topic).setPartitionData(
                List.of(new ProduceRequestData.PartitionProduceData().setIndex(0).setRecords(records))));
        var response = leader.call(ProduceResponse.class, ApiKeys.PRODUCE, (short) 7, ProduceRequest.forMagic(RecordBatch.CURRENT_MAGIC_VALUE, data), CLIENT, timeoutMillis);
        int error = response.data().responses().stream().filter(t -> topic.equals(t.name())).flatMap(t -> t.partitionResponses().stream())
                .filter(p -> p.index() == 0).findFirst().orElseThrow(() -> new IllegalStateException("Produce response names no partition zero")).errorCode();
        if (error == 0) sequence++;
        return error;
    }

    /** EndTxn; {@code epochDelta} deliberately offsets the epoch for a stale-identity negative control. */
    int end(boolean commit, int epochDelta, int version, int timeoutMillis) throws IOException {
        var data = new EndTxnRequestData().setTransactionalId(transactionalId).setProducerId(producerId)
                .setProducerEpoch((short) (epoch + epochDelta)).setCommitted(commit);
        return coordinator.call(EndTxnResponse.class, ApiKeys.END_TXN, (short) version, new EndTxnRequest.Builder(data), CLIENT, timeoutMillis)
                .data().errorCode();
    }
}
