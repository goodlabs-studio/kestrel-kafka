// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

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
import org.apache.kafka.common.requests.MetadataRequest;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.common.requests.ProduceRequest;
import org.apache.kafka.common.requests.ProduceResponse;

/**
 * A team's transactional writer that speaks the transaction protocol itself, over the Kafka client's own message classes (never a KESTREL class): it holds its own producer
 * identity (id, epoch, next sequence), reaches the transaction coordinator on one socket and the partition leader on another, and returns the error each response carried,
 * without retrying or rerouting. Not a transactional producer: the application that needs the protocol's every response, the refusals included, uses frames.
 */
final class TransactionWireClient implements AutoCloseable {
    private final String transactionalId;
    private final String topic;
    private ProtocolWire coordinator;
    private ProtocolWire leader;
    private long producerId = -1;
    private short epoch = -1;
    private int sequence;

    TransactionWireClient(String transactionalId, String topic, ProtocolWire bootstrap) {
        this.transactionalId = transactionalId;
        this.topic = topic;
        this.coordinator = bootstrap;
    }

    long producerId() { return producerId; }

    short epoch() { return epoch; }

    /** FindCoordinator (v3) for the transactional id, then a connection to the coordinator it names; returns the error. */
    int discover(int timeoutMillis) throws IOException {
        var data = new FindCoordinatorRequestData().setKeyType(FindCoordinatorRequest.CoordinatorType.TRANSACTION.id()).setKey(transactionalId);
        var response = coordinator.call(FindCoordinatorResponse.class, ApiKeys.FIND_COORDINATOR, (short) 3, new FindCoordinatorRequest.Builder(data), timeoutMillis);
        if (response.data().errorCode() != 0) return response.data().errorCode();
        coordinator = coordinator.moveTo(response.data().host() + ":" + response.data().port(), timeoutMillis);
        return 0;
    }

    /** InitProducerId; a successful response replaces this writer's identity. Returns the error. */
    int init(int version, int transactionTimeoutMillis, int timeoutMillis) throws IOException {
        var data = new InitProducerIdRequestData().setTransactionalId(transactionalId).setTransactionTimeoutMs(transactionTimeoutMillis).setProducerId(-1).setProducerEpoch((short) -1);
        var response = coordinator.call(InitProducerIdResponse.class, ApiKeys.INIT_PRODUCER_ID, (short) version, new InitProducerIdRequest.Builder(data), timeoutMillis);
        int error = response.data().errorCode();
        if (error == 0) {
            producerId = response.data().producerId();
            epoch = response.data().producerEpoch();
            sequence = 0;
        }
        return error;
    }

    /** AddPartitionsToTxn (v3) for partition zero with this identity; returns the partition's error. */
    int enrol(int timeoutMillis) throws IOException {
        var builder = AddPartitionsToTxnRequest.Builder.forClient(transactionalId, producerId, epoch, List.of(new TopicPartition(topic, 0)));
        var data = coordinator.call(AddPartitionsToTxnResponse.class, ApiKeys.ADD_PARTITIONS_TO_TXN, (short) 3, builder, timeoutMillis).data();
        var topics = data.resultsByTopicV3AndBelow();
        if (!data.resultsByTransaction().isEmpty() || topics.size() != 1 || !topics.iterator().next().name().equals(topic)) throw new IOException("the AddPartitionsToTxn response does not name exactly topic " + topic);
        var partitions = topics.iterator().next().resultsByPartition();
        if (partitions.size() != 1 || partitions.iterator().next().partitionIndex() != 0) throw new IOException("the AddPartitionsToTxn response does not name exactly partition 0");
        return partitions.iterator().next().partitionErrorCode();
    }

    /** A transactional Produce (v7) of one record at the next sequence, sent to the leader of partition zero; only an accepted record advances the sequence. */
    int produce(String value, int timeoutMillis) throws IOException {
        if (leader == null) leader = ProtocolWire.open(leaderAddress(timeoutMillis), timeoutMillis);
        var records = MemoryRecords.withTransactionalRecords(RecordBatch.CURRENT_MAGIC_VALUE, 0L, Compression.NONE, producerId, epoch, sequence, RecordBatch.NO_PARTITION_LEADER_EPOCH,
                new SimpleRecord(value.getBytes(StandardCharsets.UTF_8)));
        var data = new ProduceRequestData().setTransactionalId(transactionalId).setAcks((short) -1).setTimeoutMs(timeoutMillis);
        data.topicData().add(new ProduceRequestData.TopicProduceData().setName(topic).setPartitionData(List.of(new ProduceRequestData.PartitionProduceData().setIndex(0).setRecords(records))));
        var response = leader.call(ProduceResponse.class, ApiKeys.PRODUCE, (short) 7, ProduceRequest.forMagic(RecordBatch.CURRENT_MAGIC_VALUE, data), timeoutMillis);
        var answered = response.data().responses().stream().filter(t -> topic.equals(t.name())).flatMap(t -> t.partitionResponses().stream()).filter(p -> p.index() == 0).toList();
        if (answered.size() != 1) throw new IOException("the Produce response does not name partition 0 exactly once");
        int error = answered.get(0).errorCode();
        if (error == 0) sequence++;
        return error;
    }

    /** AddOffsetsToTxn (v3) tying the transaction to {@code group} with this identity; returns the error. */
    int addOffsets(String group, int timeoutMillis) throws IOException {
        var data = new org.apache.kafka.common.message.AddOffsetsToTxnRequestData().setTransactionalId(transactionalId).setProducerId(producerId).setProducerEpoch(epoch).setGroupId(group);
        return coordinator.call(org.apache.kafka.common.requests.AddOffsetsToTxnResponse.class, ApiKeys.ADD_OFFSETS_TO_TXN, (short) 3,
                new org.apache.kafka.common.requests.AddOffsetsToTxnRequest.Builder(data), timeoutMillis).data().errorCode();
    }

    /**
     * TxnOffsetCommit (v3) of {@code offset} for partition zero of the topic, sent over the group coordinator's connection with this identity and no member: the offset stays pending until
     * the transaction ends. Returns the error the broker answered for the partition.
     */
    int commitOffset(ProtocolWire groupCoordinator, String group, long offset, int timeoutMillis) throws IOException {
        var partition = new org.apache.kafka.common.message.TxnOffsetCommitRequestData.TxnOffsetCommitRequestPartition().setPartitionIndex(0).setCommittedOffset(offset)
                .setCommittedLeaderEpoch(-1).setCommittedMetadata("");
        var data = new org.apache.kafka.common.message.TxnOffsetCommitRequestData().setTransactionalId(transactionalId).setGroupId(group).setProducerId(producerId).setProducerEpoch(epoch)
                .setGenerationId(-1).setMemberId("").setTopics(List.of(new org.apache.kafka.common.message.TxnOffsetCommitRequestData.TxnOffsetCommitRequestTopic().setName(topic).setPartitions(List.of(partition))));
        var response = groupCoordinator.call(org.apache.kafka.common.requests.TxnOffsetCommitResponse.class, ApiKeys.TXN_OFFSET_COMMIT, (short) 3,
                new org.apache.kafka.common.requests.TxnOffsetCommitRequest.Builder(data), timeoutMillis);
        var answered = response.data().topics().stream().filter(t -> topic.equals(t.name())).flatMap(t -> t.partitions().stream()).filter(p -> p.partitionIndex() == 0).toList();
        if (answered.size() != 1) throw new IOException("the TxnOffsetCommit response does not name partition 0 exactly once");
        return answered.get(0).errorCode();
    }

    /** Where partition zero of {@code topic} is led and the id the cluster gave the topic, asked of the connection this writer holds (Metadata v12). */
    Route route(int timeoutMillis) throws IOException {
        var metadata = coordinator.call(MetadataResponse.class, ApiKeys.METADATA, (short) 12, new MetadataRequest.Builder(List.of(topic), false), timeoutMillis);
        var entry = metadata.data().topics().stream().filter(t -> topic.equals(t.name())).findFirst().orElseThrow(() -> new IOException("the Metadata response does not name " + topic));
        if (entry.errorCode() != 0) throw new IOException("Metadata for " + topic + " answered error " + entry.errorCode());
        int leaderId = entry.partitions().stream().filter(p -> p.partitionIndex() == 0).findFirst().orElseThrow(() -> new IOException("no partition 0")).leaderId();
        var broker = metadata.data().brokers().find(leaderId);
        if (broker == null) throw new IOException("the leader " + leaderId + " is not in the broker directory");
        var id = entry.topicId();
        return new Route(leaderId, broker.host() + ":" + broker.port(), String.format("%016x%016x", id.getMostSignificantBits(), id.getLeastSignificantBits()));
    }

    record Route(int broker, String address, String topicId) {}

    /** EndTxn; {@code epochDelta} offsets the epoch deliberately, for a stale identity. */
    int end(boolean commit, int epochDelta, int version, int timeoutMillis) throws IOException {
        var data = new EndTxnRequestData().setTransactionalId(transactionalId).setProducerId(producerId).setProducerEpoch((short) (epoch + epochDelta)).setCommitted(commit);
        return coordinator.call(EndTxnResponse.class, ApiKeys.END_TXN, (short) version, new EndTxnRequest.Builder(data), timeoutMillis).data().errorCode();
    }

    /** The advertised address of the leader of partition zero, asked of the connection this writer already holds. */
    private String leaderAddress(int timeoutMillis) throws IOException {
        var metadata = coordinator.call(MetadataResponse.class, ApiKeys.METADATA, (short) 9, new MetadataRequest.Builder(List.of(topic), false), timeoutMillis);
        var entry = metadata.data().topics().find(topic);
        if (entry == null || entry.errorCode() != 0) throw new IOException("the Metadata response does not describe " + topic);
        int leaderId = entry.partitions().stream().filter(p -> p.partitionIndex() == 0).findFirst().orElseThrow(() -> new IOException("no partition 0")).leaderId();
        var broker = metadata.data().brokers().find(leaderId);
        if (broker == null) throw new IOException("the leader " + leaderId + " is not in the broker directory");
        return broker.host() + ":" + broker.port();
    }

    @Override public void close() {
        coordinator.close();
        if (leader != null) leader.close();
    }
}
