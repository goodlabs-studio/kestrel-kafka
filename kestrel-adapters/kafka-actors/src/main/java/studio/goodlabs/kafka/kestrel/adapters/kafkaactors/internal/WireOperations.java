// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.ListOffsetsRequestData.ListOffsetsPartition;
import org.apache.kafka.common.message.ListOffsetsRequestData.ListOffsetsTopic;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.record.MemoryRecords;
import org.apache.kafka.common.record.SimpleRecord;
import org.apache.kafka.common.requests.FetchRequest;
import org.apache.kafka.common.requests.FetchResponse;
import org.apache.kafka.common.requests.ListOffsetsRequest;
import org.apache.kafka.common.requests.ListOffsetsResponse;
import org.apache.kafka.common.requests.MetadataRequest;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.common.requests.ProduceRequest;
import org.apache.kafka.common.requests.ProduceResponse;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolExchangeReport;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/**
 * Exact-wire requests with the stated version and fields, one request in flight, the answer decoded and compared with the
 * declared expectation. No client library retries, routes or caches on their behalf. Each result is the actual response of
 * one request; whether the backend then behaved correctly is decided by independent witnesses, not by this class.
 */
final class WireOperations {
    private static final String CLIENT = "kestrel-wire";
    private WireOperations() {}

    private static String hex(Uuid id) {
        if (Uuid.ZERO_UUID.equals(id)) return "";
        return String.format("%016x%016x", id.getMostSignificantBits(), id.getLeastSignificantBits());
    }

    private static MetadataResponse metadataOf(WireConnection wire, String topic, int version, boolean autoCreate, int timeoutMillis) throws IOException {
        return wire.call(MetadataResponse.class, ApiKeys.METADATA, (short) version,
                new MetadataRequest.Builder(List.of(topic), autoCreate, (short) version, (short) version), CLIENT, timeoutMillis);
    }

    /**
     * The share coordinator for one partition, then the group coordinator, on the one retained connection. The topic UUID is the one
     * the broker itself advertised in Metadata (v12), never supplied by the plan; the share key is the v6 wire key built from it,
     * with key type 2, and the group lookup is the ordinary v4 request. Nothing is retried or reinterpreted.
     */
    static studio.goodlabs.kafka.kestrel.domain.assertion.ShareCoordinatorReport.Receipt shareCoordinator(WireConnection wire, ActionId ordinal,
            studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.ShareCoordinatorLookup a) throws IOException {
        var key = a.key();
        var topic = metadataOf(wire, key.topic(), 12, false, a.timeoutMillis()).data().topics().stream()
                .filter(t -> key.topic().equals(t.name())).findFirst()
                .orElseThrow(() -> new IllegalStateException("Metadata response does not name " + key.topic()));
        if (topic.errorCode() != 0) throw new IllegalStateException("Metadata for " + key.topic() + " answered error " + topic.errorCode());
        var topicId = hex(topic.topicId());
        var share = coordinator(wire, 6, SHARE_KEY_TYPE, key.wireKey(topicId), a.timeoutMillis());
        var group = coordinator(wire, 4, GROUP_KEY_TYPE, key.group(), a.timeoutMillis());
        return new studio.goodlabs.kafka.kestrel.domain.assertion.ShareCoordinatorReport.Receipt(a.actor(), ordinal, key, topicId, share, group);
    }
    private static final byte GROUP_KEY_TYPE = 0, SHARE_KEY_TYPE = 2;
    private static studio.goodlabs.kafka.kestrel.domain.assertion.CoordinatorDiscoveryReport.Key coordinator(WireConnection wire, int version,
            byte keyType, String key, int timeoutMillis) throws IOException {
        var data = new org.apache.kafka.common.message.FindCoordinatorRequestData().setKeyType(keyType).setCoordinatorKeys(List.of(key));
        var response = wire.call(org.apache.kafka.common.requests.FindCoordinatorResponse.class, ApiKeys.FIND_COORDINATOR, (short) version,
                new org.apache.kafka.common.requests.FindCoordinatorRequest.Builder(data), CLIENT, timeoutMillis);
        var answers = response.coordinators();
        if (answers.size() != 1 || !answers.get(0).key().equals(key)) throw new IllegalStateException("the coordinator answer does not name the one key asked for");
        var got = answers.get(0);
        return got.errorCode() == 0
                ? new studio.goodlabs.kafka.kestrel.domain.assertion.CoordinatorDiscoveryReport.Key(got.key(), 0, got.nodeId(), got.host() + ":" + got.port())
                : new studio.goodlabs.kafka.kestrel.domain.assertion.CoordinatorDiscoveryReport.Key(got.key(), got.errorCode(), -1, "");
    }

    /** One exact named Metadata request and its response as typed observations. */
    static ProtocolExchangeReport.Metadata metadata(WireConnection wire, ActionId ordinal, WireMetadata a) throws IOException {
        var response = metadataOf(wire, a.topic(), a.version(), a.allowAutoCreation(), a.timeoutMillis());
        var topic = response.data().topics().stream().filter(t -> a.topic().equals(t.name())).findFirst()
                .orElseThrow(() -> new IllegalStateException("Metadata response does not name " + a.topic()));
        var partitions = topic.partitions().stream().map(p -> new ProtocolExchangeReport.Partition(p.partitionIndex(), p.errorCode(),
                p.leaderId(), p.replicaNodes(), p.offlineReplicas())).toList();
        var brokers = response.data().brokers().stream().map(b -> b.nodeId()).sorted().toList();
        return new ProtocolExchangeReport.Metadata(a.actor(), ordinal, a.topic(), topic.errorCode(), partitions, brokers,
                topic.errorCode() == 0 && a.version() >= 10 ? hex(topic.topicId()) : "", java.util.OptionalInt.empty());
    }

    /** The advertised leader, its leader epoch and the topic ID of one partition, from one exact v12 Metadata exchange: {broker, epoch, topicId}. */
    static Object[] leaderEpoch(WireConnection wire, String topic, int partition, int timeoutMillis) throws IOException {
        var response = metadataOf(wire, topic, 12, false, timeoutMillis);
        var entry = response.data().topics().stream().filter(t -> topic.equals(t.name())).findFirst()
                .orElseThrow(() -> new IllegalStateException("Metadata response does not name " + topic));
        if (entry.errorCode() != 0) throw new IllegalStateException("Metadata for " + topic + " answered error " + entry.errorCode());
        var p = entry.partitions().stream().filter(x -> x.partitionIndex() == partition).findFirst()
                .orElseThrow(() -> new IllegalStateException("no partition " + partition));
        return new Object[] {p.leaderId(), p.leaderEpoch(), hex(entry.topicId())};
    }

    /** The leader of one partition as ONE v12 Metadata response advertises it: the broker id, the endpoint of that broker and the topic ID, never combined from separate exchanges. */
    record LeaderRoute(int broker, String address, String topicId) {}
    static LeaderRoute leaderRoute(WireConnection wire, String topic, int partition, int timeoutMillis) throws IOException {
        var response = metadataOf(wire, topic, 12, false, timeoutMillis);
        var entry = response.data().topics().stream().filter(t -> topic.equals(t.name())).findFirst()
                .orElseThrow(() -> new IllegalStateException("Metadata response does not name " + topic));
        if (entry.errorCode() != 0) throw new IllegalStateException("Metadata for " + topic + " answered error " + entry.errorCode());
        var p = entry.partitions().stream().filter(x -> x.partitionIndex() == partition).findFirst()
                .orElseThrow(() -> new IllegalStateException("no partition " + partition));
        if (p.errorCode() != 0 || p.leaderId() < 0) throw new IllegalStateException("partition " + partition + " has no advertised leader");
        var broker = response.data().brokers().stream().filter(x -> x.nodeId() == p.leaderId()).findFirst()
                .orElseThrow(() -> new IllegalStateException("leader is not in the broker directory"));
        return new LeaderRoute(p.leaderId(), broker.host() + ":" + broker.port(), hex(entry.topicId()));
    }

    /** One exact v4 OffsetForLeaderEpoch (consumer form) on {@code wire}: the partition's error, the epoch it names and its end offset. */
    static studio.goodlabs.kafka.kestrel.domain.assertion.LeaderEpochReport.Result epochEndOffset(WireConnection wire, String topic, int partition,
            int currentEpoch, int requestedEpoch, int timeoutMillis) throws IOException {
        var partitions = new org.apache.kafka.common.message.OffsetForLeaderEpochRequestData.OffsetForLeaderTopicCollection();
        partitions.add(new org.apache.kafka.common.message.OffsetForLeaderEpochRequestData.OffsetForLeaderTopic().setTopic(topic).setPartitions(
                List.of(new org.apache.kafka.common.message.OffsetForLeaderEpochRequestData.OffsetForLeaderPartition().setPartition(partition)
                        .setCurrentLeaderEpoch(currentEpoch).setLeaderEpoch(requestedEpoch))));
        var response = wire.call(org.apache.kafka.common.requests.OffsetsForLeaderEpochResponse.class, ApiKeys.OFFSET_FOR_LEADER_EPOCH, (short) 4,
                org.apache.kafka.common.requests.OffsetsForLeaderEpochRequest.Builder.forConsumer(partitions), CLIENT, timeoutMillis);
        var result = response.data().topics().stream().filter(t -> topic.equals(t.topic())).flatMap(t -> t.partitions().stream())
                .filter(x -> x.partition() == partition).findFirst()
                .orElseThrow(() -> new IllegalStateException("OffsetForLeaderEpoch response names no partition " + partition));
        return new studio.goodlabs.kafka.kestrel.domain.assertion.LeaderEpochReport.Result(result.errorCode(), result.leaderEpoch(), result.endOffset());
    }

    /** The broker directory one exact Metadata exchange advertises: node id to host:port. */
    static java.util.Map<Integer, String> brokers(WireConnection wire, int timeoutMillis) throws IOException {
        var response = wire.call(MetadataResponse.class, ApiKeys.METADATA, (short) 9,
                new MetadataRequest.Builder(List.of(), false, (short) 9, (short) 9), CLIENT, timeoutMillis);
        var directory = new java.util.TreeMap<Integer, String>();
        for (var b : response.data().brokers()) directory.put(b.nodeId(), b.host() + ":" + b.port());
        return directory;
    }

    /** One exact InitProducerId v1 for {@code transactionalId} on {@code wire}: the answer's error. */
    static int initAt(WireConnection wire, String transactionalId, int timeoutMillis) throws IOException {
        var data = new org.apache.kafka.common.message.InitProducerIdRequestData().setTransactionalId(transactionalId)
                .setTransactionTimeoutMs(60_000).setProducerId(-1).setProducerEpoch((short) -1);
        return wire.call(org.apache.kafka.common.requests.InitProducerIdResponse.class, ApiKeys.INIT_PRODUCER_ID, (short) 1,
                new org.apache.kafka.common.requests.InitProducerIdRequest.Builder(data), CLIENT, timeoutMillis).data().errorCode();
    }

    /** Where the SUT advertises the leader of {@code partition}: the host and port a fresh connection must use. */
    static String leaderAddress(WireConnection wire, String topic, int partition, int timeoutMillis) throws IOException {
        var response = metadataOf(wire, topic, 9, false, timeoutMillis);
        var entry = response.data().topics().stream().filter(t -> topic.equals(t.name())).findFirst()
                .orElseThrow(() -> new IllegalStateException("Metadata response does not name " + topic));
        if (entry.errorCode() != 0) throw new IllegalStateException("Metadata for " + topic + " answered error " + entry.errorCode());
        var p = entry.partitions().stream().filter(x -> x.partitionIndex() == partition).findFirst()
                .orElseThrow(() -> new IllegalStateException("no partition " + partition));
        if (p.errorCode() != 0 || p.leaderId() < 0) throw new IllegalStateException("partition " + partition + " has no advertised leader");
        var broker = response.data().brokers().stream().filter(b -> b.nodeId() == p.leaderId()).findFirst()
                .orElseThrow(() -> new IllegalStateException("leader is not in the broker directory"));
        return broker.host() + ":" + broker.port();
    }

    /**
     * One raw acks=all Produce of a single record, as a client that is not the actor's native producer would send it. The broker is told
     * to give up after {@code requestMillis}; the socket read is bounded by {@code socketMillis}. The partition error is returned, and a
     * connection the peer ends surfaces as the exception the read raised, for the caller to classify; nothing is retried.
     */
    static int rawProduce(WireConnection wire, String topic, int partition, String value, int requestMillis, int socketMillis) throws IOException {
        final int version = 7;
        var records = MemoryRecords.withRecords(org.apache.kafka.common.record.RecordBatch.CURRENT_MAGIC_VALUE,
                org.apache.kafka.common.compress.Compression.NONE, new SimpleRecord(value.getBytes(StandardCharsets.UTF_8)));
        var data = new ProduceRequestData().setAcks((short) -1).setTimeoutMs(requestMillis);
        data.topicData().add(new ProduceRequestData.TopicProduceData().setName(topic).setPartitionData(
                List.of(new ProduceRequestData.PartitionProduceData().setIndex(partition).setRecords(records))));
        var response = wire.call(ProduceResponse.class, ApiKeys.PRODUCE, (short) version, ProduceRequest.forMagic(
                ProduceRequest.requiredMagicForVersion((short) version), data), CLIENT, socketMillis);
        return response.data().responses().stream().filter(t -> topic.equals(t.name())).flatMap(t -> t.partitionResponses().stream())
                .filter(p -> p.index() == partition).findFirst()
                .orElseThrow(() -> new IllegalStateException("Produce response names no partition " + partition)).errorCode();
    }

    /** One non-idempotent, acks=all Produce of a single record at the stated version; returns the partition error. */
    static int produce(WireConnection wire, String topic, WireProduce a) throws IOException {
        var records = MemoryRecords.withRecords(org.apache.kafka.common.record.RecordBatch.CURRENT_MAGIC_VALUE, org.apache.kafka.common.compress.Compression.NONE, new SimpleRecord(a.value().getBytes(StandardCharsets.UTF_8)));
        var data = new ProduceRequestData().setAcks((short) -1).setTimeoutMs(a.timeoutMillis());
        data.topicData().add(new ProduceRequestData.TopicProduceData().setName(topic).setPartitionData(
                List.of(new ProduceRequestData.PartitionProduceData().setIndex(a.partition()).setRecords(records))));
        var response = wire.call(ProduceResponse.class, ApiKeys.PRODUCE, (short) a.version(), ProduceRequest.forMagic(
                ProduceRequest.requiredMagicForVersion((short) a.version()), data), CLIENT, a.timeoutMillis());
        var topicResponse = response.data().responses().stream().filter(t -> topic.equals(t.name())).findFirst()
                .orElseThrow(() -> new IllegalStateException("Produce response does not name " + topic));
        return topicResponse.partitionResponses().stream().filter(p -> p.index() == a.partition()).findFirst()
                .orElseThrow(() -> new IllegalStateException("Produce response does not name partition " + a.partition())).errorCode();
    }

    /** One single-record Produce at the stated version and acks; empty when acks is zero, which has no response to read. */
    static java.util.OptionalInt produceWithAcks(WireConnection wire, String topic, int partition, int version, int acks, String value, int timeoutMillis) throws IOException {
        var records = MemoryRecords.withRecords(org.apache.kafka.common.record.RecordBatch.CURRENT_MAGIC_VALUE, org.apache.kafka.common.compress.Compression.NONE,
                new SimpleRecord(value.getBytes(StandardCharsets.UTF_8)));
        var data = new ProduceRequestData().setAcks((short) acks).setTimeoutMs(timeoutMillis);
        data.topicData().add(new ProduceRequestData.TopicProduceData().setName(topic).setPartitionData(
                List.of(new ProduceRequestData.PartitionProduceData().setIndex(partition).setRecords(records))));
        var builder = ProduceRequest.forMagic(ProduceRequest.requiredMagicForVersion((short) version), data);
        if (acks == 0) {
            wire.send(ApiKeys.PRODUCE, (short) version, builder, CLIENT, timeoutMillis);
            return java.util.OptionalInt.empty();
        }
        var response = wire.call(ProduceResponse.class, ApiKeys.PRODUCE, (short) version, builder, CLIENT, timeoutMillis);
        return java.util.OptionalInt.of(response.data().responses().stream().filter(t -> topic.equals(t.name())).flatMap(t -> t.partitionResponses().stream())
                .filter(p -> p.index() == partition).findFirst().orElseThrow(() -> new IllegalStateException("Produce response names no partition " + partition)).errorCode());
    }

    /** One Produce at the stated version and acks naming several topic-partitions; the error of each entity, by partition. */
    static java.util.Map<studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition, Integer> batchProduce(WireConnection wire, WireBatchProduce a) throws IOException {
        var data = new ProduceRequestData().setAcks((short) a.acks()).setTimeoutMs(a.timeoutMillis());
        var byTopic = new java.util.LinkedHashMap<String, java.util.List<ProduceRequestData.PartitionProduceData>>();
        for (var e : a.entities()) {
            var records = MemoryRecords.withRecords(org.apache.kafka.common.record.RecordBatch.CURRENT_MAGIC_VALUE, org.apache.kafka.common.compress.Compression.NONE,
                    new SimpleRecord(e.value().getBytes(StandardCharsets.UTF_8)));
            byTopic.computeIfAbsent(e.partition().topic(), t -> new ArrayList<>())
                    .add(new ProduceRequestData.PartitionProduceData().setIndex(e.partition().partition()).setRecords(records));
        }
        byTopic.forEach((topic, partitions) -> data.topicData().add(new ProduceRequestData.TopicProduceData().setName(topic).setPartitionData(partitions)));
        var response = wire.call(ProduceResponse.class, ApiKeys.PRODUCE, (short) a.version(), ProduceRequest.forMagic(
                ProduceRequest.requiredMagicForVersion((short) a.version()), data), CLIENT, a.timeoutMillis());
        var errors = new java.util.LinkedHashMap<studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition, Integer>();
        for (var topic : response.data().responses())
            for (var p : topic.partitionResponses())
                errors.put(new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition(topic.name(), p.index()), (int) p.errorCode());
        return errors;
    }

    /**
     * A leader epoch the plan states is sent or the exchange is refused: the Kafka serializer drops an ignorable field that a version does
     * not have, which would send a different request from the one the plan states. The version itself is never judged here (the target
     * decides which versions exist, at preflight); this is only the field's own first version.
     */
    private static void requireEpochField(String request, int version, int firstVersionWithEpoch, boolean epochStated) {
        if (epochStated && version < firstVersionWithEpoch) {
            throw new IllegalStateException(request + " version " + version + " has no leader epoch (it starts at version " + firstVersionWithEpoch
                    + "): the epoch the plan states would be dropped from the request, so the exchange is refused instead");
        }
    }

    /** One exact ListOffsets request; returns the partition error and offset. */
    static long[] listOffset(WireConnection wire, String topic, int partition, int version, long timestamp, int epoch, int timeoutMillis) throws IOException {
        requireEpochField("ListOffsets", version, 4, epoch >= 0);
        var builder = ListOffsetsRequest.Builder.forConsumer(true, IsolationLevel.READ_UNCOMMITTED)
                .setTargetTimes(List.of(new ListOffsetsTopic().setName(topic).setPartitions(List.of(
                        new ListOffsetsPartition().setPartitionIndex(partition).setTimestamp(timestamp).setCurrentLeaderEpoch(epoch)))));
        var response = wire.call(ListOffsetsResponse.class, ApiKeys.LIST_OFFSETS, (short) version, builder, CLIENT, timeoutMillis);
        var p = response.data().topics().stream().filter(t -> topic.equals(t.name())).flatMap(t -> t.partitions().stream())
                .filter(x -> x.partitionIndex() == partition).findFirst()
                .orElseThrow(() -> new IllegalStateException("ListOffsets response does not name partition " + partition));
        return new long[] {p.errorCode(), p.offset()};
    }

    /** One exact Fetch (name-addressed, versions up to 12) from offset zero; returns the partition error. */
    static int fetch(WireConnection wire, String topic, WirePartitionRead a) throws IOException {
        requireEpochField("Fetch", a.version(), 9, a.currentEpoch() >= 0);
        var part = new FetchRequest.PartitionData(Uuid.ZERO_UUID, 0L, -1L, 1024 * 1024,
                a.currentEpoch() < 0 ? Optional.empty() : Optional.of(a.currentEpoch()));
        var builder = FetchRequest.Builder.forConsumer((short) a.version(), 500, 1, Map.of(new TopicPartition(topic, a.partition()), part));
        var response = wire.call(FetchResponse.class, ApiKeys.FETCH, (short) a.version(), builder, CLIENT, a.timeoutMillis());
        var results = new ArrayList<Integer>();
        response.data().responses().stream().filter(t -> topic.equals(t.topic())).flatMap(t -> t.partitions().stream())
                .filter(p -> p.partitionIndex() == a.partition()).forEach(p -> results.add((int) p.errorCode()));
        if (results.size() != 1) throw new IllegalStateException("Fetch response does not name partition " + a.partition() + " exactly once");
        return results.get(0);
    }

}
