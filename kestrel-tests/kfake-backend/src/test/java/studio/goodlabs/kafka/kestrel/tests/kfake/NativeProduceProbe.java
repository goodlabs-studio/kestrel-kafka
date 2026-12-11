// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.OptionalInt;
import org.apache.kafka.common.message.MetadataResponseData;
import org.apache.kafka.common.message.OffsetCommitRequestData;
import org.apache.kafka.common.message.OffsetCommitResponseData;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.message.ProduceResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.requests.AbstractRequest;
import org.apache.kafka.common.requests.MetadataRequest;
import studio.goodlabs.kafka.kestrel.fixture.kafka.KafkaClientsFixture;
import org.apache.kafka.common.requests.ProduceRequest;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.requests.ResponseHeader;
import studio.goodlabs.kafka.kestrel.fixture.kafka.KafkaRecordsFixture;

/**
 * Requests written by hand on a raw connection, and their responses read exactly as encoded. Nothing here is a Kafka client: no
 * retry, no interpretation of an error code, so what the backend answered is what is returned. It exists because a Kafka client
 * absorbs some codes (a duplicate sequence number is an acknowledged duplicate to it) and reports one error for a request whose
 * partitions fared differently, and the injection of such a code can be proven only by reading the response itself.
 */
final class NativeProduceProbe {

    /** Produce version 7 and OffsetCommit version 7: not flexible, they name their topics and carry an error code per partition. */
    private static final short VERSION = 7;

    private NativeProduceProbe() {}

    /** The error code of {@code topic}-{@code partition} in the answer to one Produce of one record, sent to {@code address}. */
    static OptionalInt errorCode(String address, String topic, int partition) {
        Integer code = produceCodes(address, topic, partition).get(partition);
        return code == null ? OptionalInt.empty() : OptionalInt.of(code);
    }

    /** The error code of each partition in the answer to ONE Produce of one record to each of {@code partitions}. */
    static Map<Integer, Integer> produceCodes(String address, String topic, int... partitions) {
        ProduceRequestData data = new ProduceRequestData().setAcks((short) 1).setTimeoutMs(10_000).setTransactionalId(null);
        ProduceRequestData.TopicProduceData topicData = new ProduceRequestData.TopicProduceData().setName(topic);
        for (int partition : partitions) {
            ByteBuffer records = KafkaRecordsFixture.batch(KafkaRecordsFixture.Codec.NONE, "native".getBytes());
            topicData.partitionData().add(KafkaRecordsFixture.withRecords(new ProduceRequestData.PartitionProduceData().setIndex(partition), records));
        }
        data.topicData().add(topicData);
        ProduceRequest request = new ProduceRequest.Builder(VERSION, VERSION, data).build(VERSION);
        ByteBuffer answer = exchange(address, ApiKeys.PRODUCE, request);
        Map<Integer, Integer> codes = new LinkedHashMap<>();
        for (var topicResponse : new ProduceResponseData(new ByteBufferAccessor(answer), VERSION).responses()) {
            if (topicResponse.name().equals(topic)) {
                for (var partitionResponse : topicResponse.partitionResponses()) {
                    codes.put(partitionResponse.index(), (int) partitionResponse.errorCode());
                }
            }
        }
        return codes;
    }

    /** The error code and the throttle time of the answer to one Produce of one record to {@code topic}-{@code partition}, read as encoded. */
    static Map<String, String> produceReported(String address, String topic, int partition) {
        ProduceRequestData data = new ProduceRequestData().setAcks((short) 1).setTimeoutMs(10_000).setTransactionalId(null);
        ProduceRequestData.TopicProduceData topicData = new ProduceRequestData.TopicProduceData().setName(topic);
        ByteBuffer records = KafkaRecordsFixture.batch(KafkaRecordsFixture.Codec.NONE, "native".getBytes());
        topicData.partitionData().add(KafkaRecordsFixture.withRecords(new ProduceRequestData.PartitionProduceData().setIndex(partition), records));
        data.topicData().add(topicData);
        ProduceRequest request = new ProduceRequest.Builder(VERSION, VERSION, data).build(VERSION);
        ProduceResponseData response = new ProduceResponseData(new ByteBufferAccessor(exchange(address, ApiKeys.PRODUCE, request)), VERSION);
        Map<String, String> reported = new LinkedHashMap<>();
        for (var topicResponse : response.responses()) {
            if (topicResponse.name().equals(topic)) {
                for (var partitionResponse : topicResponse.partitionResponses()) {
                    if (partitionResponse.index() == partition) {
                        reported.put("partitionError", Integer.toString(partitionResponse.errorCode()));
                    }
                }
            }
        }
        reported.put("throttle", Integer.toString(response.throttleTimeMs()));
        return reported;
    }

    /** The throttle time of the answer to one Produce of one record to {@code topic}-{@code partition}, read as encoded. */
    static int produceThrottle(String address, String topic, int partition) {
        ProduceRequestData data = new ProduceRequestData().setAcks((short) 1).setTimeoutMs(10_000).setTransactionalId(null);
        ProduceRequestData.TopicProduceData topicData = new ProduceRequestData.TopicProduceData().setName(topic);
        ByteBuffer records = KafkaRecordsFixture.batch(KafkaRecordsFixture.Codec.NONE, "native".getBytes());
        topicData.partitionData().add(KafkaRecordsFixture.withRecords(new ProduceRequestData.PartitionProduceData().setIndex(partition), records));
        data.topicData().add(topicData);
        ProduceRequest request = new ProduceRequest.Builder(VERSION, VERSION, data).build(VERSION);
        return new ProduceResponseData(new ByteBufferAccessor(exchange(address, ApiKeys.PRODUCE, request)), VERSION).throttleTimeMs();
    }

    /** What the broker at {@code address} answers to one Metadata request for {@code topic}, read as encoded (partition 0). */
    static studio.goodlabs.kafka.kestrel.contract.ResponsePatchContract.MetadataAnswer metadata(String address, String topic) {
        MetadataRequest request = new MetadataRequest.Builder(java.util.List.of(topic), false).build(VERSION);
        MetadataResponseData data = new MetadataResponseData(new ByteBufferAccessor(exchange(address, ApiKeys.METADATA, request)), VERSION);
        Map<Integer, String> brokers = new java.util.TreeMap<>();
        data.brokers().forEach(b -> brokers.put(b.nodeId(), b.host() + ":" + b.port()));
        int leader = -1;
        int error = 0;
        java.util.List<Integer> replicas = java.util.List.of();
        java.util.List<Integer> isr = java.util.List.of();
        for (var t : data.topics()) {
            if (t.name().equals(topic)) {
                for (var p : t.partitions()) {
                    if (p.partitionIndex() == 0) {
                        leader = p.leaderId();
                        error = p.errorCode();
                        replicas = new java.util.ArrayList<>(p.replicaNodes());
                        isr = new java.util.ArrayList<>(p.isrNodes());
                    }
                }
            }
        }
        return new studio.goodlabs.kafka.kestrel.contract.ResponsePatchContract.MetadataAnswer(brokers, leader, error, replicas, isr);
    }

    /** The error code of each partition in the answer to ONE OffsetCommit of {@code group} for partitions 0..n of {@code topic}. */
    static Map<Integer, Integer> commitCodes(String address, String topic, String group, long... offsets) {
        OffsetCommitRequestData data = new OffsetCommitRequestData()
                .setGroupId(group)
                .setGenerationIdOrMemberEpoch(-1)
                .setMemberId("")
                .setGroupInstanceId(null);
        OffsetCommitRequestData.OffsetCommitRequestTopic topicData = new OffsetCommitRequestData.OffsetCommitRequestTopic().setName(topic);
        for (int partition = 0; partition < offsets.length; partition++) {
            topicData.partitions().add(new OffsetCommitRequestData.OffsetCommitRequestPartition()
                    .setPartitionIndex(partition)
                    .setCommittedOffset(offsets[partition])
                    .setCommittedLeaderEpoch(-1)
                    .setCommittedMetadata(null));
        }
        data.topics().add(topicData);
        ByteBuffer answer = exchange(address, ApiKeys.OFFSET_COMMIT, data, VERSION);
        Map<Integer, Integer> codes = new LinkedHashMap<>();
        for (var topicResponse : new OffsetCommitResponseData(new ByteBufferAccessor(answer), VERSION).topics()) {
            if (topicResponse.name().equals(topic)) {
                for (var partitionResponse : topicResponse.partitions()) {
                    codes.put(partitionResponse.partitionIndex(), (int) partitionResponse.errorCode());
                }
            }
        }
        return codes;
    }

    /**
     * What ONE OffsetFetch of version 8 naming {@code groups} in this order answers for each of them: the group's error code and the
     * committed offset of {@code topic}-0 (-1 for none), in the order of the answer.
     */
    static Map<String, studio.goodlabs.kafka.kestrel.contract.PartialErrorContract.PartialErrorTraffic.GroupEntry> offsetFetchGroups(
            String address, String topic, java.util.List<String> groups) {
        short version = 8;
        // What OffsetFetchRequest.Builder(groups, requireStable=false, ...) builds at version 8: one entry per group, each
        // asking for partition 0 of the topic. Built directly, because that builder differs between client lines.
        var request = new org.apache.kafka.common.message.OffsetFetchRequestData().setRequireStable(false);
        for (String group : groups) {
            request.groups().add(new org.apache.kafka.common.message.OffsetFetchRequestData.OffsetFetchRequestGroup()
                    .setGroupId(group)
                    .setTopics(java.util.List.of(new org.apache.kafka.common.message.OffsetFetchRequestData.OffsetFetchRequestTopics()
                            .setName(topic)
                            .setPartitionIndexes(java.util.List.of(0)))));
        }
        ByteBuffer answer = exchange(address, ApiKeys.OFFSET_FETCH, request, version);
        Map<String, studio.goodlabs.kafka.kestrel.contract.PartialErrorContract.PartialErrorTraffic.GroupEntry> entries = new LinkedHashMap<>();
        for (var group : new org.apache.kafka.common.message.OffsetFetchResponseData(new ByteBufferAccessor(answer), version).groups()) {
            long offset = -1;
            for (var t : group.topics()) {
                for (var p : t.partitions()) {
                    if (t.name().equals(topic) && p.partitionIndex() == 0) {
                        offset = p.committedOffset();
                    }
                }
            }
            entries.put(group.groupId(),
                    new studio.goodlabs.kafka.kestrel.contract.PartialErrorContract.PartialErrorTraffic.GroupEntry(group.errorCode(), offset));
        }
        return entries;
    }

    /**
     * One request of {@code api} (0: a Produce of one record to {@code topic}-0, 3: a Metadata of {@code topic}) sent with
     * correlation id 1 on a connection of its own, and the answer read as bytes: whether the whole frame arrived, the correlation
     * id it carries, and whether its body decodes as that API's response.
     */
    static studio.goodlabs.kafka.kestrel.contract.FrameCorruptionContract.Answer rawAnswer(String address, int api, String topic) {
        ApiKeys key = api == 0 ? ApiKeys.PRODUCE : ApiKeys.METADATA;
        AbstractRequest request;
        if (api == 0) {
            ProduceRequestData data = new ProduceRequestData().setAcks((short) 1).setTimeoutMs(10_000).setTransactionalId(null);
            ProduceRequestData.TopicProduceData topicData = new ProduceRequestData.TopicProduceData().setName(topic);
            ByteBuffer records = KafkaRecordsFixture.batch(KafkaRecordsFixture.Codec.NONE, "native".getBytes());
            topicData.partitionData().add(KafkaRecordsFixture.withRecords(new ProduceRequestData.PartitionProduceData().setIndex(0), records));
            data.topicData().add(topicData);
            request = new ProduceRequest.Builder(VERSION, VERSION, data).build(VERSION);
        } else {
            request = new MetadataRequest.Builder(java.util.List.of(topic), false).build(VERSION);
        }
        int colon = address.lastIndexOf(':');
        ByteBuffer frame = request.serializeWithHeader(new RequestHeader(key, VERSION, "kestrel-native-probe", 1));
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(address.substring(0, colon), Integer.parseInt(address.substring(colon + 1))), 10_000);
            socket.setSoTimeout(10_000);
            OutputStream out = socket.getOutputStream();
            out.write(ByteBuffer.allocate(4).putInt(frame.remaining()).array());
            byte[] body = new byte[frame.remaining()];
            frame.get(body);
            out.write(body);
            out.flush();

            DataInputStream in = new DataInputStream(socket.getInputStream());
            int declared = in.readInt();
            byte[] answer = new byte[declared];
            int read = 0;
            try {
                while (read < declared) {
                    int n = in.read(answer, read, declared - read);
                    if (n < 0) {
                        break;
                    }
                    read += n;
                }
            } catch (java.net.SocketException e) {
                // a reset ends the frame short, which is what a lost connection is
            }
            if (read < declared) {
                return new studio.goodlabs.kafka.kestrel.contract.FrameCorruptionContract.Answer(false, 0, false, 4 + read);
            }
            ByteBuffer buffer = ByteBuffer.wrap(answer);
            int correlation = buffer.getInt(0);
            boolean decodes;
            try {
                ResponseHeader.parse(buffer, key.responseHeaderVersion(VERSION));
                if (api == 0) {
                    new ProduceResponseData(new ByteBufferAccessor(buffer), VERSION);
                } else {
                    new MetadataResponseData(new ByteBufferAccessor(buffer), VERSION);
                }
                decodes = !buffer.hasRemaining();
            } catch (RuntimeException e) {
                decodes = false;
            }
            return new studio.goodlabs.kafka.kestrel.contract.FrameCorruptionContract.Answer(true, correlation, decodes, 4 + declared);
        } catch (IOException e) {
            throw new AssertionError("the native request failed before an answer began: " + e, e);
        }
    }

    /**
     * The error code of {@code topic}-{@code partition} in the answer of the broker at {@code address} to one Fetch of the
     * partition from offset 0 (version 7: not flexible, it names its topics), 0 for none.
     */
    static int fetchError(String address, String topic, int partition) {
        org.apache.kafka.common.message.FetchRequestData data = new org.apache.kafka.common.message.FetchRequestData()
                .setReplicaId(-1)
                .setMaxWaitMs(0)
                .setMinBytes(0)
                .setMaxBytes(1 << 20)
                .setIsolationLevel((byte) 0)
                .setSessionId(0)
                .setSessionEpoch(-1)
                .setTopics(java.util.List.of(new org.apache.kafka.common.message.FetchRequestData.FetchTopic()
                        .setTopic(topic)
                        .setPartitions(java.util.List.of(new org.apache.kafka.common.message.FetchRequestData.FetchPartition()
                                .setPartition(partition)
                                .setFetchOffset(0)
                                .setPartitionMaxBytes(1 << 20)
                                .setLogStartOffset(-1)
                                .setCurrentLeaderEpoch(-1)))));
        ByteBuffer answer = exchange(address, ApiKeys.FETCH, new org.apache.kafka.common.requests.FetchRequest(data, VERSION));
        org.apache.kafka.common.message.FetchResponseData response =
                new org.apache.kafka.common.message.FetchResponseData(new ByteBufferAccessor(answer), VERSION);
        return response.responses().get(0).partitions().get(0).errorCode();
    }

    /**
     * ONE Fetch of {@code topic}-0 from offset 0 (version 7) that waits up to eight seconds for at least one byte, sent on a connection of
     * its own now; the answer is read as encoded when it arrives.
     */
    static java.util.concurrent.CompletableFuture<studio.goodlabs.kafka.kestrel.contract.PendingRequestContract.FetchAnswer> startFetch(
            String address, String topic) {
        org.apache.kafka.common.message.FetchRequestData data = new org.apache.kafka.common.message.FetchRequestData()
                .setReplicaId(-1)
                .setMaxWaitMs(8_000)
                .setMinBytes(1)
                .setMaxBytes(1 << 20)
                .setIsolationLevel((byte) 0)
                .setSessionId(0)
                .setSessionEpoch(-1)
                .setTopics(java.util.List.of(new org.apache.kafka.common.message.FetchRequestData.FetchTopic()
                        .setTopic(topic)
                        .setPartitions(java.util.List.of(new org.apache.kafka.common.message.FetchRequestData.FetchPartition()
                                .setPartition(0)
                                .setFetchOffset(0)
                                .setPartitionMaxBytes(1 << 20)
                                .setLogStartOffset(-1)
                                .setCurrentLeaderEpoch(-1)))));
        return java.util.concurrent.CompletableFuture.supplyAsync(() -> {
            ByteBuffer answer = exchange(address, ApiKeys.FETCH, new org.apache.kafka.common.requests.FetchRequest(data, VERSION));
            org.apache.kafka.common.message.FetchResponseData response =
                    new org.apache.kafka.common.message.FetchResponseData(new ByteBufferAccessor(answer), VERSION);
            int partitionCode = 0;
            int records = 0;
            for (var topicResponse : response.responses()) {
                for (var partition : topicResponse.partitions()) {
                    partitionCode = partition.errorCode();
                    records += partition.records() == null ? 0 : partition.records().sizeInBytes();
                }
            }
            return new studio.goodlabs.kafka.kestrel.contract.PendingRequestContract.FetchAnswer(response.errorCode(), partitionCode, records);
        });
    }

    /** The error code of the answer to one JoinGroup (version 5: not flexible) of {@code group} with an empty member id. */
    static int joinGroupError(String address, String group) {
        org.apache.kafka.common.message.JoinGroupRequestData data = new org.apache.kafka.common.message.JoinGroupRequestData()
                .setGroupId(group)
                .setSessionTimeoutMs(10_000)
                .setRebalanceTimeoutMs(10_000)
                .setMemberId("")
                .setProtocolType("consumer")
                .setProtocols(new org.apache.kafka.common.message.JoinGroupRequestData.JoinGroupRequestProtocolCollection(java.util.List.of(
                        new org.apache.kafka.common.message.JoinGroupRequestData.JoinGroupRequestProtocol().setName("range").setMetadata(new byte[0])).iterator()));
        short version = 5;
        org.apache.kafka.common.requests.JoinGroupRequest request = new org.apache.kafka.common.requests.JoinGroupRequest.Builder(data).build(version);
        ByteBuffer answer = exchange(address, ApiKeys.JOIN_GROUP, request, version);
        return new org.apache.kafka.common.message.JoinGroupResponseData(new ByteBufferAccessor(answer), version).errorCode();
    }

    /**
     * Two InitProducerId v4 requests of an idempotent producer (no transactional id), with correlation ids {@code firstCorrelation}
     * and the next, written one after the other on one connection of their own; the two answers are read as encoded.
     */
    static java.util.List<studio.goodlabs.kafka.kestrel.contract.RawErrorCodeContract.InitProducerIdAnswer> initProducerIdTwice(
            String address, int firstCorrelation) {
        short version = 4;
        int colon = address.lastIndexOf(':');
        java.util.List<studio.goodlabs.kafka.kestrel.contract.RawErrorCodeContract.InitProducerIdAnswer> answers = new java.util.ArrayList<>();
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(address.substring(0, colon), Integer.parseInt(address.substring(colon + 1))), 10_000);
            socket.setSoTimeout(10_000);
            OutputStream out = socket.getOutputStream();
            DataInputStream in = new DataInputStream(socket.getInputStream());
            for (int i = 0; i < 2; i++) {
                org.apache.kafka.common.requests.InitProducerIdRequest request = new org.apache.kafka.common.requests.InitProducerIdRequest.Builder(
                        new org.apache.kafka.common.message.InitProducerIdRequestData()
                                .setTransactionalId(null).setTransactionTimeoutMs(Integer.MAX_VALUE)).build(version);
                ByteBuffer frame = request.serializeWithHeader(new RequestHeader(ApiKeys.INIT_PRODUCER_ID, version, "kestrel-native-probe", firstCorrelation + i));
                byte[] body = new byte[frame.remaining()];
                frame.get(body);
                out.write(ByteBuffer.allocate(4).putInt(body.length).array());
                out.write(body);
                out.flush();

                byte[] answer = new byte[in.readInt()];
                in.readFully(answer);
                ByteBuffer buffer = ByteBuffer.wrap(answer);
                ResponseHeader responseHeader = ResponseHeader.parse(buffer, ApiKeys.INIT_PRODUCER_ID.responseHeaderVersion(version));
                org.apache.kafka.common.message.InitProducerIdResponseData data =
                        new org.apache.kafka.common.message.InitProducerIdResponseData(new ByteBufferAccessor(buffer), version);
                if (buffer.hasRemaining()) {
                    throw new AssertionError("the InitProducerId answer has " + buffer.remaining() + " bytes more than its schema");
                }
                answers.add(new studio.goodlabs.kafka.kestrel.contract.RawErrorCodeContract.InitProducerIdAnswer(
                        responseHeader.correlationId(), data.errorCode(), data.producerId(), data.producerEpoch()));
            }
            return answers;
        } catch (IOException e) {
            throw new AssertionError("the native InitProducerId got no answer: " + e, e);
        }
    }
    /** Sends one request on a connection of its own and returns the body of the answer, past its header. */
    private static ByteBuffer exchange(String address, ApiKeys api, AbstractRequest request) {
        return exchange(address, api, request, VERSION);
    }

    private static ByteBuffer exchange(String address, ApiKeys api, AbstractRequest request, short version) {
        RequestHeader header = new RequestHeader(api, version, "kestrel-native-probe", 1);
        return send(address, api, version, request.serializeWithHeader(header));
    }

    /** Sends a generated message as it is, without a request builder, whose shape differs between client lines. */
    private static ByteBuffer exchange(String address, ApiKeys api, org.apache.kafka.common.protocol.ApiMessage data, short version) {
        RequestHeader header = new RequestHeader(api, version, "kestrel-native-probe", 1);
        return send(address, api, version, KafkaClientsFixture.serializeWithHeader(header, data));
    }

    private static ByteBuffer send(String address, ApiKeys api, short version, ByteBuffer frame) {
        int colon = address.lastIndexOf(':');
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(address.substring(0, colon), Integer.parseInt(address.substring(colon + 1))), 10_000);
            socket.setSoTimeout(10_000);
            OutputStream out = socket.getOutputStream();
            out.write(ByteBuffer.allocate(4).putInt(frame.remaining()).array());
            byte[] body = new byte[frame.remaining()];
            frame.get(body);
            out.write(body);
            out.flush();

            DataInputStream in = new DataInputStream(socket.getInputStream());
            byte[] answer = new byte[in.readInt()];
            in.readFully(answer);
            ByteBuffer buffer = ByteBuffer.wrap(answer);
            ResponseHeader responseHeader = ResponseHeader.parse(buffer, api.responseHeaderVersion(version));
            if (responseHeader.correlationId() != 1) {
                throw new AssertionError("the response answers another request: correlation id " + responseHeader.correlationId());
            }
            return buffer;
        } catch (IOException e) {
            throw new AssertionError("the native request got no answer: " + e, e);
        }
    }
}
