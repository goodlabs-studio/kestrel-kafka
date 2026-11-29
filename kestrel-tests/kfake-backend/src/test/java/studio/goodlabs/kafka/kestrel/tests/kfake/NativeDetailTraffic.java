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
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.common.message.ApiVersionsRequestData;
import org.apache.kafka.common.message.EndTxnRequestData;
import org.apache.kafka.common.message.FindCoordinatorRequestData;
import org.apache.kafka.common.message.LeaveGroupRequestData;
import org.apache.kafka.common.message.ListOffsetsRequestData;
import org.apache.kafka.common.message.MetadataRequestData;
import org.apache.kafka.common.message.OffsetFetchRequestData;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.ObjectSerializationCache;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.record.MemoryRecords;
import org.apache.kafka.common.record.SimpleRecord;
import org.apache.kafka.common.requests.RequestHeader;
import studio.goodlabs.kafka.kestrel.contract.ObservationTraffic.DetailRequest;
import studio.goodlabs.kafka.kestrel.domain.event.CoordinatorKeys;
import studio.goodlabs.kafka.kestrel.domain.event.RequestTopics;
import studio.goodlabs.kafka.kestrel.domain.event.TopicReference;

/**
 * One request of a {@link DetailRequest} written by hand on a connection of its own with the Apache Kafka client's own message
 * classes (ADR-0006, amendment of #56), the independent evidence of what the wire carried. The answer is read and ignored: a
 * commit of a transaction nobody opened is answered with an error, and what the request carried is what is observed. A Produce
 * with acks 0 has no answer, so a later request on the same connection (an ApiVersions) is answered instead, which proves the
 * backend handled the Produce first.
 */
final class NativeDetailTraffic {

    private static final String TOPIC = "contract-topic";

    private NativeDetailTraffic() {}

    /** Writes {@code request} to the broker at {@code address} and returns once the backend has handled it. */
    static void send(String address, DetailRequest request) {
        ApiKeys key = ApiKeys.forId(request.api());
        short version = (short) request.version();
        ApiMessage data = messageFor(request);
        String[] hostPort = address.split(":");
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(hostPort[0], Integer.parseInt(hostPort[1])), 5_000);
            socket.setSoTimeout(30_000);
            OutputStream out = socket.getOutputStream();
            DataInputStream in = new DataInputStream(socket.getInputStream());
            write(out, new RequestHeader(key, version, "kestrel-detail-probe", 21), data, version);
            if (request != DetailRequest.PRODUCE_ACKS_NONE) {
                read(in);
            } else {
                write(out, new RequestHeader(ApiKeys.API_VERSIONS, (short) 0, "kestrel-detail-probe", 22),
                        new ApiVersionsRequestData(), (short) 0);
                read(in);
            }
        } catch (IOException e) {
            throw new AssertionError("the hand-written " + request + " was not handled", e);
        }
    }

    private static void write(OutputStream out, RequestHeader header, ApiMessage data, short version) throws IOException {
        ObjectSerializationCache cache = new ObjectSerializationCache();
        short headerVersion = header.headerVersion();
        int size = header.data().size(cache, headerVersion) + data.size(cache, version);
        ByteBuffer frame = ByteBuffer.allocate(size);
        ByteBufferAccessor accessor = new ByteBufferAccessor(frame);
        header.data().write(accessor, cache, headerVersion);
        data.write(accessor, cache, version);
        out.write(ByteBuffer.allocate(4).putInt(size).array());
        out.write(frame.array());
        out.flush();
    }

    private static void read(DataInputStream in) throws IOException {
        byte[] answer = new byte[in.readInt()];
        in.readFully(answer);
    }

    private static ApiMessage messageFor(DetailRequest request) {
        switch (request) {
            case FIND_COORDINATOR_V0_GROUP:
                return new FindCoordinatorRequestData().setKey("detail-group-a");
            case FIND_COORDINATOR_V1_GROUP:
                return new FindCoordinatorRequestData().setKey("detail-group-a").setKeyType((byte) 0);
            case FIND_COORDINATOR_V3_TRANSACTION:
                return new FindCoordinatorRequestData().setKey("detail-txn-a").setKeyType((byte) 1);
            case FIND_COORDINATOR_V4_TWO_GROUPS:
                return new FindCoordinatorRequestData().setKeyType((byte) 0).setCoordinatorKeys(List.of("detail-group-b", "detail-group-a"));
            case FIND_COORDINATOR_V4_TWO_TRANSACTIONS:
                return new FindCoordinatorRequestData().setKeyType((byte) 1).setCoordinatorKeys(List.of("detail-txn-a", "detail-txn-b"));
            case FIND_COORDINATOR_V4_MANY_GROUPS:
                return new FindCoordinatorRequestData().setKeyType((byte) 0)
                        .setCoordinatorKeys(request.carries().coordinatorKeys().map(CoordinatorKeys::keys).orElseThrow());
            case PRODUCE_ACKS_NONE:
                return produce(0, uncompressed());
            case PRODUCE_ACKS_LEADER:
                return produce(1, uncompressed());
            case PRODUCE_ACKS_ALL:
                return produce(-1, uncompressed());
            case PRODUCE_GZIP:
                return produce(1, MemoryRecords.withRecords(Compression.gzip().build(), new SimpleRecord("v".getBytes())));
            case PRODUCE_GZIP_THEN_NONE: {
                ByteBuffer gzip = MemoryRecords.withRecords(Compression.gzip().build(), new SimpleRecord("a".getBytes())).buffer();
                ByteBuffer none = uncompressed().buffer();
                ByteBuffer both = ByteBuffer.allocate(gzip.remaining() + none.remaining());
                both.put(gzip).put(none).flip();
                return produce(1, MemoryRecords.readableRecords(both));
            }
            case END_TXN_COMMIT:
                return endTxn(true);
            case END_TXN_ABORT:
                return endTxn(false);
            case METADATA_TWO_TOPICS:
                return new MetadataRequestData().setTopics(List.of(
                        new MetadataRequestData.MetadataRequestTopic().setName(TOPIC),
                        new MetadataRequestData.MetadataRequestTopic().setName("detail-missing")));
            case METADATA_ALL_TOPICS:
                return new MetadataRequestData().setTopics(null);
            case METADATA_NO_TOPICS:
                return new MetadataRequestData().setTopics(new ArrayList<>());
            case METADATA_V0_EMPTY_LIST:
                return new MetadataRequestData().setTopics(new ArrayList<>());
            case METADATA_MANY_TOPICS: {
                List<MetadataRequestData.MetadataRequestTopic> topics = new ArrayList<>();
                for (RequestTopics.Target target : request.carries().topics().orElseThrow().targets()) {
                    topics.add(new MetadataRequestData.MetadataRequestTopic()
                            .setName(((TopicReference.Resolved) target.topic()).name()));
                }
                return new MetadataRequestData().setTopics(topics);
            }
            case LIST_OFFSETS_THREE_PARTITIONS:
                return new ListOffsetsRequestData().setReplicaId(-1).setTopics(List.of(
                        new ListOffsetsRequestData.ListOffsetsTopic().setName(TOPIC).setPartitions(List.of(
                                listOffsetsPartition(0), listOffsetsPartition(1))),
                        new ListOffsetsRequestData.ListOffsetsTopic().setName("detail-missing")
                                .setPartitions(List.of(listOffsetsPartition(0)))));
            case OFFSET_FETCH_V7_GROUP:
                return new OffsetFetchRequestData().setGroupId("detail-group-a").setTopics(null);
            case OFFSET_FETCH_V8_TWO_GROUPS:
                return new OffsetFetchRequestData().setGroups(List.of(
                        new OffsetFetchRequestData.OffsetFetchRequestGroup().setGroupId("detail-group-b").setTopics(null),
                        new OffsetFetchRequestData.OffsetFetchRequestGroup().setGroupId("detail-group-a").setTopics(null)));
            case LEAVE_GROUP_V2:
                return new LeaveGroupRequestData().setGroupId("detail-group-a").setMemberId("detail-member-1");
            case LEAVE_GROUP_V3:
                return new LeaveGroupRequestData().setGroupId("detail-group-a").setMembers(List.of(
                        new LeaveGroupRequestData.MemberIdentity().setMemberId("detail-member-1"),
                        new LeaveGroupRequestData.MemberIdentity().setMemberId("detail-member-2")));
            default:
                throw new IllegalArgumentException("no hand-written request for " + request);
        }
    }

    private static ListOffsetsRequestData.ListOffsetsPartition listOffsetsPartition(int index) {
        return new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(index).setCurrentLeaderEpoch(-1).setTimestamp(-1);
    }

    private static MemoryRecords uncompressed() {
        return MemoryRecords.withRecords(Compression.NONE, new SimpleRecord("v".getBytes()));
    }

    private static ProduceRequestData produce(int acks, MemoryRecords records) {
        ProduceRequestData data = new ProduceRequestData().setAcks((short) acks).setTimeoutMs(5_000).setTransactionalId(null);
        ProduceRequestData.TopicProduceData topic = new ProduceRequestData.TopicProduceData().setName(TOPIC);
        topic.partitionData().add(new ProduceRequestData.PartitionProduceData().setIndex(0).setRecords(records));
        data.topicData().add(topic);
        return data;
    }

    private static EndTxnRequestData endTxn(boolean commit) {
        return new EndTxnRequestData().setTransactionalId("detail-txn").setProducerId(1).setProducerEpoch((short) 0).setCommitted(commit);
    }
}
