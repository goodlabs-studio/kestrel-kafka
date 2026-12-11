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
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.common.message.AddPartitionsToTxnRequestData;
import org.apache.kafka.common.message.CreateTopicsRequestData;
import org.apache.kafka.common.message.DeleteTopicsRequestData;
import org.apache.kafka.common.message.FetchRequestData;
import org.apache.kafka.common.message.FindCoordinatorRequestData;
import org.apache.kafka.common.message.HeartbeatRequestData;
import org.apache.kafka.common.message.InitProducerIdRequestData;
import org.apache.kafka.common.message.JoinGroupRequestData;
import org.apache.kafka.common.message.TxnOffsetCommitRequestData;
import org.apache.kafka.common.message.ListOffsetsRequestData;
import org.apache.kafka.common.message.OffsetFetchRequestData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.ObjectSerializationCache;
import org.apache.kafka.common.requests.RequestHeader;
import studio.goodlabs.kafka.kestrel.contract.ReadHoldContract;

/**
 * One read request written by hand on a connection of its own (ListOffsets, OffsetFetch, FindCoordinator), whose answer is
 * read by a thread of its own: what a held request needs a client to be, and no client library interprets or retries it.
 */
final class NativeReadProbe implements ReadHoldContract.PendingRead {

    private static final int CORRELATION = 7;
    private static final String GROUP = "read-hold-group";

    private final Socket socket;
    private final CountDownLatch finished = new CountDownLatch(1);
    private final AtomicInteger answered = new AtomicInteger(Integer.MIN_VALUE);
    private volatile boolean whole;

    private NativeReadProbe(Socket socket) {
        this.socket = socket;
    }

    static NativeReadProbe start(String address, int api) {
        ApiKeys key;
        short version;
        ApiMessage data;
        switch (api) {
            case 2:
                key = ApiKeys.LIST_OFFSETS;
                version = 6;
                data = new ListOffsetsRequestData()
                        .setReplicaId(-1)
                        .setIsolationLevel((byte) 0)
                        .setTopics(List.of(new ListOffsetsRequestData.ListOffsetsTopic()
                                .setName("contract-topic")
                                .setPartitions(List.of(new ListOffsetsRequestData.ListOffsetsPartition()
                                        .setPartitionIndex(0)
                                        .setCurrentLeaderEpoch(-1)
                                        .setTimestamp(-1L)))));
                break;
            case 3:
                key = ApiKeys.METADATA;
                version = 5;
                data = new org.apache.kafka.common.message.MetadataRequestData()
                        .setTopics(List.of(new org.apache.kafka.common.message.MetadataRequestData.MetadataRequestTopic().setName("contract-topic")))
                        .setAllowAutoTopicCreation(false);
                break;
            case 9:
                key = ApiKeys.OFFSET_FETCH;
                version = 7;
                data = new OffsetFetchRequestData().setGroupId(GROUP).setTopics(null).setRequireStable(false);
                break;
            case 10:
                key = ApiKeys.FIND_COORDINATOR;
                version = 3;
                data = new FindCoordinatorRequestData().setKey(GROUP).setKeyType((byte) 0);
                break;
            case 1:
                key = ApiKeys.FETCH;
                version = 11;
                data = new FetchRequestData()
                        .setReplicaId(-1)
                        .setMaxWaitMs(100)
                        .setMinBytes(1)
                        .setMaxBytes(1 << 20)
                        .setIsolationLevel((byte) 0)
                        .setTopics(List.of(new FetchRequestData.FetchTopic()
                                .setTopic("contract-topic")
                                .setPartitions(List.of(new FetchRequestData.FetchPartition()
                                        .setPartition(0)
                                        .setCurrentLeaderEpoch(-1)
                                        .setFetchOffset(0)
                                        .setLastFetchedEpoch(-1)
                                        .setLogStartOffset(-1)
                                        .setPartitionMaxBytes(1 << 20)))));
                break;
            case 11:
                key = ApiKeys.JOIN_GROUP;
                version = 5;
                data = new JoinGroupRequestData()
                        .setGroupId("signal-hold-join-group")
                        .setSessionTimeoutMs(10_000)
                        .setRebalanceTimeoutMs(10_000)
                        .setMemberId("")
                        .setProtocolType("consumer")
                        .setProtocols(new JoinGroupRequestData.JoinGroupRequestProtocolCollection(List.of(
                                new JoinGroupRequestData.JoinGroupRequestProtocol().setName("range").setMetadata(new byte[0])).iterator()));
                break;
            case 12:
                key = ApiKeys.HEARTBEAT;
                version = 4;
                data = new HeartbeatRequestData().setGroupId("signal-hold-heartbeat").setGenerationId(1).setMemberId("unknown-member");
                break;
            case 18:
                key = ApiKeys.API_VERSIONS;
                version = 3;
                data = new org.apache.kafka.common.message.ApiVersionsRequestData()
                        .setClientSoftwareName("kestrel-read-hold")
                        .setClientSoftwareVersion("1");
                break;
            case 19:
                key = ApiKeys.CREATE_TOPICS;
                version = 5;
                data = new CreateTopicsRequestData()
                        .setTimeoutMs(5_000)
                        .setTopics(new CreateTopicsRequestData.CreatableTopicCollection(List.of(
                                new CreateTopicsRequestData.CreatableTopic()
                                        .setName("signal-hold-created")
                                        .setNumPartitions(1)
                                        .setReplicationFactor((short) 1)).iterator()));
                break;
            case 20:
                key = ApiKeys.DELETE_TOPICS;
                version = 4;
                data = new DeleteTopicsRequestData().setTopicNames(List.of("signal-hold-never-created")).setTimeoutMs(5_000);
                break;
            case 22:
                key = ApiKeys.INIT_PRODUCER_ID;
                version = 2;
                data = new InitProducerIdRequestData().setTransactionalId(null).setTransactionTimeoutMs(60_000);
                break;
            case 24:
                key = ApiKeys.ADD_PARTITIONS_TO_TXN;
                version = 3;
                data = new AddPartitionsToTxnRequestData()
                        .setV3AndBelowTransactionalId("signal-hold-txn")
                        .setV3AndBelowProducerId(1)
                        .setV3AndBelowProducerEpoch((short) 0)
                        .setV3AndBelowTopics(new AddPartitionsToTxnRequestData.AddPartitionsToTxnTopicCollection(List.of(
                                new AddPartitionsToTxnRequestData.AddPartitionsToTxnTopic()
                                        .setName("contract-topic")
                                        .setPartitions(List.of(0))).iterator()));
                break;
            case 28:
                key = ApiKeys.TXN_OFFSET_COMMIT;
                version = 3;
                data = new TxnOffsetCommitRequestData()
                        .setTransactionalId("signal-hold-txn")
                        .setGroupId("signal-hold-group")
                        .setProducerId(1)
                        .setProducerEpoch((short) 0)
                        // generation id: -1 by default (generationIdOrMemberEpoch from kafka-clients 4.4)
                        .setMemberId("")
                        .setTopics(List.of(new TxnOffsetCommitRequestData.TxnOffsetCommitRequestTopic()
                                .setName("contract-topic")
                                .setPartitions(List.of(new TxnOffsetCommitRequestData.TxnOffsetCommitRequestPartition()
                                        .setPartitionIndex(0)
                                        .setCommittedOffset(0)))));
                break;
            default:
                throw new IllegalArgumentException("no signal-held request for api " + api);
        }
        RequestHeader header = new RequestHeader(key, version, "kestrel-read-hold", CORRELATION);
        ObjectSerializationCache cache = new ObjectSerializationCache();
        short headerVersion = header.headerVersion();
        int size = header.data().size(cache, headerVersion) + data.size(cache, version);
        ByteBuffer frame = ByteBuffer.allocate(size);
        ByteBufferAccessor accessor = new ByteBufferAccessor(frame);
        header.data().write(accessor, cache, headerVersion);
        data.write(accessor, cache, version);
        byte[] body = frame.array();

        int colon = address.lastIndexOf(':');
        Socket socket = new Socket();
        try {
            socket.connect(new InetSocketAddress(address.substring(0, colon), Integer.parseInt(address.substring(colon + 1))), 10_000);
            OutputStream out = socket.getOutputStream();
            out.write(ByteBuffer.allocate(4).putInt(body.length).array());
            out.write(body);
            out.flush();
        } catch (IOException e) {
            throw new AssertionError("the read request could not be sent", e);
        }
        NativeReadProbe probe = new NativeReadProbe(socket);
        Thread reader = new Thread(probe::read, "read-hold-client-" + api);
        reader.setDaemon(true);
        reader.start();
        return probe;
    }

    private void read() {
        try {
            DataInputStream in = new DataInputStream(socket.getInputStream());
            int declared = in.readInt();
            byte[] answer = new byte[declared];
            in.readFully(answer);
            answered.set(ByteBuffer.wrap(answer).getInt(0));
            whole = true;
        } catch (IOException e) {
            // the connection ended before an answer was whole: the client was not answered
        } finally {
            try {
                socket.close();
            } catch (IOException ignored) {
                // closing a socket that is already gone
            }
            finished.countDown();
        }
    }

    @Override
    public boolean finished() {
        return finished.getCount() == 0;
    }

    @Override
    public boolean awaitAnswered(Duration timeout) {
        try {
            return finished.await(timeout.toMillis(), TimeUnit.MILLISECONDS) && whole;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    @Override
    public int correlation() {
        return CORRELATION;
    }

    @Override
    public Optional<Integer> answeredCorrelation() {
        return whole ? Optional.of(answered.get()) : Optional.empty();
    }
}
