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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.message.FindCoordinatorRequestData;
import org.apache.kafka.common.message.MetadataRequestData;
import org.apache.kafka.common.message.OffsetCommitRequestData;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.ObjectSerializationCache;
import org.apache.kafka.common.record.MemoryRecords;
import org.apache.kafka.common.record.RecordBatch;
import org.apache.kafka.common.record.SimpleRecord;
import org.apache.kafka.common.requests.RequestHeader;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.contract.OffsetCommitFaultContract;
import studio.goodlabs.kafka.kestrel.contract.RetentionTraffic;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;

/**
 * The peer of {@link studio.goodlabs.kafka.kestrel.contract.RetainedResponseContract} against the real sidecar: a plain TCP socket
 * that sends one request written by hand (a Produce, a Metadata, an OffsetCommit or a FindCoordinator) and then decides how its end
 * of the connection ends: closed in order, half closed (it keeps reading), or reset (SO_LINGER 0). A thread of its own reads the
 * answer, so what the peer came to know is what it read, never what the backend says.
 */
final class RawRetentionTraffic implements RetentionTraffic {

    private static final String TOPIC = "contract-topic";
    private static final int CORRELATION = 11;

    @Override
    public RetainedPeer start(ClusterSession session, int api) {
        String address = session.bootstrapEndpoints().addresses().get(0);
        ApiKeys key;
        short version;
        ApiMessage data;
        switch (api) {
            case 0:
                key = ApiKeys.PRODUCE;
                version = 7;
                ProduceRequestData produce = new ProduceRequestData().setAcks((short) 1).setTimeoutMs(60_000).setTransactionalId(null);
                produce.topicData().add(new ProduceRequestData.TopicProduceData().setName(TOPIC).setPartitionData(List.of(
                        new ProduceRequestData.PartitionProduceData().setIndex(0).setRecords(MemoryRecords.withRecords(
                                RecordBatch.CURRENT_MAGIC_VALUE, Compression.NONE, new SimpleRecord("retained".getBytes()))))));
                data = produce;
                break;
            case 3:
                key = ApiKeys.METADATA;
                version = 5;
                data = new MetadataRequestData()
                        .setTopics(List.of(new MetadataRequestData.MetadataRequestTopic().setName(TOPIC)))
                        .setAllowAutoTopicCreation(false);
                break;
            case 8:
                key = ApiKeys.OFFSET_COMMIT;
                version = 7;
                OffsetCommitRequestData commit = new OffsetCommitRequestData()
                        .setGroupId(OffsetCommitFaultContract.GROUP).setGenerationIdOrMemberEpoch(-1).setMemberId("").setGroupInstanceId(null);
                commit.topics().add(new OffsetCommitRequestData.OffsetCommitRequestTopic().setName(TOPIC).setPartitions(List.of(
                        new OffsetCommitRequestData.OffsetCommitRequestPartition().setPartitionIndex(0).setCommittedOffset(7L)
                                .setCommittedLeaderEpoch(-1).setCommittedMetadata(null))));
                data = commit;
                break;
            case 10:
                key = ApiKeys.FIND_COORDINATOR;
                version = 3;
                data = new FindCoordinatorRequestData().setKey("retention-group").setKeyType((byte) 0);
                break;
            default:
                throw new IllegalArgumentException("no retained request for api " + api);
        }
        RequestHeader header = new RequestHeader(key, version, "kestrel-retention", CORRELATION);
        ObjectSerializationCache cache = new ObjectSerializationCache();
        short headerVersion = header.headerVersion();
        ByteBuffer frame = ByteBuffer.allocate(header.data().size(cache, headerVersion) + data.size(cache, version));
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
            throw new AssertionError("the retained request could not be sent", e);
        }
        Peer peer = new Peer(socket);
        Thread reader = new Thread(peer::read, "retention-peer-" + api);
        reader.setDaemon(true);
        reader.start();
        return peer;
    }

    private static final class Peer implements RetainedPeer {
        private final Socket socket;
        private final CountDownLatch answered = new CountDownLatch(1);

        Peer(Socket socket) {
            this.socket = socket;
        }

        private void read() {
            try {
                DataInputStream in = new DataInputStream(socket.getInputStream());
                int declared = in.readInt();
                in.readFully(new byte[declared]);
                answered.countDown();
            } catch (IOException e) {
                // the connection ended before an answer was whole: the peer read nothing
            }
        }

        @Override
        public boolean answered() {
            return answered.getCount() == 0;
        }

        @Override
        public boolean awaitAnswer(Duration timeout) {
            try {
                return answered.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }

        @Override
        public void close() {
            try {
                socket.close();
            } catch (IOException e) {
                throw new AssertionError("the peer could not close in order", e);
            }
        }

        @Override
        public void halfClose() {
            try {
                socket.shutdownOutput();
            } catch (IOException e) {
                throw new AssertionError("the peer could not shut down its sending side", e);
            }
        }

        @Override
        public void reset() {
            try {
                socket.setSoLinger(true, 0);
                socket.close();
            } catch (IOException e) {
                throw new AssertionError("the peer could not reset", e);
            }
        }

        @Override
        public void failBackendWrite(ClusterSession session) {
            // The broker closes the connections it admitted (an explicit mutation): its own socket is what fails, and no close of this
            // peer is ever observed.
            session.mutations().execute(new ClusterMutation.CloseBrokerConnections(new BrokerId(0)));
        }
    }
}
