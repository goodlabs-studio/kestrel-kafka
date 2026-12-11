// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.ApiVersionsResponseData;
import org.apache.kafka.common.message.InitProducerIdResponseData;
import org.apache.kafka.common.message.MetadataResponseData;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.message.ProduceResponseData;
import org.apache.kafka.common.message.ResponseHeaderData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.ObjectSerializationCache;
import org.apache.kafka.common.requests.AbstractRequest;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.common.requests.ProduceRequest;
import org.apache.kafka.common.requests.RequestHeader;
import studio.goodlabs.kafka.kestrel.fixture.kafka.KafkaClientsFixture;
import studio.goodlabs.kafka.kestrel.fixture.kafka.KafkaRecordsFixture;

/**
 * A scripted stand-in for a broker, speaking just enough of the Kafka protocol for an idempotent producer: ApiVersions,
 * Metadata, InitProducerId and Produce, with the broker's duplicate detection by producer id, epoch and base sequence.
 *
 * <p>It exists so the interposer's own behaviour (framing, correlation, holds, closes) is tested without Docker and
 * under the test's control. It is <b>not</b> evidence about Apache Kafka: nothing it does is claimed to match a real
 * broker, which is what the real-Kafka tests are for.
 */
final class ScriptedBroker implements AutoCloseable {

    /** One record appended to the scripted log. */
    record Appended(long offset, long producerId, short producerEpoch, int baseSequence) {}

    private final ServerSocket server;
    private final AtomicInteger advertisedPort = new AtomicInteger();
    private final List<Appended> log = Collections.synchronizedList(new ArrayList<>());
    private final Map<String, Long> seen = new HashMap<>();
    private final AtomicLong producerIds = new AtomicLong(1000);
    private final List<Socket> sockets = Collections.synchronizedList(new ArrayList<>());
    private volatile boolean closed;
    private volatile boolean advertiseUnknownApi;

    ScriptedBroker() {
        try {
            server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
        Thread acceptor = new Thread(this::acceptLoop, "scripted-broker-accept");
        acceptor.setDaemon(true);
        acceptor.start();
    }

    int port() {
        return server.getLocalPort();
    }

    /** Also advertises an API key no Kafka client library knows, as a newer broker would. */
    void advertiseUnknownApi() {
        advertiseUnknownApi = true;
    }

    /** The port the scripted broker tells clients to use: the interposer's, so a client never bypasses it. */
    void advertise(int port) {
        advertisedPort.set(port);
    }

    List<Appended> log() {
        synchronized (log) {
            return List.copyOf(log);
        }
    }

    private void acceptLoop() {
        while (!closed) {
            try {
                Socket socket = server.accept();
                sockets.add(socket);
                Thread worker = new Thread(() -> serve(socket), "scripted-broker-connection");
                worker.setDaemon(true);
                worker.start();
            } catch (IOException e) {
                return;
            }
        }
    }

    private void serve(Socket socket) {
        try {
            while (true) {
                byte[] frame = KafkaInterposer.readFrame(socket.getInputStream());
                if (frame == null) {
                    return;
                }
                ByteBuffer buffer = ByteBuffer.wrap(frame);
                RequestHeader header = RequestHeader.parse(buffer);
                ApiKeys api = header.apiKey();
                short version = header.apiVersion();
                AbstractRequest request = KafkaClientsFixture.parseRequest(api, version, buffer);
                byte[] response = respond(api, version, header.correlationId(), request);
                if (response != null) {
                    KafkaInterposer.writeFrame(socket.getOutputStream(), response);
                }
            }
        } catch (IOException | RuntimeException e) {
            // A connection that ends, or a request this script does not speak, ends that connection only.
            if (!closed) {
                System.err.println("scripted broker connection ended: " + e);
            }
        }
    }

    private byte[] respond(ApiKeys api, short version, int correlationId, AbstractRequest request) {
        switch (api) {
            case API_VERSIONS: {
                ApiVersionsResponseData data = new ApiVersionsResponseData().setErrorCode((short) 0);
                for (ApiKeys supported : List.of(ApiKeys.PRODUCE, ApiKeys.METADATA, ApiKeys.INIT_PRODUCER_ID, ApiKeys.API_VERSIONS)) {
                    data.apiKeys().add(new ApiVersionsResponseData.ApiVersion()
                            .setApiKey(supported.id)
                            .setMinVersion(supported.oldestVersion())
                            .setMaxVersion(supported == ApiKeys.PRODUCE ? (short) Math.min(9, supported.latestVersion()) : supported.latestVersion()));
                }
                if (advertiseUnknownApi) {
                    data.apiKeys().add(new ApiVersionsResponseData.ApiVersion().setApiKey((short) 9999).setMinVersion((short) 0).setMaxVersion((short) 5));
                }
                return frame(api, version, correlationId, data);
            }
            case METADATA: {
                MetadataResponseData.MetadataResponseTopic topic = new MetadataResponseData.MetadataResponseTopic()
                        .setName("t")
                        .setTopicId(Uuid.randomUuid())
                        .setErrorCode((short) 0)
                        .setPartitions(List.of(new MetadataResponseData.MetadataResponsePartition()
                                .setPartitionIndex(0)
                                .setLeaderId(1)
                                .setReplicaNodes(List.of(1))
                                .setIsrNodes(List.of(1))
                                .setErrorCode((short) 0)));
                MetadataResponse response = MetadataResponse.prepareResponse(
                        version, 0, List.of(new Node(1, "127.0.0.1", advertisedPort.get())), "scripted", 1, List.of(topic),
                        MetadataResponse.AUTHORIZED_OPERATIONS_OMITTED);
                return frame(api, version, correlationId, response.data());
            }
            case INIT_PRODUCER_ID:
                return frame(api, version, correlationId, new InitProducerIdResponseData()
                        .setErrorCode((short) 0).setProducerId(producerIds.incrementAndGet()).setProducerEpoch((short) 0));
            case PRODUCE:
                return produce(version, correlationId, (ProduceRequest) request);
            default:
                throw new IllegalStateException("the scripted broker does not speak " + api);
        }
    }

    private byte[] produce(short version, int correlationId, ProduceRequest request) {
        ProduceRequestData data = request.data();
        ProduceResponseData response = new ProduceResponseData();
        for (ProduceRequestData.TopicProduceData topic : data.topicData()) {
            ProduceResponseData.TopicProduceResponse topicResponse = new ProduceResponseData.TopicProduceResponse().setName(topic.name());
            for (ProduceRequestData.PartitionProduceData partition : topic.partitionData()) {
                long baseOffset = -1;
                for (KafkaRecordsFixture.Batch batch : KafkaRecordsFixture.batches(partition)) {
                    baseOffset = append(batch);
                }
                topicResponse.partitionResponses().add(new ProduceResponseData.PartitionProduceResponse()
                        .setIndex(partition.index()).setErrorCode((short) 0).setBaseOffset(baseOffset));
            }
            response.responses().add(topicResponse);
        }
        return data.acks() == 0 ? null : frame(ApiKeys.PRODUCE, version, correlationId, response);
    }

    /** Appends a batch, or recognises it as a duplicate of one already appended, as a broker does for an idempotent producer. */
    private long append(KafkaRecordsFixture.Batch batch) {
        synchronized (log) {
            String key = batch.producerId() + ":" + batch.producerEpoch() + ":" + batch.baseSequence();
            if (batch.producerId() >= 0 && seen.containsKey(key)) {
                return seen.get(key);
            }
            long first = log.size();
            int count = batch.count();
            for (int i = 0; i < count; i++) {
                log.add(new Appended(first + i, batch.producerId(), batch.producerEpoch(), batch.baseSequence()));
            }
            if (batch.producerId() >= 0) {
                seen.put(key, first);
            }
            return first;
        }
    }

    private static byte[] frame(ApiKeys api, short version, int correlationId, ApiMessage data) {
        short headerVersion = api.responseHeaderVersion(version);
        ResponseHeaderData header = new ResponseHeaderData().setCorrelationId(correlationId);
        ObjectSerializationCache cache = new ObjectSerializationCache();
        int size = header.size(cache, headerVersion) + data.size(cache, version);
        ByteBuffer buffer = ByteBuffer.allocate(size);
        ByteBufferAccessor writable = new ByteBufferAccessor(buffer);
        header.write(writable, cache, headerVersion);
        data.write(writable, cache, version);
        return buffer.array();
    }

    @Override
    public void close() {
        closed = true;
        try {
            server.close();
        } catch (IOException ignored) {
            // Already closed.
        }
        synchronized (sockets) {
            for (Socket socket : sockets) {
                try {
                    socket.close();
                } catch (IOException ignored) {
                    // Already closed.
                }
            }
        }
    }
}
