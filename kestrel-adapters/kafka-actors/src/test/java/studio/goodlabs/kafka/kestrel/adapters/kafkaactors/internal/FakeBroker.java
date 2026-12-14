// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.ApiVersionsResponseData;
import org.apache.kafka.common.message.MetadataResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.ObjectSerializationCache;
import org.apache.kafka.common.requests.AbstractRequest;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.requests.ResponseHeader;

/**
 * A fake Kafka peer for source-verification contract tests: the executor's real client code (the Kafka producer, consumer and admin
 * clients, and its own exact-wire sockets) runs against it, so what is proved is what the executor sends and how it reads what comes
 * back, never what a Kafka broker does. It speaks the protocol over loopback, answers ApiVersions and Metadata for one topic
 * itself, answers every other API only from a handler the test installs, and records every request it receives.
 */
final class FakeBroker implements AutoCloseable {
    /** One received request, with the version it arrived at and its decoded body. */
    record Received(ApiKeys api, short version, ApiMessage body) {}

    private final ServerSocket server;
    private final String topic;
    private final int partitions;
    private final Uuid topicId = Uuid.randomUuid();
    private final Map<ApiKeys, Function<Received, ApiMessage>> handlers = new ConcurrentHashMap<>();
    private final List<Received> received = Collections.synchronizedList(new ArrayList<>());
    private final List<Socket> sockets = Collections.synchronizedList(new ArrayList<>());
    private final Thread accepting;
    private final Map<Integer, String> otherBrokers = new java.util.concurrent.ConcurrentSkipListMap<>();
    private final Map<String, Uuid> otherTopics = new java.util.concurrent.ConcurrentSkipListMap<>();
    private volatile int leaderId = 0;
    private volatile int leaderEpoch = 0;

    FakeBroker(String topic, int partitions) throws Exception {
        this.topic = topic;
        this.partitions = partitions;
        server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        accepting = new Thread(this::accept, "fake-broker-accept");
        accepting.setDaemon(true);
        accepting.start();
    }

    String address() { return "127.0.0.1:" + server.getLocalPort(); }
    Uuid topicId() { return topicId; }

    /** How many connections the peer has accepted so far: a client that moves to another route shows as one more. */
    int connections() { synchronized (sockets) { return sockets.size(); } }

    /** Waits until the peer has accepted at least {@code count} connections: a client's connect returns before the peer's accept does, so a count is only meaningful after this. */
    void awaitConnections(int count) throws InterruptedException {
        long end = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(ControlledPeer.WATCHDOG_SECONDS);
        synchronized (sockets) {
            while (sockets.size() < count) {
                long left = end - System.nanoTime();
                if (left <= 0) throw new IllegalStateException("the fake broker never accepted " + count + " connections");
                java.util.concurrent.TimeUnit.NANOSECONDS.timedWait(sockets, left);
            }
        }
    }

    /** Installs the answer for an API: it is computed from the request, so a test can echo what the executor asked for. */
    FakeBroker on(ApiKeys api, Function<Received, ApiMessage> handler) { handlers.put(api, handler); return this; }

    List<Received> requests(ApiKeys api) {
        synchronized (received) { return received.stream().filter(r -> r.api() == api).toList(); }
    }

    /** Waits for the peer to have received at least {@code count} requests of an API: a state transition, never an elapsed interval (the bound only ends a hung test). */
    void awaitRequests(ApiKeys api, int count) throws InterruptedException {
        long end = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(ControlledPeer.WATCHDOG_SECONDS);
        synchronized (received) {
            while (received.stream().filter(r -> r.api() == api).count() < count) {
                long left = end - System.nanoTime();
                if (left <= 0) throw new IllegalStateException("the fake broker never received " + count + " " + api + " requests");
                java.util.concurrent.TimeUnit.NANOSECONDS.timedWait(received, left);
            }
        }
    }

    private void accept() {
        try {
            while (!server.isClosed()) {
                var socket = server.accept();
                synchronized (sockets) { sockets.add(socket); sockets.notifyAll(); }
                var serving = new Thread(() -> serve(socket), "fake-broker-connection");
                serving.setDaemon(true);
                serving.start();
            }
        } catch (java.io.IOException closed) {
            // the test ended the broker
        }
    }

    private void serve(Socket socket) {
        try (socket; var in = new DataInputStream(socket.getInputStream()); var out = new DataOutputStream(socket.getOutputStream())) {
            while (true) {
                var frame = new byte[in.readInt()];
                in.readFully(frame);
                var buffer = ByteBuffer.wrap(frame);
                var header = RequestHeader.parse(buffer);
                var api = header.apiKey();
                var body = AbstractRequest.parseRequest(api, header.apiVersion(), buffer).request.data();
                var request = new Received(api, header.apiVersion(), body);
                synchronized (received) { received.add(request); received.notifyAll(); }
                var answer = answer(request);
                var responseHeader = new ResponseHeader(header.correlationId(), api.responseHeaderVersion(header.apiVersion()));
                var cache = new ObjectSerializationCache();
                var head = responseHeader.data();
                int size = head.size(cache, responseHeader.headerVersion()) + answer.size(cache, header.apiVersion());
                var bytes = ByteBuffer.allocate(size);
                var writer = new ByteBufferAccessor(bytes);
                head.write(writer, cache, responseHeader.headerVersion());
                answer.write(writer, cache, header.apiVersion());
                out.writeInt(size);
                out.write(bytes.array());
                out.flush();
            }
        } catch (java.io.IOException | HangUp closed) {
            // the peer ended the connection
        }
    }

    /** Lists another broker in the Metadata directory (the peer does not serve it: a test that connects to it installs its own peer there). */
    FakeBroker advertiseBroker(int nodeId, String address) { otherBrokers.put(nodeId, address); return this; }

    /** Metadata also names this topic, with its own topic ID and the same single partition layout as the peer's topic. */
    FakeBroker advertiseTopic(String name) { otherTopics.put(name, Uuid.randomUuid()); return this; }

    /** The broker Metadata names as the leader of every partition; a negative id advertises none. */
    FakeBroker leaderIs(int nodeId) { leaderId = nodeId; return this; }

    /** The topic ID Metadata advertises for a topic the peer names. */
    Uuid topicIdOf(String name) { return name.equals(topic) ? topicId : otherTopics.get(name); }

    /** The leader epoch Metadata advertises for every partition. */
    FakeBroker leaderEpochIs(int epoch) { leaderEpoch = epoch; return this; }

    /** Thrown by a handler to end the connection without answering the request it just received, as a broker that closes its socket under an outstanding request does. */
    static final class HangUp extends RuntimeException {
        private static final long serialVersionUID = 1L;
        HangUp() { super("the fake broker ends the connection", null, false, false); }
    }

    private ApiMessage answer(Received request) {
        var handler = handlers.get(request.api());
        if (handler != null) return handler.apply(request);
        return switch (request.api()) {
            case API_VERSIONS -> apiVersions();
            case METADATA -> metadata();
            default -> throw new IllegalStateException("the fake broker has no answer installed for " + request.api());
        };
    }

    private static ApiVersionsResponseData apiVersions() {
        var data = new ApiVersionsResponseData();
        for (var api : ApiKeys.values())
            data.apiKeys().add(new ApiVersionsResponseData.ApiVersion().setApiKey(api.id).setMinVersion(api.oldestVersion()).setMaxVersion(api.latestVersion()));
        return data;
    }

    private MetadataResponseData metadata() {
        var data = new MetadataResponseData().setClusterId("fake-cluster").setControllerId(0);
        data.brokers().add(new MetadataResponseData.MetadataResponseBroker().setNodeId(0).setHost("127.0.0.1").setPort(server.getLocalPort()));
        otherBrokers.forEach((node, address) -> data.brokers().add(new MetadataResponseData.MetadataResponseBroker().setNodeId(node)
                .setHost(address.substring(0, address.lastIndexOf(':'))).setPort(Integer.parseInt(address.substring(address.lastIndexOf(':') + 1)))));
        data.topics().add(topicMetadata(topic, topicId));
        otherTopics.forEach((name, id) -> data.topics().add(topicMetadata(name, id)));
        return data;
    }

    private MetadataResponseData.MetadataResponseTopic topicMetadata(String name, Uuid id) {
        var topicData = new MetadataResponseData.MetadataResponseTopic().setName(name).setTopicId(id);
        for (int p = 0; p < partitions; p++) {
            topicData.partitions().add(new MetadataResponseData.MetadataResponsePartition().setPartitionIndex(p).setLeaderId(leaderId)
                    .setLeaderEpoch(leaderEpoch).setReplicaNodes(List.of(0)).setIsrNodes(List.of(0)));
        }
        return topicData;
    }

    @Override public void close() throws java.io.IOException {
        server.close();
        // The listener is gone only once the accepting thread has left accept(): until then a platform may still complete a connection
        // that was queued or arriving, so a test that needs "nothing listens here" must wait for this state, not assume it.
        try { accepting.join(); } catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
        synchronized (sockets) { for (var socket : sockets) socket.close(); }
    }
}
