// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.ObjectSerializationCache;
import org.apache.kafka.common.requests.JoinGroupRequest;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.requests.ResponseHeader;
import studio.goodlabs.kafka.kestrel.fixture.kafka.KafkaClientsFixture;

/** One connection; each request is answered from the script for its API, and every request is recorded as it arrives. */
/**
 * A broker for one connection that answers exactly what the test scripts, one answer per request, and records every request as it
 * arrives. A scripted {@code null} makes the broker end the connection instead of answering, which is how a peer close is staged.
 */
final class ScriptedBroker {
    private final ServerSocket server;
    private final Map<ApiKeys, Deque<ApiMessage>> script = new EnumMap<>(ApiKeys.class);
    final List<String> joinedAs = Collections.synchronizedList(new ArrayList<>());
    final List<ApiKeys> received = Collections.synchronizedList(new ArrayList<>());
    private final Thread serving;
    private volatile Throwable failure;
    /** Counted down when the first request has arrived, so a test can act while that request is outstanding. */
    final java.util.concurrent.CountDownLatch requestSeen = new java.util.concurrent.CountDownLatch(1);
    private final java.util.Set<ApiKeys> endOn = java.util.concurrent.ConcurrentHashMap.newKeySet();
    private final java.util.Set<ApiKeys> holdOn = java.util.concurrent.ConcurrentHashMap.newKeySet();

    ScriptedBroker() throws Exception {
        server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
        serving = new Thread(this::serve, "scripted-broker");
        serving.setDaemon(true);
        serving.start();
    }
    /** The next request for {@code api} is answered by ending the connection. */
    ScriptedBroker endConnectionOn(ApiKeys api) { endOn.add(api); return this; }
    /** The next request for {@code api} is never answered; the connection stays open until the broker is closed. */
    ScriptedBroker holdOn(ApiKeys api) { holdOn.add(api); return this; }
    String address() { return "127.0.0.1:" + server.getLocalPort(); }
    ScriptedBroker answer(ApiKeys api, ApiMessage... answers) {
        script.computeIfAbsent(api, k -> new ArrayDeque<>()).addAll(List.of(answers));
        return this;
    }
    private void serve() {
        try (Socket socket = server.accept(); var in = new DataInputStream(socket.getInputStream()); var out = new DataOutputStream(socket.getOutputStream())) {
            while (true) {
                int length = in.readInt();
                var frame = new byte[length];
                in.readFully(frame);
                var buffer = ByteBuffer.wrap(frame);
                var header = RequestHeader.parse(buffer);
                var api = header.apiKey();
                received.add(api);
                requestSeen.countDown();
                if (endOn.contains(api)) return;
                if (holdOn.contains(api)) { while (in.read() >= 0) { /* wait until the client or the test ends the connection */ } return; }
                if (api == ApiKeys.JOIN_GROUP) {
                    var request = (JoinGroupRequest) KafkaClientsFixture.parseRequest(api, header.apiVersion(), buffer);
                    joinedAs.add(request.data().memberId());
                }
                var next = script.get(api) == null ? null : script.get(api).poll();
                if (next == null) throw new IllegalStateException("the script has no answer left for " + api);
                var responseHeader = new ResponseHeader(header.correlationId(), api.responseHeaderVersion(header.apiVersion()));
                var cache = new ObjectSerializationCache();
                var data = responseHeader.data();
                int size = data.size(cache, responseHeader.headerVersion()) + next.size(cache, header.apiVersion());
                var out0 = ByteBuffer.allocate(size);
                var writer = new ByteBufferAccessor(out0);
                data.write(writer, cache, responseHeader.headerVersion());
                next.write(writer, cache, header.apiVersion());
                out.writeInt(size);
                out.write(out0.array());
                out.flush();
            }
        } catch (java.io.EOFException | java.net.SocketException closed) {
            // the client ended the connection
        } catch (Throwable invalid) {
            failure = invalid;
        }
    }
    void close() throws Exception {
        server.close();
        serving.join(5_000);
        assertThat(serving.isAlive()).as("the scripted broker stopped").isFalse();
        assertThat(failure).as("the scripted broker saw only scripted traffic").isNull();
    }
}

