// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.Objects;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.requests.AbstractRequest;
import org.apache.kafka.common.requests.AbstractResponse;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.requests.ResponseHeader;

/**
 * An exact-wire connection: one plaintext socket carrying exactly the request fields the plan states, one request in flight,
 * and the response read back without interpretation by a client library's retry, routing or metadata logic. It is deliberately
 * not a Kafka client: a native operation (a producer, a consumer, group membership) means a client's own behavior and is a
 * different obligation, never substituted by this class.
 */
final class WireConnection implements AutoCloseable {
    private static final int MAX_FRAME = 16 * 1024 * 1024;
    private final Socket socket;
    private final DataInputStream in;
    private final OutputStream out;
    private int correlation;
    private String address = "";

    private WireConnection(Socket socket) throws IOException {
        this.socket = socket;
        this.in = new DataInputStream(socket.getInputStream());
        this.out = socket.getOutputStream();
    }

    /** Connect to the first published bootstrap address (a retained bootstrap connection). */
    static WireConnection open(String bootstrapServers, int timeoutMillis) throws IOException {
        var first = bootstrapServers.split(",")[0].trim();
        int colon = first.lastIndexOf(':');
        if (colon <= 0) throw new IOException("malformed bootstrap address");
        var socket = new Socket();
        try {
            socket.connect(new InetSocketAddress(first.substring(0, colon), Integer.parseInt(first.substring(colon + 1))), timeoutMillis);
            socket.setTcpNoDelay(true);
            var connection = new WireConnection(socket);
            connection.address = first;
            return connection;
        } catch (IOException | RuntimeException failed) {
            try { socket.close(); } catch (IOException ignored) { failed.addSuppressed(ignored); }
            throw failed;
        }
    }

    /** The host:port this connection was opened to: the retained peer. */
    String address() { return address; }

    /** Write one request and read nothing (acks=0 has no response). The caller owns what a missing answer means. */
    synchronized int send(ApiKeys api, short version, AbstractRequest.Builder<?> builder, String clientId, int timeoutMillis) throws IOException {
        var header = new RequestHeader(api, version, clientId, ++correlation);
        ByteBuffer payload = builder.build(version).serializeWithHeader(header);
        socket.setSoTimeout(timeoutMillis);
        var frame = new byte[payload.remaining()];
        payload.get(frame);
        out.write(new byte[] {(byte) (frame.length >>> 24), (byte) (frame.length >>> 16), (byte) (frame.length >>> 8), (byte) frame.length});
        out.write(frame);
        out.flush();
        return header.correlationId();
    }

    /** True when no byte arrives within the window: the connection stayed silent. A byte that does arrive is consumed and reported as not quiet. */
    synchronized boolean quiet(int millis) throws IOException {
        socket.setSoTimeout(millis);
        try { in.read(); return false; }
        catch (java.net.SocketTimeoutException silent) { return true; }
    }

    /** Read the next response frame as {@code api} at {@code version}, whatever its correlation: {correlation, response}. */
    synchronized Object[] receive(Class<? extends AbstractResponse> type, ApiKeys api, short version, int timeoutMillis) throws IOException {
        socket.setSoTimeout(timeoutMillis);
        int length = in.readInt();
        if (length < 4 || length > MAX_FRAME) throw new IOException("response frame length out of bounds: " + length);
        var body = new byte[length];
        in.readFully(body);
        var buffer = ByteBuffer.wrap(body);
        var responseHeader = ResponseHeader.parse(buffer, api.responseHeaderVersion(version));
        var response = KafkaClientsCompat.parseResponse(api, buffer, version);
        if (!type.isInstance(response)) throw new IOException("unexpected response type " + response.getClass().getSimpleName());
        return new Object[] {responseHeader.correlationId(), response};
    }

    /** Send one request at {@code version} and return the correlated response, or fail; never retry or reinterpret. */
    synchronized <R extends AbstractResponse> R call(Class<R> type, ApiKeys api, short version, AbstractRequest.Builder<?> builder,
            String clientId, int timeoutMillis) throws IOException {
        return call(type, api, version, builder.build(version), clientId, timeoutMillis);
    }

    /** As {@link #call(Class, ApiKeys, short, AbstractRequest.Builder, String, int)} for a request the caller has already built and may have extended. */
    synchronized <R extends AbstractResponse> R call(Class<R> type, ApiKeys api, short version, AbstractRequest request,
            String clientId, int timeoutMillis) throws IOException {
        Objects.requireNonNull(type);
        var header = new RequestHeader(api, version, clientId, ++correlation);
        ByteBuffer payload = request.serializeWithHeader(header);
        socket.setSoTimeout(timeoutMillis);
        var frame = new byte[payload.remaining()];
        payload.get(frame);
        out.write(new byte[] {(byte) (frame.length >>> 24), (byte) (frame.length >>> 16), (byte) (frame.length >>> 8), (byte) frame.length});
        out.write(frame);
        out.flush();
        int length = in.readInt();
        if (length < 4 || length > MAX_FRAME) throw new IOException("response frame length out of bounds: " + length);
        var body = new byte[length];
        in.readFully(body);
        var buffer = ByteBuffer.wrap(body);
        var responseHeader = ResponseHeader.parse(buffer, api.responseHeaderVersion(version));
        if (responseHeader.correlationId() != header.correlationId()) throw new IOException("response correlation differs from the request");
        // parseResponse(ByteBuffer, RequestHeader) has the same signature on the 3.x and 4.x client lines (the (ApiKeys, buffer,
        // version) overload takes a Readable from 4.x); it reads the response header again, which was checked above.
        var response = AbstractResponse.parseResponse(ByteBuffer.wrap(body), header);
        if (!type.isInstance(response)) throw new IOException("unexpected response type " + response.getClass().getSimpleName());
        return type.cast(response);
    }

    @Override public void close() {
        try { socket.close(); } catch (IOException ignored) { /* closing a failed exact-wire socket has nothing to report */ }
    }
}
