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
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.requests.AbstractRequest;
import org.apache.kafka.common.requests.AbstractResponse;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.requests.ResponseHeader;

/** One plaintext connection with one request in flight: the frames are the Kafka protocol's, the answer is read as it came, nothing is retried or reinterpreted. */
final class ProtocolWire implements AutoCloseable {
    private final Socket socket;
    private final DataInputStream in;
    private final OutputStream out;
    private int correlation;

    private ProtocolWire(Socket socket) throws IOException { this.socket = socket; this.in = new DataInputStream(socket.getInputStream()); this.out = socket.getOutputStream(); }

    static ProtocolWire open(String bootstrapServers, int timeoutMillis) throws IOException {
        var first = bootstrapServers.split(",")[0].trim();
        int colon = first.lastIndexOf(':');
        var socket = new Socket();
        try {
            socket.connect(new InetSocketAddress(first.substring(0, colon), Integer.parseInt(first.substring(colon + 1))), timeoutMillis);
            socket.setTcpNoDelay(true);
            return new ProtocolWire(socket);
        } catch (IOException | RuntimeException failed) {
            socket.close();
            throw failed;
        }
    }

    /** A connection to {@code endpoint} that replaces this one. */
    ProtocolWire moveTo(String endpoint, int timeoutMillis) throws IOException {
        var next = open(endpoint, timeoutMillis);
        close();
        return next;
    }

    synchronized <R extends AbstractResponse> R call(Class<R> type, ApiKeys api, short version, AbstractRequest.Builder<?> builder, int timeoutMillis) throws IOException {
        var header = new RequestHeader(api, version, "group-client", ++correlation);
        ByteBuffer payload = builder.build(version).serializeWithHeader(header);
        socket.setSoTimeout(timeoutMillis);
        var frame = new byte[payload.remaining()];
        payload.get(frame);
        out.write(new byte[] {(byte) (frame.length >>> 24), (byte) (frame.length >>> 16), (byte) (frame.length >>> 8), (byte) frame.length});
        out.write(frame);
        out.flush();
        int length = in.readInt();
        var body = new byte[length];
        in.readFully(body);
        var buffer = ByteBuffer.wrap(body);
        var responseHeader = ResponseHeader.parse(buffer, api.responseHeaderVersion(version));
        if (responseHeader.correlationId() != header.correlationId()) throw new IOException("the response is not the answer to the request");
        var response = AbstractResponse.parseResponse(api, buffer, version);
        if (!type.isInstance(response)) throw new IOException("unexpected response type " + response.getClass().getSimpleName());
        return type.cast(response);
    }

    @Override public void close() { try { socket.close(); } catch (IOException ignored) { /* released */ } }
}
