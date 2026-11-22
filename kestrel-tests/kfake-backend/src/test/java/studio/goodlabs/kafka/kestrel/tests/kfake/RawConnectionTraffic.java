package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.List;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.contract.ConnectionTraffic;

/**
 * A client of the broker at the level a connection fault acts on: a plain TCP connection to a bootstrap address that
 * sends one Kafka request ({@code ApiVersions} v0, a frame the protocol defines) and reads the answer. What a close at
 * accept looks like to it is a connect that succeeds and a first read that ends with a reset or no byte.
 */
final class RawConnectionTraffic implements ConnectionTraffic {

    private static final int CONNECT_MILLIS = 10_000;
    private static final int READ_MILLIS = 10_000;

    @Override
    public Connection connect(ClusterSession session) {
        List<String> addresses = session.bootstrapEndpoints().addresses();
        String address = addresses.get(0);
        int colon = address.lastIndexOf(':');
        Socket socket = new Socket();
        try {
            socket.connect(new InetSocketAddress(address.substring(0, colon), Integer.parseInt(address.substring(colon + 1))),
                    CONNECT_MILLIS);
            socket.setSoTimeout(READ_MILLIS);
        } catch (java.net.SocketException e) {
            // A connection refused at accept is accepted by the kernel and reset at once; on a fast loopback the reset
            // can reach the client before connect() reports success, so the connect itself ends with a reset. That is
            // the refusal seen one step early: the returned connection has ended and its first exchange says so (the
            // socket is not connected, so answered() is false). Anything that is not a reset still fails.
            String message = String.valueOf(e.getMessage()).toLowerCase(java.util.Locale.ROOT);
            if (!message.contains("reset")) {
                throw new AssertionError("the connect itself must succeed (a refusal is a close at accept): " + e, e);
            }
        } catch (IOException e) {
            throw new AssertionError("the connect itself must succeed (a refusal is a close at accept): " + e, e);
        }
        return new Connection() {
            private int correlation;

            @Override
            public boolean answered() {
                try {
                    DataOutputStream out = new DataOutputStream(socket.getOutputStream());
                    ByteBuffer frame = ByteBuffer.allocate(4 + 10);
                    frame.putInt(10).putShort((short) 18).putShort((short) 0).putInt(++correlation).putShort((short) -1);
                    out.write(frame.array());
                    out.flush();
                    DataInputStream in = new DataInputStream(socket.getInputStream());
                    int size = in.readInt();
                    if (size < 4) {
                        return false;
                    }
                    in.readFully(new byte[size]); // the whole frame, so the next request on this connection reads its own
                    return true;
                } catch (IOException e) {
                    // The connection ended or was reset before an answer arrived. A timeout is not that: it is a broker
                    // that neither answered nor closed, which a refusal never is.
                    if (e instanceof java.net.SocketTimeoutException) {
                        throw new AssertionError("neither answered nor closed within " + READ_MILLIS + " ms", e);
                    }
                    return false;
                }
            }

            @Override
            public void close() {
                try {
                    socket.close();
                } catch (IOException ignored) {
                    // nothing to release
                }
            }
        };
    }
}
