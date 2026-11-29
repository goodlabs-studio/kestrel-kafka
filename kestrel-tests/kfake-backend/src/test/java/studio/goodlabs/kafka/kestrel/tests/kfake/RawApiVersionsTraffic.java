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
import java.util.OptionalInt;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.contract.ApiCeilingContract;

/**
 * Requests written by hand, byte for byte, on raw connections: ApiVersions version 0 and Metadata version 5, both not flexible,
 * so no client library clamps what is sent to what a broker advertises and the answer is read exactly as encoded.
 */
final class RawApiVersionsTraffic implements ApiCeilingContract.ApiVersionsTraffic {

    private static final short API_VERSIONS = 18;
    private static final short METADATA = 3;

    private java.net.Socket live;

    private static String address(ClusterSession session, int broker) {
        return session.bootstrapEndpoints().addresses().get(broker);
    }

    private static Socket connect(String address) throws IOException {
        int colon = address.lastIndexOf(':');
        Socket socket = new Socket();
        socket.connect(new InetSocketAddress(address.substring(0, colon), Integer.parseInt(address.substring(colon + 1))), 10_000);
        socket.setSoTimeout(10_000);
        return socket;
    }

    /** Writes one request with a null client id and reads the answer past its correlation id. */
    private static ByteBuffer exchange(Socket socket, short api, short version, byte[] body) throws IOException {
        ByteBuffer frame = ByteBuffer.allocate(2 + 2 + 4 + 2 + body.length);
        frame.putShort(api).putShort(version).putInt(77).putShort((short) -1).put(body);
        OutputStream out = socket.getOutputStream();
        out.write(ByteBuffer.allocate(4).putInt(frame.capacity()).array());
        out.write(frame.array());
        out.flush();
        DataInputStream in = new DataInputStream(socket.getInputStream());
        byte[] answer = new byte[in.readInt()];
        in.readFully(answer);
        ByteBuffer buffer = ByteBuffer.wrap(answer);
        if (buffer.getInt() != 77) {
            throw new AssertionError("the answer is for another request");
        }
        return buffer;
    }

    @Override
    public OptionalInt advertisedMax(ClusterSession session, int broker, int api) {
        try (Socket socket = connect(address(session, broker))) {
            ByteBuffer answer = exchange(socket, API_VERSIONS, (short) 0, new byte[0]);
            short error = answer.getShort();
            if (error != 0) {
                throw new AssertionError("ApiVersions answered with error " + error);
            }
            int count = answer.getInt();
            for (int i = 0; i < count; i++) {
                short key = answer.getShort();
                answer.getShort(); // the minimum
                short max = answer.getShort();
                if (key == api) {
                    return OptionalInt.of(max);
                }
            }
            return OptionalInt.empty();
        } catch (IOException e) {
            throw new AssertionError("ApiVersions got no answer: " + e, e);
        }
    }

    @Override
    public int apiVersionsErrorCode(ClusterSession session, int broker) {
        try (Socket socket = connect(address(session, broker))) {
            return exchange(socket, API_VERSIONS, (short) 0, new byte[0]).getShort();
        } catch (IOException e) {
            throw new AssertionError("ApiVersions got no answer: " + e, e);
        }
    }

    @Override
    public boolean answersMetadataVersion5(ClusterSession session, int broker) {
        try (Socket socket = connect(address(session, broker))) {
            // Version 5: topics null (all), allow_auto_topic_creation false.
            ByteBuffer answer = exchange(socket, METADATA, (short) 5, ByteBuffer.allocate(5).putInt(-1).put((byte) 0).array());
            answer.getInt(); // throttle time
            return answer.getInt() > 0; // the brokers it knows
        } catch (IOException e) {
            return false;
        }
    }

    @Override
    public boolean liveConnectionStillServes(ClusterSession session) {
        try {
            if (live == null) {
                live = connect(address(session, 0));
                exchange(live, API_VERSIONS, (short) 0, new byte[0]);
            }
            return exchange(live, API_VERSIONS, (short) 0, new byte[0]).getShort() == 0;
        } catch (IOException e) {
            return false;
        }
    }
}
