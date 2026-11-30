// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.common.message.MetadataRequestData;
import org.apache.kafka.common.message.MetadataResponseData;
import org.apache.kafka.common.message.RequestHeaderData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.ObjectSerializationCache;

/**
 * Asks a listener which brokers it advertises, on the connection that was opened to it, and does not follow the answer. A client
 * does follow it, which is exactly what a witness listener must not let lead to the interposer; reading the answer itself says
 * where a client would be sent without sending anything there.
 */
final class MetadataProbe {

    /** Version 4: the newest of the versions without tagged fields that every broker this backend targets serves. */
    private static final short VERSION = 4;

    private static final int TIMEOUT_MILLIS = 10_000;

    private MetadataProbe() {}

    /** The brokers the listener at {@code hostPort} advertises to a client that connected to it. @throws IOException if it cannot be asked. */
    static List<InetSocketAddress> advertisedBrokers(String hostPort) throws IOException {
        int colon = hostPort.lastIndexOf(':');
        InetSocketAddress address = new InetSocketAddress(hostPort.substring(0, colon), Integer.parseInt(hostPort.substring(colon + 1)));
        try (Socket socket = new Socket()) {
            socket.connect(address, TIMEOUT_MILLIS);
            socket.setSoTimeout(TIMEOUT_MILLIS);
            RequestHeaderData header = new RequestHeaderData()
                    .setRequestApiKey(ApiKeys.METADATA.id).setRequestApiVersion(VERSION).setCorrelationId(1).setClientId("kestrel-kafka-backend");
            MetadataRequestData body = new MetadataRequestData().setTopics(new ArrayList<>()).setAllowAutoTopicCreation(false);
            KafkaInterposer.writeFrame(socket.getOutputStream(), frame(header, ApiKeys.METADATA.requestHeaderVersion(VERSION), body));
            byte[] response = KafkaInterposer.readFrame(socket.getInputStream());
            if (response == null || response.length < 4) {
                throw new IOException("the listener closed the connection without answering Metadata");
            }
            // This version has no tagged fields, so its response header is the correlation id and nothing else.
            ByteBuffer buffer = ByteBuffer.wrap(response, 4, response.length - 4).slice();
            MetadataResponseData data = new MetadataResponseData(new ByteBufferAccessor(buffer), VERSION);
            List<InetSocketAddress> brokers = new ArrayList<>();
            for (MetadataResponseData.MetadataResponseBroker broker : data.brokers()) {
                brokers.add(InetSocketAddress.createUnresolved(broker.host(), broker.port()));
            }
            return List.copyOf(brokers);
        } catch (RuntimeException unreadable) {
            throw new IOException("the listener's Metadata answer could not be read: " + unreadable.getMessage(), unreadable);
        }
    }

    private static byte[] frame(ApiMessage header, short headerVersion, ApiMessage body) {
        ObjectSerializationCache cache = new ObjectSerializationCache();
        ByteBuffer buffer = ByteBuffer.allocate(header.size(cache, headerVersion) + body.size(cache, VERSION));
        ByteBufferAccessor writable = new ByteBufferAccessor(buffer);
        header.write(writable, cache, headerVersion);
        body.write(writable, cache, VERSION);
        return buffer.array();
    }
}
