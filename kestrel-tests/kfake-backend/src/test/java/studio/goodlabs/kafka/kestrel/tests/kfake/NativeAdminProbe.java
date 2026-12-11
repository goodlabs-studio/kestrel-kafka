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
import java.util.List;
import java.util.OptionalInt;
import org.apache.kafka.common.message.CreatePartitionsRequestData;
import org.apache.kafka.common.message.CreateTopicsRequestData;
import org.apache.kafka.common.message.DeleteTopicsRequestData;
import org.apache.kafka.common.message.PushTelemetryRequestData;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.requests.PushTelemetryResponse;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.ObjectSerializationCache;
import org.apache.kafka.common.requests.AbstractResponse;
import org.apache.kafka.common.requests.CreatePartitionsResponse;
import org.apache.kafka.common.requests.CreateTopicsResponse;
import org.apache.kafka.common.requests.DeleteTopicsResponse;
import org.apache.kafka.common.requests.RequestHeader;

/**
 * One administration request written by hand (CreateTopics, DeleteTopics, CreatePartitions) on a connection of its own, and the
 * error its answer carries for the topic it named. No client library retries or interprets it, so it is the independent evidence
 * of what the wire carried, apart from whether the cluster ends up as if the request had never failed.
 */
final class NativeAdminProbe {

    private NativeAdminProbe() {}

    /** The error code of the answer to the request of {@code api} for {@code topic}, as a client reads it off the wire. */
    static OptionalInt answer(String address, int api, String topic) {
        ApiKeys key;
        short version;
        ApiMessage data;
        switch (api) {
            case 19:
                key = ApiKeys.CREATE_TOPICS;
                version = 5;
                CreateTopicsRequestData create = new CreateTopicsRequestData().setTimeoutMs(10_000);
                create.topics().add(new CreateTopicsRequestData.CreatableTopic().setName(topic).setNumPartitions(1).setReplicationFactor((short) 1));
                data = create;
                break;
            case 20:
                key = ApiKeys.DELETE_TOPICS;
                version = 4;
                data = new DeleteTopicsRequestData().setTopicNames(List.of(topic)).setTimeoutMs(10_000);
                break;
            case 37:
                key = ApiKeys.CREATE_PARTITIONS;
                version = 2;
                CreatePartitionsRequestData grow = new CreatePartitionsRequestData().setTimeoutMs(10_000);
                grow.topics().add(new CreatePartitionsRequestData.CreatePartitionsTopic().setName(topic).setCount(2));
                data = grow;
                break;
            case 72:
                key = ApiKeys.PUSH_TELEMETRY;
                version = 0;
                data = new PushTelemetryRequestData().setClientInstanceId(Uuid.randomUuid()).setSubscriptionId(0)
                        .setTerminating(false).setCompressionType((byte) 0); // metrics: empty by default (byte[] up to 3.x, ByteBuffer from 4.0)
                break;
            default:
                throw new IllegalArgumentException("no administration request for api " + api);
        }
        RequestHeader header = new RequestHeader(key, version, "kestrel-admin-probe", 11);
        ObjectSerializationCache cache = new ObjectSerializationCache();
        short headerVersion = header.headerVersion();
        int size = header.data().size(cache, headerVersion) + data.size(cache, version);
        ByteBuffer frame = ByteBuffer.allocate(size);
        ByteBufferAccessor accessor = new ByteBufferAccessor(frame);
        header.data().write(accessor, cache, headerVersion);
        data.write(accessor, cache, version);
        String[] hostPort = address.split(":");
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(hostPort[0], Integer.parseInt(hostPort[1])), 5_000);
            socket.setSoTimeout(15_000);
            OutputStream out = socket.getOutputStream();
            out.write(ByteBuffer.allocate(4).putInt(size).array());
            out.write(frame.array());
            out.flush();
            DataInputStream in = new DataInputStream(socket.getInputStream());
            byte[] answer = new byte[in.readInt()];
            in.readFully(answer);
            AbstractResponse response = AbstractResponse.parseResponse(ByteBuffer.wrap(answer), header);
            if (response instanceof PushTelemetryResponse pushed) {
                return OptionalInt.of(pushed.data().errorCode());
            }
            if (response instanceof CreateTopicsResponse created) {
                return OptionalInt.of(created.data().topics().iterator().next().errorCode());
            }
            if (response instanceof DeleteTopicsResponse deleted) {
                return OptionalInt.of(deleted.data().responses().iterator().next().errorCode());
            }
            return OptionalInt.of(((CreatePartitionsResponse) response).data().results().get(0).errorCode());
        } catch (IOException e) {
            throw new AssertionError("the hand-written administration request was not answered", e);
        }
    }
}
