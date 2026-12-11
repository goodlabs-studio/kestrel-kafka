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
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.DescribeConfigsRequestData;
import org.apache.kafka.common.message.DescribeConfigsResponseData;
import org.apache.kafka.common.message.OffsetForLeaderEpochRequestData;
import org.apache.kafka.common.message.OffsetForLeaderEpochResponseData;
import org.apache.kafka.common.message.PushTelemetryRequestData;
import org.apache.kafka.common.message.SaslHandshakeRequestData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.ObjectSerializationCache;
import org.apache.kafka.common.requests.AbstractResponse;
import org.apache.kafka.common.requests.DescribeConfigsResponse;
import org.apache.kafka.common.requests.OffsetsForLeaderEpochResponse;
import org.apache.kafka.common.requests.PushTelemetryResponse;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.requests.SaslHandshakeResponse;
import studio.goodlabs.kafka.kestrel.contract.ObservationTraffic.HandRequest;
import studio.goodlabs.kafka.kestrel.domain.event.PartitionReference;
import studio.goodlabs.kafka.kestrel.domain.event.ResponseErrors;
import studio.goodlabs.kafka.kestrel.domain.event.TopicReference;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;

/**
 * One request written by hand on a connection of its own (SaslHandshake, PushTelemetry, DescribeConfigs, OffsetForLeaderEpoch),
 * and the errors its answer carries, read with the Apache Kafka client's own message classes. No client library retries or
 * interprets the answer, and nothing of the backend's decoding is involved, so it is the independent evidence of what the wire
 * carried.
 */
final class NativeAnswerProbe {

    private NativeAnswerProbe() {}

    /** The errors the answer to {@code request} carried. */
    static ResponseErrors ask(String address, HandRequest request) {
        ApiKeys key;
        short version;
        ApiMessage data;
        switch (request) {
            case SASL_HANDSHAKE_UNSUPPORTED_MECHANISM:
                key = ApiKeys.SASL_HANDSHAKE;
                version = 1;
                data = new SaslHandshakeRequestData().setMechanism("KESTREL-NO-SUCH-MECHANISM");
                break;
            case SASL_HANDSHAKE_SUPPORTED_MECHANISM:
                key = ApiKeys.SASL_HANDSHAKE;
                version = 1;
                data = new SaslHandshakeRequestData().setMechanism("PLAIN");
                break;
            case PUSH_TELEMETRY_UNKNOWN_SUBSCRIPTION:
                key = ApiKeys.PUSH_TELEMETRY;
                version = 0;
                data = new PushTelemetryRequestData().setClientInstanceId(Uuid.randomUuid()).setSubscriptionId(987_654)
                        .setTerminating(false).setCompressionType((byte) 0); // metrics: empty by default (byte[] up to 3.x, ByteBuffer from 4.0)
                break;
            case DESCRIBE_CONFIGS_PRESENT_AND_MISSING_TOPIC:
                key = ApiKeys.DESCRIBE_CONFIGS;
                version = 4;
                DescribeConfigsRequestData describe = new DescribeConfigsRequestData();
                for (String topic : List.of("contract-topic", "missing-topic")) {
                    describe.resources().add(new DescribeConfigsRequestData.DescribeConfigsResource()
                            .setResourceType((byte) 2).setResourceName(topic).setConfigurationKeys(null));
                }
                data = describe;
                break;
            case OFFSET_FOR_LEADER_EPOCH_PRESENT_AND_MISSING_TOPIC:
                key = ApiKeys.OFFSET_FOR_LEADER_EPOCH;
                version = 4;
                OffsetForLeaderEpochRequestData epochs = new OffsetForLeaderEpochRequestData().setReplicaId(-1);
                for (String topic : List.of("contract-topic", "missing-topic")) {
                    OffsetForLeaderEpochRequestData.OffsetForLeaderTopic asked =
                            new OffsetForLeaderEpochRequestData.OffsetForLeaderTopic().setTopic(topic);
                    asked.partitions().add(new OffsetForLeaderEpochRequestData.OffsetForLeaderPartition()
                            .setPartition(0).setCurrentLeaderEpoch(-1).setLeaderEpoch(0));
                    epochs.topics().add(asked);
                }
                data = epochs;
                break;
            default:
                throw new IllegalArgumentException("no hand-written request for " + request);
        }
        RequestHeader header = new RequestHeader(key, version, "kestrel-answer-probe", 12);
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
            return errorsOf(AbstractResponse.parseResponse(ByteBuffer.wrap(answer), header));
        } catch (IOException e) {
            throw new AssertionError("the hand-written " + request + " was not answered", e);
        }
    }

    private static ResponseErrors errorsOf(AbstractResponse response) {
        if (response instanceof SaslHandshakeResponse handshake) {
            return new ResponseErrors(Optional.of(KafkaErrorCode.of(handshake.data().errorCode())), List.of(), false);
        }
        if (response instanceof PushTelemetryResponse pushed) {
            return new ResponseErrors(Optional.of(KafkaErrorCode.of(pushed.data().errorCode())), List.of(), false);
        }
        List<ResponseErrors.EntityError> entities = new ArrayList<>();
        if (response instanceof DescribeConfigsResponse described) {
            for (DescribeConfigsResponseData.DescribeConfigsResult resource : described.data().results()) {
                entities.add(new ResponseErrors.EntityError(
                        new ResponseErrors.Entity.ConfigResource(resource.resourceType(), resource.resourceName()),
                        KafkaErrorCode.of(resource.errorCode())));
            }
            return new ResponseErrors(Optional.empty(), entities, false);
        }
        if (response instanceof OffsetsForLeaderEpochResponse epochs) {
            for (OffsetForLeaderEpochResponseData.OffsetForLeaderTopicResult topic : epochs.data().topics()) {
                for (OffsetForLeaderEpochResponseData.EpochEndOffset partition : topic.partitions()) {
                    entities.add(new ResponseErrors.EntityError(
                            new ResponseErrors.Entity.Partition(
                                    new PartitionReference(new TopicReference.Resolved(topic.topic()), partition.partition())),
                            KafkaErrorCode.of(partition.errorCode())));
                }
            }
            return new ResponseErrors(Optional.empty(), entities, false);
        }
        throw new AssertionError("an answer this probe does not read: " + response.getClass());
    }
}
