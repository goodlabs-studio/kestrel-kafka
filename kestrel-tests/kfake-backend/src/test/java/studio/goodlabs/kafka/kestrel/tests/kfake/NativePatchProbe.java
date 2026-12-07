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
import org.apache.kafka.common.message.CreateTopicsRequestData;
import org.apache.kafka.common.message.CreateTopicsResponseData;
import org.apache.kafka.common.message.FetchRequestData;
import org.apache.kafka.common.message.FetchResponseData;
import org.apache.kafka.common.message.FindCoordinatorRequestData;
import org.apache.kafka.common.message.FindCoordinatorResponseData;
import org.apache.kafka.common.message.HeartbeatRequestData;
import org.apache.kafka.common.message.HeartbeatResponseData;
import org.apache.kafka.common.message.MetadataRequestData;
import org.apache.kafka.common.message.MetadataResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.ObjectSerializationCache;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.requests.ResponseHeader;

/**
 * FindCoordinator and Fetch written by hand on a connection of their own, and their answers read as they were encoded: what a
 * response patch changes is what the answer reports, so no client library may interpret, retry or correct it.
 */
final class NativePatchProbe {

    private static final short FIND_COORDINATOR = 4;
    private static final short FETCH = 11;

    private NativePatchProbe() { }

    /** The error code of one Heartbeat of an unknown member of {@code group}, read as encoded; the cluster's own answer is not 0. */
    static int heartbeatError(String address, String group) {
        short version = 3;
        HeartbeatRequestData data = new HeartbeatRequestData().setGroupId(group).setGenerationId(1).setMemberId("contract-member");
        ByteBuffer body = exchange(address, ApiKeys.HEARTBEAT, version, data);
        return new HeartbeatResponseData(new ByteBufferAccessor(body), version).errorCode();
    }

    /** The error code the answer reports for {@code group}, and nothing else of it. */
    static int findCoordinatorError(String address, String group) {
        FindCoordinatorRequestData data = new FindCoordinatorRequestData().setKeyType((byte) 0).setCoordinatorKeys(List.of(group));
        ByteBuffer body = exchange(address, ApiKeys.FIND_COORDINATOR, FIND_COORDINATOR, data);
        FindCoordinatorResponseData response = new FindCoordinatorResponseData(new ByteBufferAccessor(body), FIND_COORDINATOR);
        return response.coordinators().stream().filter(c -> c.key().equals(group)).findFirst()
                .orElseThrow(() -> new AssertionError("the answer has no entry for " + group)).errorCode();
    }

    /** The whole entry the answer carries for {@code group}: error code, node id, host and port, as {@code error:node:host:port}. */
    static String findCoordinatorEntry(String address, String group) {
        FindCoordinatorRequestData data = new FindCoordinatorRequestData().setKeyType((byte) 0).setCoordinatorKeys(List.of(group));
        ByteBuffer body = exchange(address, ApiKeys.FIND_COORDINATOR, FIND_COORDINATOR, data);
        FindCoordinatorResponseData response = new FindCoordinatorResponseData(new ByteBufferAccessor(body), FIND_COORDINATOR);
        FindCoordinatorResponseData.Coordinator c = response.coordinators().stream().filter(e -> e.key().equals(group)).findFirst()
                .orElseThrow(() -> new AssertionError("the answer has no entry for " + group));
        return c.errorCode() + ":" + c.nodeId() + ":" + c.host() + ":" + c.port();
    }

    /** The broker the answer names as the coordinator of the transactional id {@code key}. */
    static int findTransactionCoordinatorNode(String address, String key) {
        FindCoordinatorRequestData data = new FindCoordinatorRequestData().setKeyType((byte) 1).setCoordinatorKeys(List.of(key));
        ByteBuffer body = exchange(address, ApiKeys.FIND_COORDINATOR, FIND_COORDINATOR, data);
        FindCoordinatorResponseData response = new FindCoordinatorResponseData(new ByteBufferAccessor(body), FIND_COORDINATOR);
        return response.coordinators().stream().filter(c -> c.key().equals(key)).findFirst()
                .orElseThrow(() -> new AssertionError("the answer has no entry for " + key)).nodeId();
    }

    /** The broker the answer names as the coordinator of the share partition {@code key} (FindCoordinator v6, key type 2). */
    static int findShareCoordinatorNode(String address, String key) {
        FindCoordinatorRequestData data = new FindCoordinatorRequestData().setKeyType((byte) 2).setCoordinatorKeys(List.of(key));
        ByteBuffer body = exchange(address, ApiKeys.FIND_COORDINATOR, (short) 6, data);
        FindCoordinatorResponseData response = new FindCoordinatorResponseData(new ByteBufferAccessor(body), (short) 6);
        return response.coordinators().stream().filter(c -> c.key().equals(key)).findFirst()
                .orElseThrow(() -> new AssertionError("the answer has no entry for " + key)).nodeId();
    }

    /** The broker the answer names as the coordinator of {@code group}, and nothing else of it: no client follows or repairs it. */
    static int findCoordinatorNode(String address, String group) {
        FindCoordinatorRequestData data = new FindCoordinatorRequestData().setKeyType((byte) 0).setCoordinatorKeys(List.of(group));
        ByteBuffer body = exchange(address, ApiKeys.FIND_COORDINATOR, FIND_COORDINATOR, data);
        FindCoordinatorResponseData response = new FindCoordinatorResponseData(new ByteBufferAccessor(body), FIND_COORDINATOR);
        return response.coordinators().stream().filter(c -> c.key().equals(group)).findFirst()
                .orElseThrow(() -> new AssertionError("the answer has no entry for " + group)).nodeId();
    }

    /** The high watermark and the last stable offset the answer reports for {@code topic}-0, fetched from offset 0. */
    static long[] fetchOffsets(String address, String topic) {
        FetchRequestData data = new FetchRequestData()
                .setReplicaId(-1)
                .setMaxWaitMs(100)
                .setMinBytes(1)
                .setMaxBytes(1 << 20)
                .setIsolationLevel((byte) 0)
                .setTopics(List.of(new FetchRequestData.FetchTopic()
                        .setTopic(topic)
                        .setPartitions(List.of(new FetchRequestData.FetchPartition()
                                .setPartition(0)
                                .setCurrentLeaderEpoch(-1)
                                .setFetchOffset(0)
                                .setLastFetchedEpoch(-1)
                                .setLogStartOffset(-1)
                                .setPartitionMaxBytes(1 << 20)))));
        ByteBuffer body = exchange(address, ApiKeys.FETCH, FETCH, data);
        FetchResponseData response = new FetchResponseData(new ByteBufferAccessor(body), FETCH);
        for (FetchResponseData.FetchableTopicResponse t : response.responses()) {
            if (t.topic().equals(topic)) {
                for (FetchResponseData.PartitionData p : t.partitions()) {
                    if (p.partitionIndex() == 0) {
                        return new long[] {p.highWatermark(), p.lastStableOffset(), p.preferredReadReplica()};
                    }
                }
            }
        }
        throw new AssertionError("the answer has no partition " + topic + "-0");
    }

    /** What the answer to one Metadata request (version 7) that names {@code topic} reports, as named fields; see ResponsePatchContract. */
    static java.util.Map<String, String> metadataReported(String address, String topic) {
        MetadataRequestData data = new MetadataRequestData()
                .setTopics(List.of(new MetadataRequestData.MetadataRequestTopic().setName(topic)))
                .setAllowAutoTopicCreation(false);
        ByteBuffer body = exchange(address, ApiKeys.METADATA, (short) 7, data);
        MetadataResponseData response = new MetadataResponseData(new ByteBufferAccessor(body), (short) 7);
        java.util.Map<String, String> m = new java.util.LinkedHashMap<>();
        for (var t : response.topics()) {
            if (!t.name().equals(topic)) {
                continue;
            }
            m.put("topicError", Integer.toString(t.errorCode()));
            m.put("partitionCount", Integer.toString(t.partitions().size()));
            var p = t.partitions().stream().filter(x -> x.partitionIndex() == 0).findFirst().orElse(null);
            m.put("leader", p == null ? "-" : Integer.toString(p.leaderId()));
            m.put("leaderEpoch", p == null ? "-" : Integer.toString(p.leaderEpoch()));
            m.put("replicas", p == null ? "-" : joined(p.replicaNodes()));
            m.put("isr", p == null ? "-" : joined(p.isrNodes()));
            m.put("offline", p == null ? "-" : joined(p.offlineReplicas()));
        }
        if (m.isEmpty()) {
            throw new AssertionError("the answer does not mention topic " + topic);
        }
        m.put("throttle", Integer.toString(response.throttleTimeMs()));
        m.put("controller", Integer.toString(response.controllerId()));
        return m;
    }

    /** What the answer to one DescribeCluster (version 0) reports, as named fields; see ResponsePatchContract. */
    static java.util.Map<String, String> describeClusterReported(String address) {
        org.apache.kafka.common.message.DescribeClusterRequestData data = new org.apache.kafka.common.message.DescribeClusterRequestData();
        org.apache.kafka.common.message.DescribeClusterResponseData response = new org.apache.kafka.common.message.DescribeClusterResponseData(
                new ByteBufferAccessor(exchange(address, ApiKeys.DESCRIBE_CLUSTER, (short) 0, data)), (short) 0);
        java.util.Map<String, String> m = new java.util.LinkedHashMap<>();
        m.put("controller", Integer.toString(response.controllerId()));
        m.put("brokers", Integer.toString(response.brokers().size()));
        return m;
    }

    private static String joined(List<Integer> values) {
        return values.stream().map(String::valueOf).collect(java.util.stream.Collectors.joining(","));
    }

    /** What the answer to one Fetch (version 11) of {@code topic}-0 from offset 0 reports, as named fields; see ResponsePatchContract. */
    static java.util.Map<String, String> fetchReported(String address, String topic) {
        FetchRequestData data = new FetchRequestData()
                .setReplicaId(-1)
                .setMaxWaitMs(100)
                .setMinBytes(1)
                .setMaxBytes(1 << 20)
                .setIsolationLevel((byte) 0)
                .setTopics(List.of(new FetchRequestData.FetchTopic()
                        .setTopic(topic)
                        .setPartitions(List.of(new FetchRequestData.FetchPartition()
                                .setPartition(0)
                                .setCurrentLeaderEpoch(-1)
                                .setFetchOffset(0)
                                .setLastFetchedEpoch(-1)
                                .setLogStartOffset(-1)
                                .setPartitionMaxBytes(1 << 20)))));
        FetchResponseData response = new FetchResponseData(new ByteBufferAccessor(exchange(address, ApiKeys.FETCH, FETCH, data)), FETCH);
        for (FetchResponseData.FetchableTopicResponse t : response.responses()) {
            if (!t.topic().equals(topic)) {
                continue;
            }
            for (FetchResponseData.PartitionData p : t.partitions()) {
                if (p.partitionIndex() == 0) {
                    java.util.Map<String, String> m = new java.util.LinkedHashMap<>();
                    m.put("partitionError", Integer.toString(p.errorCode()));
                    m.put("hwm", Long.toString(p.highWatermark()));
                    m.put("lso", Long.toString(p.lastStableOffset()));
                    m.put("logStart", Long.toString(p.logStartOffset()));
                    m.put("recordBytes", Integer.toString(p.records() == null ? 0 : p.records().sizeInBytes()));
                    m.put("preferred", Integer.toString(p.preferredReadReplica()));
                    m.put("throttle", Integer.toString(response.throttleTimeMs()));
                    return m;
                }
            }
        }
        throw new AssertionError("the answer has no partition " + topic + "-0");
    }

    /** What the answer to one CreateTopics (version 5) of {@code topic}, which exists, reports: its error and the throttle time. */
    static java.util.Map<String, String> createTopicsReported(String address, String topic) {
        CreateTopicsRequestData data = new CreateTopicsRequestData()
                .setTimeoutMs(5_000)
                .setTopics(new CreateTopicsRequestData.CreatableTopicCollection(List.of(
                        new CreateTopicsRequestData.CreatableTopic()
                                .setName(topic)
                                .setNumPartitions(1)
                                .setReplicationFactor((short) 1)).iterator()));
        CreateTopicsResponseData response = new CreateTopicsResponseData(
                new ByteBufferAccessor(exchange(address, ApiKeys.CREATE_TOPICS, (short) 5, data)), (short) 5);
        java.util.Map<String, String> m = new java.util.LinkedHashMap<>();
        m.put("topicError", Integer.toString(response.topics().iterator().next().errorCode()));
        m.put("throttle", Integer.toString(response.throttleTimeMs()));
        return m;
    }

    /** The controller id the broker at {@code address} reports in an answer to Metadata (version 5, no topics). */
    static int controllerReportedBy(String address) {
        MetadataRequestData data = new MetadataRequestData().setTopics(List.of()).setAllowAutoTopicCreation(false);
        ByteBuffer body = exchange(address, ApiKeys.METADATA, (short) 5, data);
        return new MetadataResponseData(new ByteBufferAccessor(body), (short) 5).controllerId();
    }

    /** The error code the broker at {@code address} answers one CreateTopics (version 5) for {@code topic} with. */
    static int createTopicError(String address, String topic) {
        CreateTopicsRequestData data = new CreateTopicsRequestData()
                .setTimeoutMs(5_000)
                .setTopics(new CreateTopicsRequestData.CreatableTopicCollection(List.of(
                        new CreateTopicsRequestData.CreatableTopic()
                                .setName(topic)
                                .setNumPartitions(1)
                                .setReplicationFactor((short) 1)).iterator()));
        ByteBuffer body = exchange(address, ApiKeys.CREATE_TOPICS, (short) 5, data);
        return new CreateTopicsResponseData(new ByteBufferAccessor(body), (short) 5).topics().iterator().next().errorCode();
    }

    private static ByteBuffer exchange(String address, ApiKeys key, short version, ApiMessage data) {
        RequestHeader header = new RequestHeader(key, version, "kestrel-patch-probe", 11);
        ObjectSerializationCache cache = new ObjectSerializationCache();
        short headerVersion = header.headerVersion();
        int size = header.data().size(cache, headerVersion) + data.size(cache, version);
        ByteBuffer frame = ByteBuffer.allocate(size);
        ByteBufferAccessor accessor = new ByteBufferAccessor(frame);
        header.data().write(accessor, cache, headerVersion);
        data.write(accessor, cache, version);
        int colon = address.lastIndexOf(':');
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(address.substring(0, colon), Integer.parseInt(address.substring(colon + 1))), 10_000);
            socket.setSoTimeout(10_000);
            OutputStream out = socket.getOutputStream();
            out.write(ByteBuffer.allocate(4).putInt(frame.array().length).array());
            out.write(frame.array());
            out.flush();
            DataInputStream in = new DataInputStream(socket.getInputStream());
            byte[] answer = new byte[in.readInt()];
            in.readFully(answer);
            ByteBuffer buffer = ByteBuffer.wrap(answer);
            ResponseHeader.parse(buffer, key.responseHeaderVersion(version));
            return buffer;
        } catch (IOException e) {
            throw new AssertionError("the request could not be answered: " + e, e);
        }
    }
}
