// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerPartitionAssignor;
import org.apache.kafka.clients.consumer.internals.ConsumerProtocol;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.message.FindCoordinatorRequestData;
import org.apache.kafka.common.message.HeartbeatRequestData;
import org.apache.kafka.common.message.JoinGroupRequestData;
import org.apache.kafka.common.message.LeaveGroupRequestData.MemberIdentity;
import org.apache.kafka.common.message.OffsetCommitRequestData;
import org.apache.kafka.common.message.SyncGroupRequestData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.requests.FindCoordinatorRequest;
import org.apache.kafka.common.requests.FindCoordinatorResponse;
import org.apache.kafka.common.requests.HeartbeatRequest;
import org.apache.kafka.common.requests.HeartbeatResponse;
import org.apache.kafka.common.requests.JoinGroupRequest;
import org.apache.kafka.common.requests.JoinGroupResponse;
import org.apache.kafka.common.requests.LeaveGroupRequest;
import org.apache.kafka.common.requests.LeaveGroupResponse;
import org.apache.kafka.common.requests.OffsetCommitRequest;
import org.apache.kafka.common.requests.OffsetCommitResponse;
import org.apache.kafka.common.requests.OffsetFetchRequest;
import org.apache.kafka.common.requests.OffsetFetchResponse;
import org.apache.kafka.common.requests.SyncGroupRequest;
import org.apache.kafka.common.requests.SyncGroupResponse;

/**
 * One classic group member driven by exact requests at fixed versions (FindCoordinator v3, JoinGroup v5, SyncGroup v3, Heartbeat v3,
 * LeaveGroup v2, OffsetCommit v7, OffsetFetch v7). The member identity belongs to this object, not to its socket; a stale route is
 * retained until an explicit discovery replaces it. Every call returns the actual response error and nothing here retries,
 * reroutes or interprets it: the declared expectation is compared by the caller.
 */
final class GroupWire {
    private static final String CLIENT = "kestrel-wire";
    private static final int SESSION_MILLIS = 30_000;
    private final String group;
    private final String topic;
    private WireConnection connection;
    private String memberId = "";
    private int generation = -1;
    private boolean leader;

    GroupWire(String group, String topic, WireConnection bootstrap) {
        this.group = group;
        this.topic = topic;
        this.connection = bootstrap;
    }

    WireConnection connection() { return connection; }

    /** Replace this member's socket with one to {@code endpoint}, the coordinator a lookup named; the identity is untouched. */
    void rebind(String endpoint, int timeoutMillis) throws IOException {
        var next = WireConnection.open(endpoint, timeoutMillis);
        connection.close();
        connection = next;
    }
    /** The member identity this object holds; empty before a join. */
    String memberId() { return memberId; }
    int generation() { return generation; }

    /**
     * A JoinGroup that names {@code id} on this object's connection. Whether the identity belongs to this object is the caller's
     * concern: a success from the member's own connection is adopted, any other answer is only reported.
     */
    int joinNamed(String id, boolean adopt, int timeoutMillis, String[] joined) throws IOException {
        var response = join(id, timeoutMillis);
        if (response.data().errorCode() == 0) {
            joined[0] = response.data().memberId();
            joined[1] = Integer.toString(response.data().generationId());
            if (adopt) {
                memberId = response.data().memberId();
                generation = response.data().generationId();
                leader = memberId.equals(response.data().leader());
            }
        }
        return response.data().errorCode();
    }

    /** Heartbeat for {@code id} at {@code at} on this object's connection. */
    int heartbeatNamed(String id, int at, int timeoutMillis) throws IOException {
        var data = new HeartbeatRequestData().setGroupId(group).setGenerationId(at).setMemberId(id);
        return connection.call(HeartbeatResponse.class, ApiKeys.HEARTBEAT, (short) 3, new HeartbeatRequest.Builder(data), CLIENT, timeoutMillis)
                .data().errorCode();
    }

    /** LeaveGroup for {@code id} on this object's connection. */
    int leaveNamed(String id, int timeoutMillis) throws IOException {
        var builder = new LeaveGroupRequest.Builder(group, List.of(new MemberIdentity().setMemberId(id)));
        return connection.call(LeaveGroupResponse.class, ApiKeys.LEAVE_GROUP, (short) 2, builder, CLIENT, timeoutMillis).data().errorCode();
    }
    void close() { connection.close(); }

    /** FindCoordinator, then a fresh socket to the coordinator it names. */
    int discover(int timeoutMillis) throws IOException {
        var data = new FindCoordinatorRequestData().setKeyType(FindCoordinatorRequest.CoordinatorType.GROUP.id()).setKey(group);
        var response = connection.call(FindCoordinatorResponse.class, ApiKeys.FIND_COORDINATOR, (short) 3,
                new FindCoordinatorRequest.Builder(data), CLIENT, timeoutMillis);
        int error = response.data().errorCode();
        if (error != 0) return error;
        var next = WireConnection.open(response.data().host() + ":" + response.data().port(), timeoutMillis);
        connection.close();
        connection = next;
        return 0;
    }

    private JoinGroupResponse join(String id, int timeoutMillis) throws IOException {
        var metadata = ConsumerProtocol.serializeSubscription(new ConsumerPartitionAssignor.Subscription(List.of(topic)));
        var protocol = new JoinGroupRequestData.JoinGroupRequestProtocol().setName("range").setMetadata(toBytes(metadata));
        var data = new JoinGroupRequestData().setGroupId(group).setSessionTimeoutMs(SESSION_MILLIS).setRebalanceTimeoutMs(SESSION_MILLIS)
                .setMemberId(id).setProtocolType("consumer").setProtocols(new JoinGroupRequestData.JoinGroupRequestProtocolCollection(List.of(protocol).iterator()));
        return connection.call(JoinGroupResponse.class, ApiKeys.JOIN_GROUP, (short) 5, new JoinGroupRequest.Builder(data), CLIENT, timeoutMillis);
    }

    /** JoinGroup; a MEMBER_ID_REQUIRED answer (79) is answered once with the member id the coordinator assigned. */
    int join(boolean firstPhaseOnly, int timeoutMillis) throws IOException {
        // The first phase is a join that names no member, which is what makes the coordinator assign one (79).
        var first = join(firstPhaseOnly ? "" : memberId, timeoutMillis);
        if (first.data().errorCode() == 79) {
            memberId = first.data().memberId();
            if (firstPhaseOnly) return 79;
            first = join(memberId, timeoutMillis);
        } else if (firstPhaseOnly) {
            return first.data().errorCode();
        }
        if (first.data().errorCode() == 0) {
            memberId = first.data().memberId();
            generation = first.data().generationId();
            leader = memberId.equals(first.data().leader());
        }
        return first.data().errorCode();
    }

    /** SyncGroup; the leader assigns partition zero of the topic to itself, as the plan's single member does. */
    int sync(int timeoutMillis) throws IOException {
        var data = new SyncGroupRequestData().setGroupId(group).setGenerationId(generation).setMemberId(memberId)
                .setProtocolType("consumer").setProtocolName("range");
        if (leader) {
            var assignment = ConsumerProtocol.serializeAssignment(new ConsumerPartitionAssignor.Assignment(List.of(new TopicPartition(topic, 0))));
            data.setAssignments(List.of(new SyncGroupRequestData.SyncGroupRequestAssignment().setMemberId(memberId).setAssignment(toBytes(assignment))));
        }
        return connection.call(SyncGroupResponse.class, ApiKeys.SYNC_GROUP, (short) 3, new SyncGroupRequest.Builder(data), CLIENT, timeoutMillis)
                .data().errorCode();
    }

    int heartbeat(int timeoutMillis) throws IOException {
        var data = new HeartbeatRequestData().setGroupId(group).setGenerationId(generation).setMemberId(memberId);
        return connection.call(HeartbeatResponse.class, ApiKeys.HEARTBEAT, (short) 3, new HeartbeatRequest.Builder(data), CLIENT, timeoutMillis)
                .data().errorCode();
    }

    int leave(int timeoutMillis) throws IOException {
        var builder = new LeaveGroupRequest.Builder(group, List.of(new MemberIdentity().setMemberId(memberId)));
        return connection.call(LeaveGroupResponse.class, ApiKeys.LEAVE_GROUP, (short) 2, builder, CLIENT, timeoutMillis).data().errorCode();
    }

    /** OffsetCommit of partition zero; a memberless commit carries no member identity or generation. */
    int commit(long offset, boolean memberless, int timeoutMillis) throws IOException {
        var partition = new OffsetCommitRequestData.OffsetCommitRequestPartition().setPartitionIndex(0).setCommittedOffset(offset)
                .setCommittedLeaderEpoch(-1).setCommittedMetadata("");
        var data = new OffsetCommitRequestData().setGroupId(group).setGenerationIdOrMemberEpoch(memberless ? -1 : generation)
                .setMemberId(memberless ? "" : memberId)
                .setTopics(List.of(new OffsetCommitRequestData.OffsetCommitRequestTopic().setName(topic).setPartitions(List.of(partition))));
        var response = connection.call(OffsetCommitResponse.class, ApiKeys.OFFSET_COMMIT, (short) 7, new OffsetCommitRequest.Builder(data), CLIENT, timeoutMillis);
        return response.data().topics().stream().flatMap(t -> t.partitions().stream()).findFirst()
                .orElseThrow(() -> new IllegalStateException("OffsetCommit response names no partition")).errorCode();
    }

    /**
     * One exact batched OffsetFetch (v8) naming several groups for one partition on this member's coordinator connection. Each group's
     * answer is its own: the group-level error when there is one, otherwise the partition's error and committed offset.
     */
    List<studio.goodlabs.kafka.kestrel.domain.kafka.GroupOffsetResult> batchFetch(List<String> groups, String topicName, int partition, int timeoutMillis) throws IOException {
        var request = new java.util.LinkedHashMap<String, List<TopicPartition>>();
        for (var g : groups) request.put(g, List.of(new TopicPartition(topicName, partition)));
        var response = connection.call(OffsetFetchResponse.class, ApiKeys.OFFSET_FETCH, (short) 8,
                new OffsetFetchRequest.Builder(request, false, false), CLIENT, timeoutMillis);
        var results = new java.util.ArrayList<studio.goodlabs.kafka.kestrel.domain.kafka.GroupOffsetResult>();
        for (var g : groups) {
            int groupError = response.groupLevelError(g).code();
            if (groupError != 0) { results.add(new studio.goodlabs.kafka.kestrel.domain.kafka.GroupOffsetResult(g, groupError, java.util.OptionalLong.empty())); continue; }
            var data = response.partitionDataMap(g).get(new TopicPartition(topicName, partition));
            if (data == null) throw new IllegalStateException("batched OffsetFetch names no partition for group " + g);
            results.add(data.error.code() != 0
                    ? new studio.goodlabs.kafka.kestrel.domain.kafka.GroupOffsetResult(g, data.error.code(), java.util.OptionalLong.empty())
                    : new studio.goodlabs.kafka.kestrel.domain.kafka.GroupOffsetResult(g, 0, java.util.OptionalLong.of(data.offset)));
        }
        return results;
    }

    /** RequireStable OffsetFetch (v7) of partition zero: {top error, partition error, offset}; the offset is -1 unless the partition answered cleanly. */
    long[] fetchStable(int timeoutMillis) throws IOException {
        var builder = new OffsetFetchRequest.Builder(group, true, List.of(new TopicPartition(topic, 0)), false);
        var response = connection.call(OffsetFetchResponse.class, ApiKeys.OFFSET_FETCH, (short) 7, builder, CLIENT, timeoutMillis);
        if (response.error().code() != 0) return new long[] {response.error().code(), 0, -1};
        var data = response.partitionDataMap(group).get(new TopicPartition(topic, 0));
        if (data == null) throw new IllegalStateException("OffsetFetch response names no partition zero");
        return new long[] {0, data.error.code(), data.error.code() == 0 ? data.offset : -1};
    }

    /** OffsetFetch of partition zero: {error, offset}. */
    long[] fetch(int timeoutMillis) throws IOException {
        var builder = new OffsetFetchRequest.Builder(group, false, List.of(new TopicPartition(topic, 0)), false);
        var response = connection.call(OffsetFetchResponse.class, ApiKeys.OFFSET_FETCH, (short) 7, builder, CLIENT, timeoutMillis);
        if (response.error().code() != 0) return new long[] {response.error().code(), -1};
        var data = response.partitionDataMap(group).get(new TopicPartition(topic, 0));
        if (data == null) throw new IllegalStateException("OffsetFetch response names no partition zero");
        return new long[] {data.error.code(), data.offset};
    }

    private static byte[] toBytes(ByteBuffer buffer) {
        var copy = new byte[buffer.remaining()];
        buffer.duplicate().get(copy);
        return copy;
    }
}
