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

    /** JoinGroup attempts a bounded join may send, counting a MEMBER_ID_REQUIRED round as the two requests it is. */
    static final int MAX_JOINS = 5;
    /** SyncGroup attempts a bounded sync may send. */
    static final int MAX_SYNCS = 2;
    private static final int MEMBER_ID_REQUIRED = 79, UNKNOWN_MEMBER_ID = 25, REBALANCE_IN_PROGRESS = 27, ILLEGAL_GENERATION = 22;

    /**
     * The client's join recovery, bounded: ask to join; adopt the member ID the coordinator assigns (79) and ask again; start over
     * without an identity when the coordinator does not know it (25); ask again while a rebalance is in progress (27). Any other
     * answer is returned as it came. At most {@link #MAX_JOINS} JoinGroup requests are sent, and each request is bounded by what is
     * left of {@code budgetMillis}; there is no pause between attempts, so no outcome depends on elapsed time.
     */
    int joinStable(int budgetMillis) throws IOException {
        long end = System.nanoTime() + java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(budgetMillis);
        String id = memberId;
        for (int sent = 0; sent < MAX_JOINS; sent++) {
            var response = join(id, remaining(end));
            int error = response.data().errorCode();
            switch (error) {
                case 0 -> {
                    memberId = response.data().memberId();
                    generation = response.data().generationId();
                    leader = memberId.equals(response.data().leader());
                    return 0;
                }
                case MEMBER_ID_REQUIRED -> { id = response.data().memberId(); memberId = id; }
                case UNKNOWN_MEMBER_ID -> { id = ""; memberId = ""; }
                case REBALANCE_IN_PROGRESS -> { }
                default -> { return error; }
            }
        }
        throw new IllegalStateException("the group did not stabilise within " + MAX_JOINS + " JoinGroup requests");
    }

    /**
     * Sync; when the coordinator no longer holds this generation or member (22, 25) or is rebalancing (27), join again (bounded as
     * {@link #joinStable}) and sync once more. At most {@link #MAX_SYNCS} SyncGroup requests are sent.
     */
    int syncOrRejoin(int budgetMillis) throws IOException {
        long end = System.nanoTime() + java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(budgetMillis);
        int error = sync(remaining(end));
        if (error != ILLEGAL_GENERATION && error != UNKNOWN_MEMBER_ID && error != REBALANCE_IN_PROGRESS) return error;
        if (error == UNKNOWN_MEMBER_ID) { memberId = ""; }
        int joined = joinStable(remaining(end));
        if (joined != 0) return joined;
        return sync(remaining(end));
    }

    private static int remaining(long endNanos) throws IOException {
        long left = java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(endNanos - System.nanoTime());
        if (left <= 0) throw new java.net.SocketTimeoutException("the bounded group operation's budget ended");
        return (int) Math.min(left, Integer.MAX_VALUE);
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
        var response = connection.call(OffsetCommitResponse.class, ApiKeys.OFFSET_COMMIT, (short) 7, KafkaClientsCompat.offsetCommit(data), CLIENT, timeoutMillis);
        return WireResponses.offsetCommit(response.data(), topic, 0);
    }


    /**
     * One memberless OffsetCommit (v7) naming several partitions of the topic: each partition's own error, with the offset the request carried for it.
     * The answers are returned in the request's partition order, whatever order the response lists them in.
     */
    List<studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult> commitPartitions(String topic, List<studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult> checks, int timeoutMillis) throws IOException {
        var parts = new java.util.ArrayList<OffsetCommitRequestData.OffsetCommitRequestPartition>();
        for (var c : checks) parts.add(new OffsetCommitRequestData.OffsetCommitRequestPartition().setPartitionIndex(c.partition()).setCommittedOffset(c.offset())
                .setCommittedLeaderEpoch(-1).setCommittedMetadata(""));
        var data = new OffsetCommitRequestData().setGroupId(group).setGenerationIdOrMemberEpoch(-1).setMemberId("")
                .setTopics(List.of(new OffsetCommitRequestData.OffsetCommitRequestTopic().setName(topic).setPartitions(parts)));
        var response = connection.call(OffsetCommitResponse.class, ApiKeys.OFFSET_COMMIT, (short) 7, KafkaClientsCompat.offsetCommit(data), CLIENT, timeoutMillis);
        var topics = response.data().topics().stream().filter(t -> topic.equals(t.name())).toList();
        if (topics.size() != 1 || response.data().topics().size() != 1) throw new IllegalStateException("OffsetCommit response does not name exactly topic " + topic);
        var answered = new java.util.HashMap<Integer, Integer>();
        for (var p : topics.get(0).partitions()) if (answered.put(p.partitionIndex(), (int) p.errorCode()) != null) throw new IllegalStateException("OffsetCommit response repeats partition " + p.partitionIndex());
        var results = new java.util.ArrayList<studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult>();
        for (var c : checks) {
            var error = answered.remove(c.partition());
            if (error == null) throw new IllegalStateException("OffsetCommit response does not name partition " + c.partition());
            results.add(new studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult(c.partition(), c.offset(), error, false));
        }
        if (!answered.isEmpty()) throw new IllegalStateException("OffsetCommit response names partitions the request did not: " + answered.keySet());
        return results;
    }

    /** One OffsetFetch (v7) naming several partitions of the topic: each partition's error and committed offset (absent when it has none), in the request's order. */
    List<studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult> fetchPartitions(String topic, List<studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult> checks, int timeoutMillis) throws IOException {
        var asked = checks.stream().map(c -> new TopicPartition(topic, c.partition())).toList();
        var response = connection.call(OffsetFetchResponse.class, ApiKeys.OFFSET_FETCH, (short) 7, KafkaClientsCompat.offsetFetch(group, false, asked, false), CLIENT, timeoutMillis);
        short topError = KafkaClientsCompat.topLevelError(response, group);
        var results = new java.util.ArrayList<studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult>();
        for (int i = 0; i < asked.size(); i++) {
            int partition = checks.get(i).partition();
            if (topError != 0) { results.add(new studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult(partition, -1, topError, false)); continue; }
            var data = KafkaClientsCompat.partition(response, group, asked.get(i))
                    .orElseThrow(() -> new IllegalStateException("OffsetFetch response does not name partition " + partition));
            int error = data.error();
            results.add(error != 0 ? new studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult(partition, -1, error, false)
                    : data.offset() < 0 ? new studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult(partition, -1, 0, true)
                    : new studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult(partition, data.offset(), 0, false));
        }
        return results;
    }

    /**
     * One exact batched OffsetFetch (v8) naming several groups for one partition on this member's coordinator connection. Each group's
     * answer is its own: the group-level error when there is one, otherwise the partition's error and committed offset.
     */
    List<studio.goodlabs.kafka.kestrel.domain.kafka.GroupOffsetResult> batchFetch(List<String> groups, String topicName, int partition, int timeoutMillis) throws IOException {
        var request = new java.util.LinkedHashMap<String, List<TopicPartition>>();
        for (var g : groups) request.put(g, List.of(new TopicPartition(topicName, partition)));
        var response = connection.call(OffsetFetchResponse.class, ApiKeys.OFFSET_FETCH, (short) 8,
                KafkaClientsCompat.offsetFetch(request, false, false), CLIENT, timeoutMillis);
        var results = new java.util.ArrayList<studio.goodlabs.kafka.kestrel.domain.kafka.GroupOffsetResult>();
        for (var g : groups) {
            int groupError = KafkaClientsCompat.groupError(response, g);
            if (groupError != 0) { results.add(new studio.goodlabs.kafka.kestrel.domain.kafka.GroupOffsetResult(g, groupError, java.util.OptionalLong.empty())); continue; }
            var data = KafkaClientsCompat.partition(response, g, new TopicPartition(topicName, partition))
                    .orElseThrow(() -> new IllegalStateException("batched OffsetFetch names no partition for group " + g));
            results.add(data.error() != 0
                    ? new studio.goodlabs.kafka.kestrel.domain.kafka.GroupOffsetResult(g, data.error(), java.util.OptionalLong.empty())
                    // a group with no commit is answered with no error and the offset -1: reported as the clean answer it is, with no offset
                    : new studio.goodlabs.kafka.kestrel.domain.kafka.GroupOffsetResult(g, 0, data.offset() < 0 ? java.util.OptionalLong.empty() : java.util.OptionalLong.of(data.offset())));
        }
        return results;
    }

    /** RequireStable OffsetFetch (v7) of partition zero: {top error, partition error, offset}; the offset is -1 unless the partition answered cleanly. */
    long[] fetchStable(int timeoutMillis) throws IOException {
        var builder = KafkaClientsCompat.offsetFetch(group, true, List.of(new TopicPartition(topic, 0)), false);
        var response = connection.call(OffsetFetchResponse.class, ApiKeys.OFFSET_FETCH, (short) 7, builder, CLIENT, timeoutMillis);
        short error = KafkaClientsCompat.topLevelError(response, group);
        if (error != 0) return new long[] {error, 0, -1};
        var data = KafkaClientsCompat.partition(response, group, new TopicPartition(topic, 0))
                .orElseThrow(() -> new IllegalStateException("OffsetFetch response names no partition zero"));
        return new long[] {0, data.error(), data.error() == 0 ? data.offset() : -1};
    }

    /** OffsetFetch of partition zero: {error, offset}. */
    long[] fetch(int timeoutMillis) throws IOException {
        var builder = KafkaClientsCompat.offsetFetch(group, false, List.of(new TopicPartition(topic, 0)), false);
        var response = connection.call(OffsetFetchResponse.class, ApiKeys.OFFSET_FETCH, (short) 7, builder, CLIENT, timeoutMillis);
        short error = KafkaClientsCompat.topLevelError(response, group);
        if (error != 0) return new long[] {error, -1};
        var data = KafkaClientsCompat.partition(response, group, new TopicPartition(topic, 0))
                .orElseThrow(() -> new IllegalStateException("OffsetFetch response names no partition zero"));
        return new long[] {data.error(), data.offset()};
    }

    private static byte[] toBytes(ByteBuffer buffer) {
        var copy = new byte[buffer.remaining()];
        buffer.duplicate().get(copy);
        return copy;
    }
}
