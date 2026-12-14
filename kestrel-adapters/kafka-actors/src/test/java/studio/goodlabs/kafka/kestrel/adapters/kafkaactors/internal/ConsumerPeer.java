// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.message.FetchRequestData;
import org.apache.kafka.common.message.FetchResponseData;
import org.apache.kafka.common.message.FindCoordinatorRequestData;
import org.apache.kafka.common.message.FindCoordinatorResponseData;
import org.apache.kafka.common.message.HeartbeatResponseData;
import org.apache.kafka.common.message.JoinGroupRequestData;
import org.apache.kafka.common.message.JoinGroupResponseData;
import org.apache.kafka.common.message.LeaveGroupRequestData;
import org.apache.kafka.common.message.LeaveGroupResponseData;
import org.apache.kafka.common.message.ListOffsetsRequestData;
import org.apache.kafka.common.message.ListOffsetsResponseData;
import org.apache.kafka.common.message.OffsetCommitRequestData;
import org.apache.kafka.common.message.OffsetCommitResponseData;
import org.apache.kafka.common.message.OffsetFetchRequestData;
import org.apache.kafka.common.message.OffsetFetchResponseData;
import org.apache.kafka.common.message.SyncGroupRequestData;
import org.apache.kafka.common.message.SyncGroupResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.record.MemoryRecords;
import org.apache.kafka.common.record.SimpleRecord;

/**
 * What a Kafka broker does for a native consumer, as far as a source-verification test needs it, installed on a {@link FakeBroker}:
 * a partition log it serves Fetch and ListOffsets from, one coordinator that admits a single group member (JoinGroup, SyncGroup,
 * Heartbeat, LeaveGroup) and stores the offsets committed to it. It decides nothing about the executor: the consumer client under test
 * asks, and what it asked is recorded by the broker for the test to assert.
 */
final class ConsumerPeer {
    record Entry(String key, String value) {}
    /** One offset commit as the client sent it. */
    record Commit(String group, int partition, long offset) {}

    private final FakeBroker broker;
    private final String topic;
    private final Map<Integer, List<Entry>> log = new ConcurrentHashMap<>();
    private final Map<String, Long> stored = new ConcurrentHashMap<>();
    private final List<Commit> commits = Collections.synchronizedList(new ArrayList<>());
    private final AtomicInteger generation = new AtomicInteger();
    private final AtomicBoolean rebalanceNext = new AtomicBoolean();
    private volatile Errors fetchError = Errors.NONE;
    private volatile Errors commitError = Errors.NONE;
    private volatile boolean assignNothing;
    private final AtomicInteger unstableFetches = new AtomicInteger();
    private final Map<String, Errors> groupFetchErrors = new ConcurrentHashMap<>();

    ConsumerPeer(FakeBroker broker, String topic) {
        this.broker = broker;
        this.topic = topic;
        int port = Integer.parseInt(broker.address().substring(broker.address().indexOf(':') + 1));
        broker.on(ApiKeys.FIND_COORDINATOR, received -> {
            var request = (FindCoordinatorRequestData) received.body();
            var data = new FindCoordinatorResponseData();
            if (received.version() >= 4) {
                for (var key : request.coordinatorKeys())
                    data.coordinators().add(new FindCoordinatorResponseData.Coordinator().setKey(key).setNodeId(0).setHost("127.0.0.1").setPort(port));
            } else {
                data.setNodeId(0).setHost("127.0.0.1").setPort(port);
            }
            return data;
        });
        broker.on(ApiKeys.LIST_OFFSETS, this::listOffsets);
        broker.on(ApiKeys.FETCH, this::fetch);
        broker.on(ApiKeys.JOIN_GROUP, this::join);
        broker.on(ApiKeys.SYNC_GROUP, this::sync);
        broker.on(ApiKeys.HEARTBEAT, received -> new HeartbeatResponseData()
                .setErrorCode(rebalanceNext.compareAndSet(true, false) ? Errors.REBALANCE_IN_PROGRESS.code() : Errors.NONE.code()));
        broker.on(ApiKeys.OFFSET_FETCH, this::offsetFetch);
        broker.on(ApiKeys.OFFSET_COMMIT, this::offsetCommit);
        broker.on(ApiKeys.LEAVE_GROUP, received -> {
            var request = (LeaveGroupRequestData) received.body();
            var data = new LeaveGroupResponseData();
            for (var member : request.members())
                data.members().add(new LeaveGroupResponseData.MemberResponse().setMemberId(member.memberId()).setGroupInstanceId(member.groupInstanceId()));
            return data;
        });
    }

    /** Appends records (keyed {@code k-<value>}) to a partition's log; their offsets are their positions. */
    ConsumerPeer append(int partition, String... values) {
        var entries = log.computeIfAbsent(partition, p -> Collections.synchronizedList(new ArrayList<>()));
        for (var value : values) entries.add(new Entry("k-" + value, value));
        return this;
    }

    /** Makes the next Heartbeat answer that the group is rebalancing, as a coordinator does when membership changes. */
    void rebalanceOnNextHeartbeat() { rebalanceNext.set(true); }

    /** Makes every Fetch answer with this error (and no records). */
    void failFetchesWith(Errors error) { fetchError = error; }

    /** The coordinator answers every SyncGroup with an empty assignment: the member is in the group and owns nothing. */
    void assignNothing() { assignNothing = true; }

    /** An offset the group already holds for a partition, as an earlier commit would have left it. */
    ConsumerPeer committed(String group, int partition, long offset) { stored.put(group + "/" + partition, offset); return this; }

    /** Makes every OffsetCommit answer with this error. */
    void refuseCommitsWith(Errors error) { commitError = error; }

    /** The next {@code count} RequireStable OffsetFetch requests answer that the partition has a pending transactional commit (UNSTABLE_OFFSET_COMMIT). */
    void unstableOffsetsFor(int count) { unstableFetches.set(count); }

    /** Every OffsetFetch that names this group answers the group-level error, as a coordinator that refuses one group of a batch does. */
    void failFetchesOfGroup(String group, Errors error) { groupFetchErrors.put(group, error); }

    List<Commit> commits() { synchronized (commits) { return List.copyOf(commits); } }

    private int size(int partition) { var entries = log.get(partition); return entries == null ? 0 : entries.size(); }

    private ListOffsetsResponseData listOffsets(FakeBroker.Received received) {
        var data = new ListOffsetsResponseData();
        for (var t : ((ListOffsetsRequestData) received.body()).topics()) {
            var answer = new ListOffsetsResponseData.ListOffsetsTopicResponse().setName(t.name());
            for (var p : t.partitions())
                answer.partitions().add(new ListOffsetsResponseData.ListOffsetsPartitionResponse().setPartitionIndex(p.partitionIndex())
                        .setErrorCode(Errors.NONE.code()).setTimestamp(-1).setOffset(p.timestamp() == -2 ? 0 : size(p.partitionIndex())).setLeaderEpoch(0));
            data.topics().add(answer);
        }
        return data;
    }

    private FetchResponseData fetch(FakeBroker.Received received) {
        var data = new FetchResponseData();
        boolean empty = true;
        for (var t : ((FetchRequestData) received.body()).topics()) {
            var answer = new FetchResponseData.FetchableTopicResponse().setTopic(topic).setTopicId(broker.topicId());
            for (var p : t.partitions()) {
                var partition = new FetchResponseData.PartitionData().setPartitionIndex(p.partition()).setErrorCode(fetchError.code())
                        .setHighWatermark(size(p.partition())).setLastStableOffset(size(p.partition())).setLogStartOffset(0).setRecords(MemoryRecords.EMPTY);
                if (fetchError == Errors.NONE && p.fetchOffset() < size(p.partition())) {
                    var entries = log.get(p.partition());
                    var simple = new ArrayList<SimpleRecord>();
                    synchronized (entries) {
                        for (int offset = (int) p.fetchOffset(); offset < entries.size(); offset++)
                            simple.add(new SimpleRecord(offset, entries.get(offset).key().getBytes(java.nio.charset.StandardCharsets.UTF_8),
                                    entries.get(offset).value().getBytes(java.nio.charset.StandardCharsets.UTF_8)));
                    }
                    partition.setRecords(MemoryRecords.withRecords(p.fetchOffset(), Compression.NONE, simple.toArray(new SimpleRecord[0])));
                    empty = false;
                }
                answer.partitions().add(partition);
            }
            data.responses().add(answer);
        }
        // A broker holds a Fetch with nothing to return for its max wait; this stands in for that so an idle consumer does not spin the peer.
        if (empty) {
            try { Thread.sleep(25); } catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
        }
        return data;
    }

    private JoinGroupResponseData join(FakeBroker.Received received) {
        var request = (JoinGroupRequestData) received.body();
        if (request.memberId().isEmpty() && received.version() >= 4)
            return new JoinGroupResponseData().setErrorCode(Errors.MEMBER_ID_REQUIRED.code()).setMemberId("member-1");
        var protocol = request.protocols().iterator().next();
        var response = new JoinGroupResponseData().setGenerationId(generation.incrementAndGet()).setProtocolType(request.protocolType())
                .setProtocolName(protocol.name()).setLeader(request.memberId()).setMemberId(request.memberId());
        response.members().add(new JoinGroupResponseData.JoinGroupResponseMember().setMemberId(request.memberId()).setMetadata(protocol.metadata()));
        return response;
    }

    private SyncGroupResponseData sync(FakeBroker.Received received) {
        var request = (SyncGroupRequestData) received.body();
        var mine = request.assignments().stream().filter(a -> a.memberId().equals(request.memberId())).findFirst();
        byte[] assignment = assignNothing ? emptyAssignment() : mine.map(SyncGroupRequestData.SyncGroupRequestAssignment::assignment).orElse(new byte[0]);
        return new SyncGroupResponseData().setProtocolType(request.protocolType()).setProtocolName(request.protocolName()).setAssignment(assignment);
    }

    private static byte[] emptyAssignment() {
        var buffer = org.apache.kafka.clients.consumer.internals.ConsumerProtocol.serializeAssignment(
                new org.apache.kafka.clients.consumer.ConsumerPartitionAssignor.Assignment(List.of()));
        var bytes = new byte[buffer.remaining()];
        buffer.get(bytes);
        return bytes;
    }

    private OffsetFetchResponseData offsetFetch(FakeBroker.Received received) {
        var request = (OffsetFetchRequestData) received.body();
        var data = new OffsetFetchResponseData();
        if (received.version() < 8) {
            // The single-group form: the request names one group and the response lists topics directly.
            var error = request.requireStable() && unstableFetches.getAndUpdate(n -> Math.max(0, n - 1)) > 0 ? Errors.UNSTABLE_OFFSET_COMMIT : Errors.NONE;
            for (var t : request.topics()) {
                var topicAnswer = new OffsetFetchResponseData.OffsetFetchResponseTopic().setName(t.name());
                for (int partition : t.partitionIndexes())
                    topicAnswer.partitions().add(new OffsetFetchResponseData.OffsetFetchResponsePartition().setPartitionIndex(partition)
                            .setCommittedOffset(error == Errors.NONE ? stored.getOrDefault(request.groupId() + "/" + partition, -1L) : -1L)
                            .setCommittedLeaderEpoch(-1).setMetadata("").setErrorCode(error.code()));
                data.topics().add(topicAnswer);
            }
            return data;
        }
        for (var group : request.groups()) {
            var answer = new OffsetFetchResponseData.OffsetFetchResponseGroup().setGroupId(group.groupId());
            var refused = groupFetchErrors.get(group.groupId());
            if (refused != null) { answer.setErrorCode(refused.code()); data.groups().add(answer); continue; }
            for (var t : group.topics()) {
                var topicAnswer = new OffsetFetchResponseData.OffsetFetchResponseTopics().setName(t.name());
                for (int partition : t.partitionIndexes())
                    topicAnswer.partitions().add(new OffsetFetchResponseData.OffsetFetchResponsePartitions().setPartitionIndex(partition)
                            .setCommittedOffset(stored.getOrDefault(group.groupId() + "/" + partition, -1L)).setCommittedLeaderEpoch(-1).setMetadata(""));
                answer.topics().add(topicAnswer);
            }
            data.groups().add(answer);
        }
        return data;
    }

    private OffsetCommitResponseData offsetCommit(FakeBroker.Received received) {
        var request = (OffsetCommitRequestData) received.body();
        var data = new OffsetCommitResponseData();
        for (var t : request.topics()) {
            var answer = new OffsetCommitResponseData.OffsetCommitResponseTopic().setName(t.name());
            for (var p : t.partitions()) {
                if (commitError == Errors.NONE) stored.put(request.groupId() + "/" + p.partitionIndex(), p.committedOffset());
                commits.add(new Commit(request.groupId(), p.partitionIndex(), p.committedOffset()));
                answer.partitions().add(new OffsetCommitResponseData.OffsetCommitResponsePartition().setPartitionIndex(p.partitionIndex()).setErrorCode(commitError.code()));
            }
            data.topics().add(answer);
        }
        return data;
    }
}
