// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerPartitionAssignor;
import org.apache.kafka.clients.consumer.internals.ConsumerProtocol;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.message.FindCoordinatorRequestData;
import org.apache.kafka.common.message.JoinGroupRequestData;
import org.apache.kafka.common.message.SyncGroupRequestData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.requests.FindCoordinatorRequest;
import org.apache.kafka.common.requests.FindCoordinatorResponse;
import org.apache.kafka.common.requests.JoinGroupRequest;
import org.apache.kafka.common.requests.JoinGroupResponse;
import org.apache.kafka.common.requests.OffsetFetchRequest;
import org.apache.kafka.common.requests.OffsetFetchResponse;
import org.apache.kafka.common.requests.SyncGroupRequest;
import org.apache.kafka.common.requests.SyncGroupResponse;

/**
 * A classic group member of the application that speaks the group protocol itself over its own connection (#525, S24c): it finds the group's coordinator and moves its connection
 * there, joins (the first phase, which names no member so the coordinator assigns one, or the whole join), syncs, and asks the coordinator for the offset it holds with the stable
 * requirement. The identity it holds is its own; it is told what to ask and never what the coordinator must answer.
 */
final class ClassicGroupWire implements AutoCloseable {
    private static final int SESSION_MILLIS = 30_000;
    private static final int MEMBER_ID_REQUIRED = 79;

    private final String group;
    private final String topic;
    private ProtocolWire wire;
    private String memberId = "";
    private int generation = -1;
    private boolean leader;

    ClassicGroupWire(String group, String topic, ProtocolWire bootstrap) {
        this.group = group;
        this.topic = topic;
        this.wire = bootstrap;
    }

    /** The connection this member holds: the one a transaction's TxnOffsetCommit is sent over, because it is the group coordinator's. */
    ProtocolWire connection() { return wire; }

    /** FindCoordinator for the group on the current connection; the connection then moves to the coordinator it named. */
    int discover(int timeoutMillis) throws IOException {
        var data = new FindCoordinatorRequestData().setKeyType(FindCoordinatorRequest.CoordinatorType.GROUP.id()).setKey(group);
        var response = wire.call(FindCoordinatorResponse.class, ApiKeys.FIND_COORDINATOR, (short) 3, new FindCoordinatorRequest.Builder(data), timeoutMillis);
        int error = response.data().errorCode();
        if (error != 0) return error;
        var next = ProtocolWire.open(response.data().host() + ":" + response.data().port(), timeoutMillis);
        wire.close();
        wire = next;
        return 0;
    }

    private JoinGroupResponse join(String id, int timeoutMillis) throws IOException {
        var metadata = ConsumerProtocol.serializeSubscription(new ConsumerPartitionAssignor.Subscription(List.of(topic)));
        var protocol = new JoinGroupRequestData.JoinGroupRequestProtocol().setName("range").setMetadata(bytes(metadata));
        var data = new JoinGroupRequestData().setGroupId(group).setSessionTimeoutMs(SESSION_MILLIS).setRebalanceTimeoutMs(SESSION_MILLIS).setMemberId(id).setProtocolType("consumer")
                .setProtocols(new JoinGroupRequestData.JoinGroupRequestProtocolCollection(List.of(protocol).iterator()));
        return wire.call(JoinGroupResponse.class, ApiKeys.JOIN_GROUP, (short) 5, new JoinGroupRequest.Builder(data), timeoutMillis);
    }

    /** JoinGroup. The first phase names no member, which is what makes the coordinator assign one (79); the whole join answers that once with the identity it was given. */
    int join(boolean firstPhaseOnly, int timeoutMillis) throws IOException {
        var first = join(firstPhaseOnly ? "" : memberId, timeoutMillis);
        if (first.data().errorCode() == MEMBER_ID_REQUIRED) {
            memberId = first.data().memberId();
            if (firstPhaseOnly) return MEMBER_ID_REQUIRED;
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

    /** SyncGroup of the generation joined; the leader assigns partition zero to itself. */
    int sync(int timeoutMillis) throws IOException {
        var data = new SyncGroupRequestData().setGroupId(group).setGenerationId(generation).setMemberId(memberId).setProtocolType("consumer").setProtocolName("range");
        if (leader) {
            var assignment = ConsumerProtocol.serializeAssignment(new ConsumerPartitionAssignor.Assignment(List.of(new TopicPartition(topic, 0))));
            data.setAssignments(List.of(new SyncGroupRequestData.SyncGroupRequestAssignment().setMemberId(memberId).setAssignment(bytes(assignment))));
        }
        return wire.call(SyncGroupResponse.class, ApiKeys.SYNC_GROUP, (short) 3, new SyncGroupRequest.Builder(data), timeoutMillis).data().errorCode();
    }

    /** OffsetFetch (v7) of partition zero with the stable requirement: {top-level error, partition error, offset or -1}. */
    long[] fetchStable(int timeoutMillis) throws IOException {
        var builder = new OffsetFetchRequest.Builder(group, true, List.of(new TopicPartition(topic, 0)), false);
        var response = wire.call(OffsetFetchResponse.class, ApiKeys.OFFSET_FETCH, (short) 7, builder, timeoutMillis);
        if (response.error().code() != 0) return new long[] {response.error().code(), 0, -1};
        var data = response.partitionDataMap(group).get(new TopicPartition(topic, 0));
        if (data == null) throw new IOException("the OffsetFetch response names no partition zero");
        return new long[] {0, data.error.code(), data.error.code() == 0 ? data.offset : -1};
    }

    private static byte[] bytes(ByteBuffer buffer) {
        var copy = new byte[buffer.remaining()];
        buffer.duplicate().get(copy);
        return copy;
    }

    @Override public void close() { wire.close(); }
}
