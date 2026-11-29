// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.event;

import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;

/**
 * Which observed requests a query is about, by what each request carried (ADR-0006). Every
 * criterion is optional and criteria are and-ed. The answer is three-valued ({@link Decision}): a
 * request that does not carry the field a criterion needs, or carries a truncated part of it, is
 * {@code NOT_REPORTED} for that criterion, never a mismatch.
 */
public record RequestFilter(
        Optional<KafkaApiKey> api,
        Optional<PartitionReference> partition,
        OptionalLong producerId,
        Optional<String> groupId,
        Optional<String> memberId,
        Optional<String> instanceId,
        OptionalInt fetchSessionId,
        Optional<ConnectionId> connection) {

    public RequestFilter {
        Objects.requireNonNull(api, "api");
        Objects.requireNonNull(partition, "partition");
        Objects.requireNonNull(producerId, "producerId");
        Objects.requireNonNull(groupId, "groupId");
        Objects.requireNonNull(memberId, "memberId");
        Objects.requireNonNull(instanceId, "instanceId");
        Objects.requireNonNull(fetchSessionId, "fetchSessionId");
        Objects.requireNonNull(connection, "connection");
    }

    /** A filter without a connection criterion: the shape that predates connection identity. */
    public RequestFilter(
            Optional<KafkaApiKey> api,
            Optional<PartitionReference> partition,
            OptionalLong producerId,
            Optional<String> groupId,
            Optional<String> memberId,
            Optional<String> instanceId,
            OptionalInt fetchSessionId) {
        this(api, partition, producerId, groupId, memberId, instanceId, fetchSessionId, Optional.empty());
    }

    /** Every request. */
    public static RequestFilter any() {
        return new RequestFilter(
                Optional.empty(), Optional.empty(), OptionalLong.empty(), Optional.empty(), Optional.empty(),
                Optional.empty(), OptionalInt.empty(), Optional.empty());
    }

    public RequestFilter api(KafkaApiKey api) {
        return new RequestFilter(
                Optional.of(api), partition, producerId, groupId, memberId, instanceId, fetchSessionId, connection);
    }

    public RequestFilter partition(PartitionReference partition) {
        return new RequestFilter(
                api, Optional.of(partition), producerId, groupId, memberId, instanceId, fetchSessionId, connection);
    }

    public RequestFilter producerId(long producerId) {
        return new RequestFilter(
                api, partition, OptionalLong.of(producerId), groupId, memberId, instanceId, fetchSessionId, connection);
    }

    public RequestFilter groupId(String groupId) {
        return new RequestFilter(
                api, partition, producerId, Optional.of(groupId), memberId, instanceId, fetchSessionId, connection);
    }

    public RequestFilter memberId(String memberId) {
        return new RequestFilter(
                api, partition, producerId, groupId, Optional.of(memberId), instanceId, fetchSessionId, connection);
    }

    public RequestFilter instanceId(String instanceId) {
        return new RequestFilter(
                api, partition, producerId, groupId, memberId, Optional.of(instanceId), fetchSessionId, connection);
    }

    public RequestFilter fetchSessionId(int fetchSessionId) {
        return new RequestFilter(
                api, partition, producerId, groupId, memberId, instanceId, OptionalInt.of(fetchSessionId), connection);
    }

    /**
     * Only requests that arrived on {@code connection}. A request with no connection binding (an
     * unattributed one, or one from a backend that cannot say) is undecidable, never a mismatch.
     */
    public RequestFilter connection(ConnectionId connection) {
        return new RequestFilter(
                api, partition, producerId, groupId, memberId, instanceId, fetchSessionId, Optional.of(connection));
    }

    /** Whether {@code request} is one this filter selects. */
    public Decision evaluate(ScenarioEvent.RequestObserved request) {
        Decision result = Decision.MATCHES;
        if (api.isPresent()) {
            result = result.and(Decision.of(request.api().equals(api.get())));
        }
        if (partition.isPresent()) {
            boolean listed = request.partitions().contains(partition.get());
            result = result.and(listed ? Decision.MATCHES
                    : request.partitionsTruncated() ? Decision.NOT_REPORTED : Decision.DOES_NOT_MATCH);
        }
        if (producerId.isPresent()) {
            result = result.and(request.producer()
                    .map(p -> Decision.of(p.producerId() == producerId.getAsLong()))
                    .orElse(Decision.NOT_REPORTED));
        }
        if (groupId.isPresent()) {
            result = result.and(request.groupMember()
                    .map(g -> Decision.of(g.groupId().equals(groupId.get())))
                    .orElse(Decision.NOT_REPORTED));
        }
        if (memberId.isPresent()) {
            result = result.and(request.groupMember()
                    .flatMap(GroupMember::memberId)
                    .map(m -> Decision.of(m.equals(memberId.get())))
                    .orElse(Decision.NOT_REPORTED));
        }
        if (instanceId.isPresent()) {
            result = result.and(request.groupMember()
                    .flatMap(GroupMember::instanceId)
                    .map(i -> Decision.of(i.equals(instanceId.get())))
                    .orElse(Decision.NOT_REPORTED));
        }
        if (fetchSessionId.isPresent()) {
            result = result.and(request.fetchSession()
                    .map(s -> Decision.of(s.sessionId() == fetchSessionId.getAsInt()))
                    .orElse(Decision.NOT_REPORTED));
        }
        if (connection.isPresent()) {
            result = result.and(request.connection()
                    .map(c -> Decision.of(c.equals(connection.get())))
                    .orElse(Decision.NOT_REPORTED));
        }
        return result;
    }
}
