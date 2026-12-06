// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.state;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;

/** The state a {@link StateAnswer.Present} carries; one value type per {@link StateQuery} kind. */
public sealed interface StateValue {

    /** Whether this value is the answer to {@code query}'s kind. */
    boolean answers(StateQuery query);

    /** The committed offset of each partition the group has one for; a partition without a commit is absent. */
    record CommittedOffsetsValue(Map<TopicPartition, Long> offsets) implements StateValue {
        public CommittedOffsetsValue {
            offsets = Map.copyOf(offsets);
        }

        @Override
        public boolean answers(StateQuery query) {
            return query instanceof StateQuery.CommittedOffsets;
        }
    }

    /** Where a partition's log starts and ends. {@code lastStableOffset} is absent when the backend does not report one. */
    record PartitionOffset(long logStart, long highWatermark, OptionalLong lastStableOffset) {
        public PartitionOffset {
            Objects.requireNonNull(lastStableOffset, "lastStableOffset");
            if (logStart < 0 || highWatermark < logStart) {
                throw new IllegalArgumentException(
                        "offsets are not a log: start " + logStart + ", high watermark " + highWatermark);
            }
        }
    }

    record PartitionOffsetsValue(Map<TopicPartition, PartitionOffset> offsets) implements StateValue {
        public PartitionOffsetsValue {
            offsets = Map.copyOf(offsets);
        }

        @Override
        public boolean answers(StateQuery query) {
            return query instanceof StateQuery.PartitionOffsets;
        }
    }

    /** One record of a log read. {@code key} and {@code value} are null when the record has none (not the empty array). */
    record LogRecord(long offset, byte[] key, byte[] value) {
        public LogRecord {
            if (offset < 0) {
                throw new IllegalArgumentException("offset must be non-negative: " + offset);
            }
            key = key == null ? null : key.clone();
            value = value == null ? null : value.clone();
        }

        @Override
        public byte[] key() {
            return key == null ? null : key.clone();
        }

        @Override
        public byte[] value() {
            return value == null ? null : value.clone();
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof LogRecord that
                    && offset == that.offset
                    && Arrays.equals(key, that.key)
                    && Arrays.equals(value, that.value);
        }

        @Override
        public int hashCode() {
            return 31 * (31 * Long.hashCode(offset) + Arrays.hashCode(key)) + Arrays.hashCode(value);
        }

        @Override
        public String toString() {
            return "LogRecord[offset=" + offset + ", key=" + (key == null ? "null" : key.length + " bytes")
                    + ", value=" + (value == null ? "null" : value.length + " bytes") + "]";
        }
    }

    /**
     * The records read from the log start: {@code logStart} is where the log begins, {@code end} is the offset
     * one past the last record the read was entitled to see (the high watermark, or the last stable offset under
     * read-committed), and {@code complete} says the records cover everything the isolation shows between them.
     * A read that stopped at its bound is {@code complete == false}, and no negative claim (a record is missing)
     * may be drawn from it. Records of aborted transactions and control records are not returned under
     * read-committed, so their offsets leave gaps in {@code records}.
     */
    record LogValue(long logStart, long end, List<LogRecord> records, boolean complete) implements StateValue {
        public LogValue {
            records = List.copyOf(records);
            if (logStart < 0 || end < logStart) {
                throw new IllegalArgumentException("not a log: start " + logStart + ", end " + end);
            }
        }

        @Override
        public boolean answers(StateQuery query) {
            return query instanceof StateQuery.LogRead;
        }
    }

    /**
     * The leader of one partition. {@code leaderEpoch} is how many times the partition changed leader, reported only by a
     * backend that advertises {@code state.field.topology.leader-epoch}; absent means not reported, never zero.
     */
    record PartitionLeader(int partition, int leader, java.util.OptionalInt leaderEpoch) {
        public PartitionLeader {
            Objects.requireNonNull(leaderEpoch, "leaderEpoch");
            if (partition < 0) {
                throw new IllegalArgumentException("partition must not be negative: " + partition);
            }
        }
    }

    /**
     * One topic of a topology. {@code exists} is false for a topic the backend does not have, and then there is no id,
     * no replication factor and no partition; it is not a topic with no partitions. {@code topicId} is the backend's
     * identity of this incarnation of the topic, so a topic deleted and created again has another.
     */
    record TopicTopology(String topic, boolean exists, String topicId, int replicationFactor, List<PartitionLeader> partitions) {
        public TopicTopology {
            Objects.requireNonNull(topic, "topic");
            Objects.requireNonNull(topicId, "topicId");
            partitions = List.copyOf(partitions);
            if (!exists && (!topicId.isEmpty() || replicationFactor != 0 || !partitions.isEmpty())) {
                throw new IllegalArgumentException("a topic that does not exist has no id, replication factor or partitions");
            }
            if (exists && (topicId.isEmpty() || partitions.isEmpty())) {
                throw new IllegalArgumentException("a topic that exists has an id and partitions");
            }
        }
    }

    /** The broker that coordinates a group. */
    record GroupCoordinator(String group, int coordinator) {
        public GroupCoordinator {
            Objects.requireNonNull(group, "group");
        }
    }

    /** A transaction coordinator, in its own namespace even when its key equals a group id. */
    record TransactionCoordinator(String transactionalId, int coordinator) {
        public TransactionCoordinator {
            Objects.requireNonNull(transactionalId);
            if (transactionalId.isBlank() || coordinator < -1) throw new IllegalArgumentException("invalid transaction coordinator");
        }
    }

    /** Independently resolved share partition placement for the current incarnation. */
    record ShareCoordinator(studio.goodlabs.kafka.kestrel.domain.kafka.ShareCoordinatorKey key,String topicId,int coordinator) {
        public ShareCoordinator {Objects.requireNonNull(key);if(!studio.goodlabs.kafka.kestrel.domain.kafka.ShareCoordinatorKey.validId(topicId)||coordinator<0)throw new IllegalArgumentException("invalid share coordinator witness");}
    }
    /** Independent topic, group, transaction and share topology witnesses for the requested identities. */
    record TopologyValue(List<Integer> brokers, List<TopicTopology> topics, List<GroupCoordinator> coordinators,
                         List<TransactionCoordinator> transactionCoordinators,List<ShareCoordinator> shareCoordinators)
            implements StateValue {
        public TopologyValue(List<Integer> brokers,List<TopicTopology> topics,List<GroupCoordinator> coordinators,List<TransactionCoordinator> transactionCoordinators){this(brokers,topics,coordinators,transactionCoordinators,List.of());}
        public TopologyValue(List<Integer> brokers, List<TopicTopology> topics, List<GroupCoordinator> coordinators) {
            this(brokers,topics,coordinators,List.of());
        }
        public TopologyValue {
            brokers = List.copyOf(brokers);
            topics = List.copyOf(topics);
            coordinators = List.copyOf(coordinators);
            transactionCoordinators = List.copyOf(transactionCoordinators);
            shareCoordinators = List.copyOf(shareCoordinators);
            if(shareCoordinators.stream().map(ShareCoordinator::key).distinct().count()!=shareCoordinators.size()||!brokers.containsAll(shareCoordinators.stream().map(ShareCoordinator::coordinator).toList()))throw new IllegalArgumentException("invalid or duplicate share coordinator");
            if (transactionCoordinators.stream().map(TransactionCoordinator::transactionalId).distinct().count()!=transactionCoordinators.size())
                throw new IllegalArgumentException("duplicate transaction coordinator identity");
        }

        @Override
        public boolean answers(StateQuery query) {
            return query instanceof StateQuery.Topology asked
                    && asked.topics().equals(topics.stream().map(TopicTopology::topic).collect(java.util.stream.Collectors.toSet()))
                    && asked.groups().equals(coordinators.stream().map(GroupCoordinator::group).collect(java.util.stream.Collectors.toSet()))
                    && asked.transactionalIds().equals(transactionCoordinators.stream().map(TransactionCoordinator::transactionalId).collect(java.util.stream.Collectors.toSet()))
                    && asked.shareKeys().equals(shareCoordinators.stream().map(ShareCoordinator::key).collect(java.util.stream.Collectors.toSet()));
        }
    }

    /** The accounting of one broker's connections (see {@link StateQuery.ConnectionStats}). */
    record ConnectionCounts(long accepted, long rejected, long open, OptionalLong tlsHandshakesCompleted, OptionalLong tlsHandshakesFailed) {
        public ConnectionCounts {
            if (accepted < 0 || rejected < 0 || open < 0 || open > accepted) {
                throw new IllegalArgumentException("connection counts are not an accounting: accepted " + accepted
                        + ", rejected " + rejected + ", open " + open);
            }
            if (tlsHandshakesCompleted.orElse(0) < 0 || tlsHandshakesFailed.orElse(0) < 0
                    || tlsHandshakesCompleted.orElse(0) + tlsHandshakesFailed.orElse(0) > accepted) {
                throw new IllegalArgumentException("TLS handshakes are counted once per admitted connection: completed "
                        + tlsHandshakesCompleted + ", failed " + tlsHandshakesFailed + ", accepted " + accepted);
            }
        }

        /** Counts of a backend that does not report TLS handshakes: absent is not reported, never zero. */
        public ConnectionCounts(long accepted, long rejected, long open) {
            this(accepted, rejected, open, OptionalLong.empty(), OptionalLong.empty());
        }
    }

    /** The accounting of each broker asked for, by broker id. */
    record ConnectionStatsValue(Map<Integer, ConnectionCounts> brokers) implements StateValue {
        public ConnectionStatsValue {
            brokers = Map.copyOf(brokers);
        }

        @Override
        public boolean answers(StateQuery query) {
            return query instanceof StateQuery.ConnectionStats asked
                    && (asked.brokers().isEmpty() || asked.brokers().equals(brokers.keySet()));
        }
    }

    /**
     * A transactional id as the backend holds it. {@code exists} is false for an id the cluster has no producer for, and
     * then nothing else is set; it is not a producer with no transaction. {@code state} is the backend's own name for the
     * state of the transaction (for example {@code Ongoing}, or {@code Empty} when none is open). {@code startMs} is when
     * the open transaction began, in epoch milliseconds, and is absent when none is open: never zero, never negative.
     * {@code partitions} are the partitions the open transaction has added, in topic and partition order.
     */
    record TransactionStateValue(
            String transactionalId,
            boolean exists,
            String state,
            long producerId,
            int producerEpoch,
            int timeoutMs,
            OptionalLong startMs,
            List<TopicPartition> partitions)
            implements StateValue {
        public TransactionStateValue {
            Objects.requireNonNull(transactionalId, "transactionalId");
            Objects.requireNonNull(state, "state");
            Objects.requireNonNull(startMs, "startMs");
            partitions = List.copyOf(partitions);
            if (!exists && (!state.isEmpty() || producerId != 0 || producerEpoch != 0 || timeoutMs != 0 || startMs.isPresent() || !partitions.isEmpty())) {
                throw new IllegalArgumentException("an id the cluster has no producer for has no state, producer, timeout or partitions");
            }
            if (exists && state.isEmpty()) {
                throw new IllegalArgumentException("a transactional id that exists has a state");
            }
            if (startMs.isPresent() && startMs.getAsLong() <= 0) {
                throw new IllegalArgumentException("a transaction start is a positive epoch time, or absent: " + startMs.getAsLong());
            }
        }

        @Override
        public boolean answers(StateQuery query) {
            return query instanceof StateQuery.TransactionState asked && asked.transactionalId().equals(transactionalId);
        }
    }

    /**
     * One member of a group: the id the broker gave it, its static instance id if it has one, and the partitions
     * it is assigned, by topic. The assignment is what the broker holds, which is not necessarily what the member
     * has yet acted on.
     */
    record GroupMemberState(String memberId, java.util.Optional<String> instanceId, Map<String, java.util.Set<Integer>> assignment) {
        public GroupMemberState {
            Objects.requireNonNull(memberId, "memberId");
            Objects.requireNonNull(instanceId, "instanceId");
            Map<String, java.util.Set<Integer>> copy = new java.util.TreeMap<>();
            assignment.forEach((topic, partitions) -> copy.put(topic, java.util.Set.copyOf(partitions)));
            assignment = java.util.Collections.unmodifiableMap(copy);
        }
    }

    /**
     * A group as the backend holds it. {@code exists} is false for a group the backend has never heard of, and
     * then there is no state, no epoch and no member; it is not an empty group. {@code epoch} is the generation of
     * a classic group or the group epoch of a Consumer-protocol group, and means nothing without the protocol the
     * group uses. {@code protocol} says which ({@code classic} or {@code consumer}) when the backend advertises
     * {@code state.field.group-state.protocol} and has seen a member of the group join; absent means not known, never
     * a default.
     */
    record GroupStateValue(
            String group, boolean exists, String state, long epoch, List<GroupMemberState> members, java.util.Optional<String> protocol)
            implements StateValue {
        public GroupStateValue {
            Objects.requireNonNull(group, "group");
            Objects.requireNonNull(state, "state");
            members = List.copyOf(members);
            if (!exists && (!state.isEmpty() || epoch != 0 || !members.isEmpty())) {
                throw new IllegalArgumentException("a group that does not exist has no state, epoch or members");
            }
            if (exists && state.isEmpty()) {
                throw new IllegalArgumentException("a group that exists has a state");
            }
            Objects.requireNonNull(protocol, "protocol");
            if (protocol.isPresent() && (!exists || !(protocol.get().equals("classic") || protocol.get().equals("consumer")))) {
                throw new IllegalArgumentException("a group's protocol is classic or consumer, and only a group that exists has one");
            }
        }

        /** A group whose protocol the backend does not report. */
        public GroupStateValue(String group, boolean exists, String state, long epoch, List<GroupMemberState> members) {
            this(group, exists, state, epoch, members, java.util.Optional.empty());
        }

        @Override
        public boolean answers(StateQuery query) {
            return query instanceof StateQuery.GroupState asked && asked.group().equals(group);
        }
    }
}
