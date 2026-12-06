// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.state;

import java.util.Objects;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;

/**
 * A typed question about broker state (#62). Every query is one witness kind, advertised behind its own
 * capability (ADR-0004), so a backend cannot answer a kind before its contract exists. The vocabulary is
 * conservative: it names only what a witness has been shown to read, and it grows one kind at a time.
 */
public sealed interface StateQuery {

    /** The stable name of this witness kind, used in capability ids and on the wire. */
    String kind();

    /** The capability a backend must advertise to answer this kind of query. */
    default CapabilityId capability() {
        return capabilityOf(kind());
    }

    /** The capability for a witness kind, by its {@link #kind() name}. */
    static CapabilityId capabilityOf(String kind) {
        return new CapabilityId("state.read." + kind);
    }

    /**
     * The offsets a consumer group has committed. An empty {@code partitions} asks for every partition the
     * group has a commit for; otherwise only those, and a partition without a commit is absent from the answer.
     */
    record CommittedOffsets(String group, Set<TopicPartition> partitions) implements StateQuery {
        public CommittedOffsets {
            Objects.requireNonNull(group, "group");
            if (group.isBlank()) {
                throw new IllegalArgumentException("group must not be blank");
            }
            partitions = Set.copyOf(partitions);
        }

        public static CommittedOffsets allOf(String group) {
            return new CommittedOffsets(group, Set.of());
        }

        @Override
        public String kind() {
            return "committed-offsets";
        }
    }

    /** The log start offset, high watermark and last stable offset of each partition. */
    record PartitionOffsets(Set<TopicPartition> partitions) implements StateQuery {
        public PartitionOffsets {
            partitions = Set.copyOf(partitions);
            if (partitions.isEmpty()) {
                throw new IllegalArgumentException("a partition offsets query names at least one partition");
            }
        }

        @Override
        public String kind() {
            return "partition-offsets";
        }
    }

    /**
     * The records of one partition from its log start, at most {@code maxRecords}, as a consumer with this
     * isolation would see them. The answer says whether it reached the end, so a bounded read never
     * passes for a complete one.
     */
    record LogRead(TopicPartition partition, int maxRecords, ReadIsolation isolation) implements StateQuery {
        public LogRead {
            Objects.requireNonNull(partition, "partition");
            Objects.requireNonNull(isolation, "isolation");
            if (maxRecords < 1) {
                throw new IllegalArgumentException("maxRecords must be positive: " + maxRecords);
            }
        }

        @Override
        public String kind() {
            return "log";
        }
    }

    /**
     * The topology the backend holds (D1-11): the brokers there are, and for each named topic its identity and the
     * leader of each partition, and for each named group the broker that coordinates it. What is asked for is named,
     * because a backend cannot be asked to list everything it has ever seen; a topic that does not exist is a
     * different answer from one with partitions.
     */
    record Topology(Set<String> topics, Set<String> groups, Set<String> transactionalIds, Set<studio.goodlabs.kafka.kestrel.domain.kafka.ShareCoordinatorKey> shareKeys) implements StateQuery {
        public Topology(Set<String> topics, Set<String> groups, Set<String> transactionalIds) { this(topics,groups,transactionalIds,Set.of()); }
        public Topology(Set<String> topics, Set<String> groups) { this(topics,groups,Set.of()); }
        public Topology {
            topics = Set.copyOf(topics);
            groups = Set.copyOf(groups);
            transactionalIds = Set.copyOf(transactionalIds);
            shareKeys = Set.copyOf(shareKeys);
            if(shareKeys.size()>64)throw new IllegalArgumentException("too many share coordinator keys");
            if (topics.isEmpty() && groups.isEmpty() && transactionalIds.isEmpty() && shareKeys.isEmpty()) {
                throw new IllegalArgumentException("a topology query names at least one topic, group or transactional id");
            }
            if (topics.stream().anyMatch(String::isBlank) || groups.stream().anyMatch(String::isBlank) || transactionalIds.stream().anyMatch(String::isBlank)) {
                throw new IllegalArgumentException("topology identities are not blank");
            }
        }

        public static Topology ofTopics(String... topics) {
            return new Topology(Set.of(topics), Set.of());
        }

        @Override
        public String kind() {
            return "topology";
        }
    }

    /**
     * The connection accounting of brokers: how many connections each admitted into normal handling over the life of the
     * session ({@code accepted}), how many its availability gate refused ({@code rejected}) and how many admitted ones
     * are still live ({@code open}). An empty {@code brokers} asks for every broker the cluster has. The counters are
     * cumulative and restoring a broker never resets them; a connection the gate refused is never also counted as
     * accepted.
     */
    record ConnectionStats(Set<Integer> brokers) implements StateQuery {
        public ConnectionStats {
            brokers = Set.copyOf(brokers);
            if (brokers.stream().anyMatch(b -> b < 0)) {
                throw new IllegalArgumentException("a broker id is not negative");
            }
        }

        public static ConnectionStats allBrokers() {
            return new ConnectionStats(Set.of());
        }

        @Override
        public String kind() {
            return "connection-stats";
        }
    }

    /**
     * The state of one transactional id as the backend holds it: whether the cluster has a producer for it, the state of
     * its transaction (open or not), the producer and its epoch, the timeout it asked for, when the open transaction began
     * and the partitions it has added. An id the cluster never saw is a different answer from an id with no transaction
     * open, so the answer says which.
     */
    record TransactionState(String transactionalId) implements StateQuery {
        public TransactionState {
            Objects.requireNonNull(transactionalId, "transactionalId");
            if (transactionalId.isBlank()) {
                throw new IllegalArgumentException("transactionalId must not be blank");
            }
        }

        @Override
        public String kind() {
            return "transaction-state";
        }
    }

    /**
     * The state of one consumer group as the backend holds it (D4-02, D4-16): its state, its generation (a classic
     * group) or epoch (a Consumer-protocol group), its members and what each is assigned. A group that does not
     * exist is a different answer from an empty one (a group with no members), so the answer says which.
     */
    record GroupState(String group) implements StateQuery {
        public GroupState {
            Objects.requireNonNull(group, "group");
            if (group.isBlank()) {
                throw new IllegalArgumentException("group must not be blank");
            }
        }

        @Override
        public String kind() {
            return "group-state";
        }
    }
}
