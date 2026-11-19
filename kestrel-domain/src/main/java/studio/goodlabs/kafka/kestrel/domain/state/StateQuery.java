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
}
