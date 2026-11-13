package studio.goodlabs.kafka.kestrel.domain.event;

import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * The errors a response reported, read from the response frame and never inferred (ADR-0006). Most
 * data-plane outcomes are reported per entity, not at the top level: a Produce or Fetch whose
 * top-level code is 0 can still report {@code NOT_LEADER_OR_FOLLOWER} for one partition, so a trace
 * that kept only the top level would show it as clean.
 *
 * <p>{@code topLevel} is present only where the API and version have a top-level code. A code of
 * {@code NONE} (0) is a carried value, not an absent one, and an absent {@code ResponseErrors} on the
 * event means the backend reported none, which is not a response whose codes are all 0.
 *
 * <p>{@code entitiesTruncated} is true when the backend cut {@code entities} to keep the event
 * within its size bound; the list is then a prefix, and {@link #completeEntities()} is empty.
 */
public record ResponseErrors(Optional<KafkaErrorCode> topLevel, List<EntityError> entities, boolean entitiesTruncated) {

    public ResponseErrors {
        Objects.requireNonNull(topLevel, "topLevel");
        entities = List.copyOf(entities);
    }

    /** The entities, only if the list is complete; empty means "cannot decide", never "none". */
    public Optional<List<EntityError>> completeEntities() {
        return entitiesTruncated ? Optional.empty() : Optional.of(entities);
    }

    /** The code the response reported for {@code partition}, if it reported one. */
    public Optional<KafkaErrorCode> errorFor(PartitionReference partition) {
        return entities.stream()
                .filter(e -> e.entity().equals(new Entity.Partition(partition)))
                .map(EntityError::error)
                .findFirst();
    }

    /** What an error code applies to. */
    public sealed interface Entity {
        /** A topic-partition. */
        record Partition(PartitionReference partition) implements Entity {
            public Partition {
                Objects.requireNonNull(partition, "partition");
            }
        }

        /** A whole topic. */
        record Topic(TopicReference topic) implements Entity {
            public Topic {
                Objects.requireNonNull(topic, "topic");
            }
        }

        /** A consumer group. */
        record Group(String groupId) implements Entity {
            public Group {
                Objects.requireNonNull(groupId, "groupId");
            }
        }

        /** The key a coordinator lookup was for (a group or a transactional id). */
        record CoordinatorKey(String key) implements Entity {
            public CoordinatorKey {
                Objects.requireNonNull(key, "key");
            }
        }
    }

    /** The outcome one entity of a batched response reported. */
    public record EntityError(Entity entity, KafkaErrorCode error) {
        public EntityError {
            Objects.requireNonNull(entity, "entity");
            Objects.requireNonNull(error, "error");
        }
    }
}
