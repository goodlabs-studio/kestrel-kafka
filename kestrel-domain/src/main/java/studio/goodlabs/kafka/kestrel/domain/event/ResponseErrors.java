// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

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

    /**
     * The code the response reported for {@code partition} outside any group, if it reported one. A
     * partition of an OffsetFetch response from version 8 is reported <em>under a group</em>, and the
     * same partition can have a different code for each group: ask {@link #errorFor(String,
     * PartitionReference)} for those. This never picks one group's code for another's.
     */
    public Optional<KafkaErrorCode> errorFor(PartitionReference partition) {
        return entities.stream()
                .filter(e -> e.group().isEmpty() && e.entity().equals(new Entity.Partition(partition)))
                .map(EntityError::error)
                .findFirst();
    }

    /** The code the response reported for {@code partition} under {@code group}, if it reported one. */
    public Optional<KafkaErrorCode> errorFor(String group, PartitionReference partition) {
        return entities.stream()
                .filter(e -> e.group().equals(Optional.of(group)) && e.entity().equals(new Entity.Partition(partition)))
                .map(EntityError::error)
                .findFirst();
    }

    /** Whether the response reported {@code partition} under some group, for which {@link #errorFor(PartitionReference)} cannot answer. */
    public boolean reportsUnderAGroup(PartitionReference partition) {
        return entities.stream()
                .anyMatch(e -> e.group().isPresent() && e.entity().equals(new Entity.Partition(partition)));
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

        /**
         * A configuration resource a DescribeConfigs response reported on, by the type the wire names it with (2 topic,
         * 4 broker, ...) and its name, so that two resources of the same name and different types stay two.
         */
        record ConfigResource(int resourceType, String name) implements Entity {
            public ConfigResource {
                Objects.requireNonNull(name, "name");
            }
        }

        /** The key a coordinator lookup was for (a group or a transactional id). */
        record CoordinatorKey(String key) implements Entity {
            public CoordinatorKey {
                Objects.requireNonNull(key, "key");
            }
        }
    }

    /**
     * The outcome one entity of a batched response reported. {@code group} is the group the entity
     * belongs to in an OffsetFetch response from version 8, and absent everywhere else.
     */
    public record EntityError(Entity entity, KafkaErrorCode error, Optional<String> group) {
        public EntityError {
            Objects.requireNonNull(entity, "entity");
            Objects.requireNonNull(error, "error");
            Objects.requireNonNull(group, "group");
        }

        /** An entity that belongs to no group. */
        public EntityError(Entity entity, KafkaErrorCode error) {
            this(entity, error, Optional.empty());
        }
    }
}
