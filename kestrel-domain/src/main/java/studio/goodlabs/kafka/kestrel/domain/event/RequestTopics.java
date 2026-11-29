// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.event;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;

/**
 * The topics a request named, read from the request and never inferred (ADR-0006, amendment of #56). Reported for
 * {@code Metadata} (the topics asked about, or all of them) and {@code ListOffsets} (each topic with each partition
 * asked about) and for no other API; the partitions a Produce, Fetch or OffsetCommit addressed are
 * {@link ScenarioEvent.RequestObserved#partitions()}.
 *
 * <p>Each target is a {@link TopicReference}: the name the request carried, or, for a request version that names
 * topics by id (Metadata from version 10), the name the backend resolved the id to from its own state, or the id
 * itself as {@link TopicReference.Unresolved} when it cannot. A topic carried by both name and id is reported by its
 * name. {@code partition} is present for a {@code ListOffsets} target and absent for a {@code Metadata} one (which
 * has no partitions); a ListOffsets topic that names no partition is one target with no partition.
 *
 * <p>{@code allTopics} is true when a Metadata request asked for every topic (a null topic list from version 1, an
 * empty one in version 0), in which case there are no targets; an empty list from version 1 asks for none, and is
 * {@code allTopics} false with no targets. {@code truncated} says the targets were cut to keep the event within its
 * bound; they are then a prefix and {@link #completeTargets()} is empty.
 */
public record RequestTopics(boolean allTopics, List<Target> targets, boolean truncated) {

    public RequestTopics {
        targets = List.copyOf(targets);
        if (allTopics && !targets.isEmpty()) {
            throw new IllegalArgumentException("a request for every topic names none of them");
        }
    }

    /** The targets, only if the list is complete; empty means "cannot decide", never "none". */
    public Optional<List<Target>> completeTargets() {
        return truncated ? Optional.empty() : Optional.of(targets);
    }

    /** One topic a request named, with the partition when the request names partitions. */
    public record Target(TopicReference topic, OptionalInt partition) {
        public Target {
            Objects.requireNonNull(topic, "topic");
            Objects.requireNonNull(partition, "partition");
            if (partition.isPresent() && partition.getAsInt() < 0) {
                throw new IllegalArgumentException("partition must be non-negative: " + partition.getAsInt());
            }
        }

        /** A target of a request that names topics only. */
        public static Target of(String topicName) {
            return new Target(new TopicReference.Resolved(topicName), OptionalInt.empty());
        }

        /** A target of a request that names a partition of the topic. */
        public static Target of(String topicName, int partition) {
            return new Target(new TopicReference.Resolved(topicName), OptionalInt.of(partition));
        }
    }
}
