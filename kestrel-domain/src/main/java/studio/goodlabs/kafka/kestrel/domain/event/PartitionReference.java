// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.event;

import java.util.Objects;

/** A partition an observed request addressed, with its topic named by a {@link TopicReference}. */
public record PartitionReference(TopicReference topic, int partition) {

    public PartitionReference {
        Objects.requireNonNull(topic, "topic");
        if (partition < 0) {
            throw new IllegalArgumentException("partition must be non-negative: " + partition);
        }
    }
}
