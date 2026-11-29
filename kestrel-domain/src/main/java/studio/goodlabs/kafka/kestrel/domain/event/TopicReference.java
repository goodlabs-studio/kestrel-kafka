// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.event;

import java.util.Objects;

/**
 * How an event names a topic. A request may address a topic ID the backend cannot resolve to a
 * name, so the reference says which it is: consumers can tell "the topic called {@code orders}"
 * from "a topic whose ID is unknown", and an ID is never formatted as if it were a name.
 */
public sealed interface TopicReference {

    /** A topic the backend resolved to its name. */
    record Resolved(String name) implements TopicReference {
        public Resolved {
            Objects.requireNonNull(name, "name");
            if (name.isBlank()) {
                throw new IllegalArgumentException("topic name must not be blank");
            }
        }
    }

    /** A topic ID the backend could not resolve to a name. {@code id} is the ID as the backend received it. */
    record Unresolved(String id) implements TopicReference {
        public Unresolved {
            Objects.requireNonNull(id, "id");
            if (id.isBlank()) {
                throw new IllegalArgumentException("topic id must not be blank");
            }
        }
    }
}
