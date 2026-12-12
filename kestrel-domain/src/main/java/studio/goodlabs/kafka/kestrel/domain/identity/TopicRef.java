// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.identity;

import java.util.Objects;

/**
 * The topic a data-addressing action addresses: the plan's primary topic or one named topic of the cluster. It is the one typed form of
 * "which topic" for every action that can address more than one (#525, S17; algebra F4), so no action carries its own spelling of it and
 * no experiment needs a type of its own for a second topic.
 *
 * <p>The primary topic has one spelling, {@link #primary()}: a {@link Named} reference to the primary topic's own name is refused when the
 * plan is checked against its cluster, so a definition says one way what it addresses. A named topic must be declared by the cluster;
 * naming a topic never creates it. On the wire the reference is the topic name with the empty string for the primary topic, which is
 * what every action that already carried a topic (for example {@code ProduceAttempt}) did before.
 */
public sealed interface TopicRef {
    /** The plan's primary topic (the topic of the workload). */
    record Primary() implements TopicRef {}

    /** One topic of the cluster, by name. */
    record Named(String name) implements TopicRef {
        public Named {
            Objects.requireNonNull(name, "topic name");
            if (name.isBlank()) throw new IllegalArgumentException("blank topic name: the primary topic is TopicRef.primary()");
        }
    }

    static TopicRef primary() { return new Primary(); }

    static TopicRef named(String name) { return new Named(name); }

    /** The reference of the wire form: empty is the primary topic. */
    static TopicRef fromWire(String topic) { return Objects.requireNonNull(topic, "topic").isEmpty() ? primary() : named(topic); }

    default boolean isPrimary() { return this instanceof Primary; }

    /** The name of a named reference. A primary reference has none: resolve it against the plan. */
    default String name() {
        if (this instanceof Named named) return named.name();
        throw new IllegalStateException("the primary topic has no name of its own; resolve it against the plan");
    }

    /** The topic this reference addresses in a plan whose primary topic is given. */
    default String resolve(String primaryTopic) { return this instanceof Named named ? named.name() : primaryTopic; }

    /** The wire form: the topic name, empty for the primary topic. */
    default String wire() { return this instanceof Named named ? named.name() : ""; }
}
