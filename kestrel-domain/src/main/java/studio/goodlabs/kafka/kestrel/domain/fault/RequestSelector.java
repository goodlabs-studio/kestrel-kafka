// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.fault;

import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import java.util.Objects;
import java.util.Optional;

/**
 * Selects which request a rule applies to: an API, optionally narrowed to a topic and partition, to the
 * consumer group the request carries and to the broker that received it, and which occurrence of it.
 *
 * <p><b>What matches.</b> A request matches when its API matches and every predicate the selector names holds. A selector
 * that names no topic or partition matches by API alone. One that names a topic, or a topic and partition, matches a request
 * that addresses at least one matching topic-partition; the request, not the entity, is what is matched and counted. The
 * {@link Occurrence} says which of the matching requests the rule acts on and over which population they are counted
 * ({@link OccurrenceScope}): across the cluster, per receiving broker or per topic-partition. Counting starts when the rule
 * is armed and a request is counted when it arrives (ADR-0005).
 *
 * <p><b>Refusal, never narrowing.</b> A selector a backend cannot evaluate is refused when armed: an API it does not observe, a
 * topic or partition for an API whose topic-partitions it cannot read, or a predicate it does not advertise. It is never
 * ignored or approximated, because a rule that cannot match must not look armed. A partition needs a topic, and Metadata and the
 * administrative topic requests accept a topic but no partition.
 *
 * <p>A group selects only requests that carry one and compares the id exactly; a request that names several groups (a batched
 * OffsetFetch, a FindCoordinator for several keys) is selected when the group is among them (ADR-0015 amendment, "group scope of a
 * batched request"). It is a
 * predicate of its own, so a rule that uses it needs {@code fault.match.<api>.group} (ADR-0015 section 9) and a
 * backend that does not advertise it refuses the rule: a selector is never narrowed or ignored.
 */
public record RequestSelector(
        KafkaApiKey api,
        Optional<String> topic,
        Optional<Integer> partition,
        Optional<String> group,
        Occurrence occurrence,
        Optional<Integer> broker,
        boolean includePending) {

    public RequestSelector {
        Objects.requireNonNull(api, "api");
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(partition, "partition");
        Objects.requireNonNull(group, "group");
        Objects.requireNonNull(occurrence, "occurrence");
        Objects.requireNonNull(broker, "broker");
        if (broker.isPresent() && broker.get() < 0) {
            throw new IllegalArgumentException("a broker selector names a broker id, which is not negative: " + broker.get());
        }
        if (partition.isPresent() && topic.isEmpty()) {
            throw new IllegalArgumentException("a partition can only be selected together with a topic");
        }
        if (partition.isPresent() && partition.get() < 0) {
            throw new IllegalArgumentException("partition must be non-negative: " + partition.get());
        }
        if (group.isPresent() && group.get().isBlank()) {
            throw new IllegalArgumentException("a group selector must name a group");
        }
    }

    /** A selector of requests that arrive after the arming: the selector as it was before the pending predicate existed. */
    public RequestSelector(
            KafkaApiKey api, Optional<String> topic, Optional<Integer> partition, Optional<String> group, Occurrence occurrence,
            Optional<Integer> broker) {
        this(api, topic, partition, group, occurrence, broker, false);
    }

    /** A selector of any broker: the selector as it was before the broker predicate existed. */
    public RequestSelector(
            KafkaApiKey api, Optional<String> topic, Optional<Integer> partition, Optional<String> group, Occurrence occurrence) {
        this(api, topic, partition, group, occurrence, Optional.empty());
    }

    /** The same requests, only those the broker {@code id} received (capability {@code fault.match.api-N.broker}). A
     * rule on a broker that never receives the request never matches it. */
    public RequestSelector onBroker(int id) {
        return new RequestSelector(api, topic, partition, group, occurrence, Optional.of(id), includePending);
    }

    /**
     * The same requests, and also a request of the API that was already pending when the rule was armed (a long-poll Fetch parked at the
     * broker), when the broker completes it: the rule counts it as one occurrence, as it would a request that had just arrived.
     * Capability {@code fault.match.api-N.pending}. Without it a rule acts only on requests that arrive after it is armed (ADR-0005).
     */
    public RequestSelector includingPending() {
        return new RequestSelector(api, topic, partition, group, occurrence, broker, true);
    }

    /** A selector of any group: the selector as it was before the group predicate existed. */
    public RequestSelector(
            KafkaApiKey api, Optional<String> topic, Optional<Integer> partition, Occurrence occurrence) {
        this(api, topic, partition, Optional.empty(), occurrence);
    }

    /** The requests of {@code api} that address the topic-partition, counted as {@code occurrence} says. */
    public static RequestSelector of(KafkaApiKey api, String topic, int partition, Occurrence occurrence) {
        return new RequestSelector(api, Optional.of(topic), Optional.of(partition), occurrence);
    }

    /** The requests of {@code api} that carry the consumer group {@code group}, of any topic and partition. */
    public static RequestSelector ofGroup(KafkaApiKey api, String group, Occurrence occurrence) {
        return new RequestSelector(api, Optional.empty(), Optional.empty(), Optional.of(group), occurrence);
    }
}
