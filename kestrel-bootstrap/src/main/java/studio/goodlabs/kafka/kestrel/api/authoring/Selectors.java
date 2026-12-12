// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api.authoring;

import java.util.Objects;
import java.util.Optional;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/**
 * Factories of {@link RequestSelector}: which request a fault rule acts on, named in the words an experiment uses instead of the
 * three-part value (api, topic and partition, occurrence and its scope) that nearly every example spelled out (#445.2). Each
 * factory returns a {@link Request}, an immutable description that is refined by chaining and turned into the selector by
 * {@link Request#build()}. Nothing here is a new kind of selector: the result is the existing {@link RequestSelector}, and a
 * selector a backend cannot evaluate is still refused when it is armed, never narrowed.
 *
 * <pre>{@code
 * RequestSelector second = Selectors.produce("orders", 0).nth(2).build();
 * RequestSelector everyFetch = Selectors.fetch("orders", 0).persistently().build();
 * }</pre>
 *
 * <p>Defaults state what the experiment most often means and are the same everywhere: the first matching request ({@link
 * Request#nth(int)} 1), once, counted per topic-partition when the selector names a partition and across the cluster otherwise.
 */
public final class Selectors {

    private Selectors() {}

    /** The Produce requests that address the topic-partition. */
    public static Request produce(String topic, int partition) {
        return request(KnownKafkaIds.PRODUCE).topic(topic).partition(partition);
    }

    /** The Fetch requests that address the topic-partition. */
    public static Request fetch(String topic, int partition) {
        return request(KnownKafkaIds.FETCH).topic(topic).partition(partition);
    }

    /** The requests of {@code api}, narrowed by chaining. */
    public static Request request(KafkaApiKey api) {
        return new Request(api, Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), false, 1,
                1, Optional.empty());
    }

    /** An immutable description of a request selector. Every refinement returns a new value. */
    public static final class Request {
        private final KafkaApiKey api;
        private final Optional<String> topic;
        private final Optional<Integer> partition;
        private final Optional<String> group;
        private final Optional<Integer> broker;
        private final boolean includePending;
        private final int nth;
        private final int times;
        private final Optional<OccurrenceScope> scope;

        private Request(
                KafkaApiKey api, Optional<String> topic, Optional<Integer> partition, Optional<String> group,
                Optional<Integer> broker, boolean includePending, int nth, int times, Optional<OccurrenceScope> scope) {
            this.api = Objects.requireNonNull(api, "api");
            this.topic = topic;
            this.partition = partition;
            this.group = group;
            this.broker = broker;
            this.includePending = includePending;
            this.nth = nth;
            this.times = times;
            this.scope = scope;
        }

        /** Narrows to requests that address the topic. */
        public Request topic(String name) {
            Objects.requireNonNull(name, "topic");
            return new Request(api, Optional.of(name), partition, group, broker, includePending, nth, times, scope);
        }

        /** Narrows to requests that address the partition; the selector also needs a topic. */
        public Request partition(int index) {
            return new Request(api, topic, Optional.of(index), group, broker, includePending, nth, times, scope);
        }

        /** The nth (1-based) matching request is the first the rule acts on. */
        public Request nth(int n) {
            if (n < 1) {
                throw new IllegalArgumentException("occurrence is 1-based: " + n);
            }
            return new Request(api, topic, partition, group, broker, includePending, n, times, scope);
        }

        /** The rule acts on {@code count} consecutive matching requests from the nth on, then stops (a counted lifetime). */
        public Request times(int count) {
            if (count < 1) {
                throw new IllegalArgumentException("a rule acts on at least one request, or persistently: " + count);
            }
            return new Request(api, topic, partition, group, broker, includePending, nth, count, scope);
        }

        /** The rule acts on every matching request from the nth on, until it is disarmed (a persistent lifetime). */
        public Request persistently() {
            return new Request(api, topic, partition, group, broker, includePending, nth, Occurrence.PERSISTENT, scope);
        }

        /** Counts matching requests per topic-partition. The selector must name a topic and a partition. */
        public Request perTopicPartition() {
            return withScope(OccurrenceScope.TOPIC_PARTITION);
        }

        /** Counts matching requests per receiving broker. */
        public Request perBroker() {
            return withScope(OccurrenceScope.BROKER);
        }

        /** Counts matching requests across the whole cluster. */
        public Request clusterWide() {
            return withScope(OccurrenceScope.CLUSTER);
        }

        private Request withScope(OccurrenceScope value) {
            return new Request(api, topic, partition, group, broker, includePending, nth, times, Optional.of(value));
        }

        /** Narrows to requests that carry the consumer group (capability {@code fault.match.<api>.group}). */
        public Request group(String id) {
            Objects.requireNonNull(id, "group");
            return new Request(api, topic, partition, Optional.of(id), broker, includePending, nth, times, scope);
        }

        /** Narrows to requests the broker received (capability {@code fault.match.<api>.broker}). */
        public Request broker(int id) {
            if (id < 0) {
                throw new IllegalArgumentException("a broker selector names a broker id, which is not negative: " + id);
            }
            return new Request(api, topic, partition, group, Optional.of(id), includePending, nth, times, scope);
        }

        /** Also acts on a request that was already pending when the rule was armed (capability {@code fault.match.<api>.pending}). */
        public Request includePending() {
            return new Request(api, topic, partition, group, broker, true, nth, times, scope);
        }

        /**
         * The selector, validated exactly as {@link RequestSelector} validates it.
         *
         * @throws IllegalArgumentException for a partition without a topic, or a per-topic-partition count that does not name a topic and a
         *     partition
         */
        public RequestSelector build() {
            OccurrenceScope counted = scope.orElse(
                    topic.isPresent() && partition.isPresent() ? OccurrenceScope.TOPIC_PARTITION : OccurrenceScope.CLUSTER);
            if (counted == OccurrenceScope.TOPIC_PARTITION && (topic.isEmpty() || partition.isEmpty())) {
                throw new IllegalArgumentException("counting per topic-partition needs a selector that names a topic and a partition");
            }
            return new RequestSelector(api, topic, partition, group, new Occurrence(nth, counted, times), broker, includePending);
        }
    }
}
