// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.Collections;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;

/**
 * The interference footprint of an action or a step, as data (operation and evidence algebra 3.7, #525 S6): the closed set of broker API
 * keys it may send, the topics and partitions it touches ({@link #ANY_TOPIC} for all), whether it uses an existing actor's client,
 * whether it opens a connection and whether it consumes time. An empty footprint touches nothing the experiment measures.
 *
 * <p>It is declared, never inferred, and compared by set inclusion: an insertion is accepted only when its footprint is empty or
 * {@linkplain #coveredBy covered} by the footprint of an {@link InsertionSlot} the base definition declares. That is a contract the
 * author states and executable fixtures exercise, not a proof of noninterference, and there is no general interference analyser.
 *
 * @param partitions empty means every partition of the touched topics
 */
public record Footprint(Set<Integer> apiKeys, Set<String> topics, Set<Integer> partitions,
        boolean existingClient, boolean newConnection, boolean time) {
    /** The topic that stands for every topic (an all-topics metadata probe, a witness that is not tied to one topic). */
    public static final String ANY_TOPIC = "*";

    public static final Footprint EMPTY = new Footprint(Set.of(), Set.of(), Set.of(), false, false, false);

    public Footprint {
        apiKeys = Collections.unmodifiableSet(new TreeSet<>(apiKeys));
        topics = Collections.unmodifiableSet(new TreeSet<>(topics));
        partitions = Collections.unmodifiableSet(new TreeSet<>(partitions));
        for (int key : apiKeys) if (key < 0 || key > Short.MAX_VALUE) throw new IllegalArgumentException("invalid Kafka API key " + key);
        for (String topic : topics) if (topic.isBlank()) throw new IllegalArgumentException("a footprint names no blank topic");
        for (int partition : partitions) if (partition < 0) throw new IllegalArgumentException("negative partition in a footprint");
        if (!partitions.isEmpty() && topics.isEmpty()) throw new IllegalArgumentException("a footprint names partitions only of topics it names");
    }

    public static Footprint requests(int... apiKeys) {
        var keys = new TreeSet<Integer>();
        for (int key : apiKeys) keys.add(key);
        return new Footprint(keys, Set.of(), Set.of(), false, false, false);
    }

    public Footprint onTopics(String... names) {
        var all = new TreeSet<>(topics);
        all.addAll(Set.of(names));
        return new Footprint(apiKeys, all, partitions, existingClient, newConnection, time);
    }

    public Footprint onTopics(Set<String> names) { return onTopics(names.toArray(String[]::new)); }

    public Footprint onPartitions(int... numbers) {
        var all = new TreeSet<>(partitions);
        for (int number : numbers) all.add(number);
        return new Footprint(apiKeys, topics, all, existingClient, newConnection, time);
    }

    public Footprint usingExistingClient() { return new Footprint(apiKeys, topics, partitions, true, newConnection, time); }

    public Footprint openingConnection() { return new Footprint(apiKeys, topics, partitions, existingClient, true, time); }

    public Footprint consumingTime() { return new Footprint(apiKeys, topics, partitions, existingClient, newConnection, true); }

    public boolean isEmpty() { return apiKeys.isEmpty() && topics.isEmpty() && !existingClient && !newConnection && !time; }

    public Footprint union(Footprint other) {
        var keys = new TreeSet<>(apiKeys);
        keys.addAll(other.apiKeys);
        var names = new TreeSet<>(topics);
        names.addAll(other.topics);
        // A topic with no partition named is every partition: the union of that with named ones is every partition.
        boolean wholeTopics = (!topics.isEmpty() && partitions.isEmpty()) || (!other.topics.isEmpty() && other.partitions.isEmpty());
        var numbers = new TreeSet<Integer>();
        if (!wholeTopics) { numbers.addAll(partitions); numbers.addAll(other.partitions); }
        return new Footprint(keys, names, numbers, existingClient || other.existingClient, newConnection || other.newConnection, time || other.time);
    }

    /** Whether everything this footprint may do is stated by {@code cover}: every API key, topic and partition, and every behaviour it uses. */
    public boolean coveredBy(Footprint cover) {
        if (!cover.apiKeys.containsAll(apiKeys)) return false;
        if (!cover.topics.contains(ANY_TOPIC) && !cover.topics.containsAll(topics)) return false;
        if (!topics.isEmpty() && !cover.partitions.isEmpty() && (partitions.isEmpty() || !cover.partitions.containsAll(partitions))) return false;
        if (existingClient && !cover.existingClient) return false;
        if (newConnection && !cover.newConnection) return false;
        return !time || cover.time;
    }

    /** Whether this footprint could send a request that a fault selector (an API key, optionally a topic) would match. */
    public boolean intersects(int apiKey, Optional<String> topic) {
        if (!apiKeys.contains(apiKey)) return false;
        return topic.isEmpty() || topics.contains(topic.get()) || topics.contains(ANY_TOPIC);
    }
}
