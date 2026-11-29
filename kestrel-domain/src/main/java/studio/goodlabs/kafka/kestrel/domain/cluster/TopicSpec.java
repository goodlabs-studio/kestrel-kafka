// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.cluster;

import java.util.Map;
import java.util.Objects;

/**
 * A topic to create, at startup or at runtime. Configs are Kafka topic configurations, passed through
 * unparsed; a topic with any needs the capability {@code cluster.topic.config}.
 */
public record TopicSpec(String name, int partitions, Map<String, String> configs) {

    public TopicSpec {
        Objects.requireNonNull(name, "name");
        if (name.isBlank()) {
            throw new IllegalArgumentException("topic name must not be blank");
        }
        if (partitions < 1) {
            throw new IllegalArgumentException("a topic needs at least one partition: " + partitions);
        }
        configs = Map.copyOf(configs);
    }

    public TopicSpec(String name, int partitions) {
        this(name, partitions, Map.of());
    }

    public TopicSpec withConfig(String key, String value) {
        Map<String, String> merged = new java.util.LinkedHashMap<>(configs);
        merged.put(key, value);
        return new TopicSpec(name, partitions, merged);
    }
}
