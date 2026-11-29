// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.compatibility;

import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaRelease;
import java.util.Map;
import java.util.Objects;

/**
 * The Kafka a scenario <em>intends</em> to run against: a release plus the broker settings
 * that decide feature activation. Neither is evidence of what a started cluster does.
 *
 * <p>The settings are carried as written. The core never interprets them: the compatibility
 * registry does, with release-specific rules and that release's defaults (an absent setting
 * means the release's default, not "off"), so the core names no Kafka configuration key.
 */
public record KafkaTarget(KafkaRelease release, Map<String, String> brokerSettings) {

    public KafkaTarget {
        Objects.requireNonNull(release, "release");
        brokerSettings = Map.copyOf(brokerSettings);
    }

    public static KafkaTarget of(KafkaRelease release) {
        return new KafkaTarget(release, Map.of());
    }

    public static KafkaTarget of(int major, int minor) {
        return of(new KafkaRelease(major, minor));
    }
}
