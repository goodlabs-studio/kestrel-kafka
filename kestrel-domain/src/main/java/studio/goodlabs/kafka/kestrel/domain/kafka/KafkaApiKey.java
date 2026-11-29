// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.kafka;

import java.util.Optional;

/**
 * Numeric Kafka API key. A value rather than an enum so that API keys introduced by
 * newer Kafka versions are representable without changing the domain.
 */
public record KafkaApiKey(short value) {

    public KafkaApiKey {
        if (value < 0) {
            throw new IllegalArgumentException("Kafka API keys are non-negative: " + value);
        }
    }

    public static KafkaApiKey of(int value) {
        if (value < 0 || value > Short.MAX_VALUE) {
            throw new IllegalArgumentException("Kafka API key out of range: " + value);
        }
        return new KafkaApiKey((short) value);
    }

    /** Name from the {@link KnownKafkaIds} registry, if this key is registered there. */
    public Optional<String> knownName() {
        return KnownKafkaIds.apiName(this);
    }

    @Override
    public String toString() {
        return knownName().orElse("ApiKey(" + value + ")");
    }
}
