// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.kafka;

import java.util.Optional;

/**
 * Numeric Kafka error code. A value rather than an enum so that codes introduced by
 * newer Kafka versions are representable without changing the domain.
 */
public record KafkaErrorCode(short value) {

    public static KafkaErrorCode of(int value) {
        if (value < Short.MIN_VALUE || value > Short.MAX_VALUE) {
            throw new IllegalArgumentException("Kafka error code out of range: " + value);
        }
        return new KafkaErrorCode((short) value);
    }

    /** Name from the {@link KnownKafkaIds} registry, if this code is registered there. */
    public Optional<String> knownName() {
        return KnownKafkaIds.errorName(this);
    }

    @Override
    public String toString() {
        return knownName().orElse("ErrorCode(" + value + ")");
    }
}
