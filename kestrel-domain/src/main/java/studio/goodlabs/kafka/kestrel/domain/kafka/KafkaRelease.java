// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.kafka;

/**
 * A Kafka release line, such as 3.7. It is a label for what was shipped, and so an
 * <em>intent</em>: it says nothing about which wire-protocol versions a started cluster accepts
 * or which features are on (ADR-0007). Those are stated by a compatibility profile.
 */
public record KafkaRelease(int major, int minor) implements Comparable<KafkaRelease> {

    public KafkaRelease {
        if (major < 0 || minor < 0) {
            throw new IllegalArgumentException("version components must be non-negative");
        }
    }

    public boolean isAtLeast(KafkaRelease other) {
        return compareTo(other) >= 0;
    }

    @Override
    public int compareTo(KafkaRelease other) {
        return major != other.major ? Integer.compare(major, other.major) : Integer.compare(minor, other.minor);
    }

    @Override
    public String toString() {
        return major + "." + minor;
    }
}
