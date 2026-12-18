// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.compatibility;

/** An inclusive range of versions of one Kafka API: what a broker supports, or what a scenario accepts. */
public record ApiVersionRange(short min, short max) {

    public ApiVersionRange {
        if (min < 0 || max < min) {
            throw new IllegalArgumentException("invalid API version range: " + min + ".." + max);
        }
    }

    public static ApiVersionRange of(int min, int max) {
        if (min < 0 || max > Short.MAX_VALUE) {
            throw new IllegalArgumentException("API version out of range: " + min + ".." + max);
        }
        return new ApiVersionRange((short) min, (short) max);
    }

    /** The range of one version: what an exchange at an exact version needs the target to support. */
    public static ApiVersionRange exactly(int version) {
        return of(version, version);
    }

    public boolean intersects(ApiVersionRange other) {
        return min <= other.max && other.min <= max;
    }

    /** Whether one observed version lies in the range. Any short is a valid observation, so a negative one is simply outside. */
    public boolean containsVersion(int version) {
        return min <= version && version <= max;
    }

    public boolean contains(ApiVersionRange other) {
        return min <= other.min && other.max <= max;
    }

    @Override
    public String toString() {
        return min + ".." + max;
    }
}
