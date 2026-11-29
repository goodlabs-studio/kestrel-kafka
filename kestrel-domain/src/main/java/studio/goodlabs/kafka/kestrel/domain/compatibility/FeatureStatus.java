// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.compatibility;

import java.util.Objects;
import java.util.OptionalInt;

/**
 * A feature's state on one broker, with the finalized feature level when it has one and the
 * reason for the state, so a report can say, for example, which configuration disabled it.
 */
public record FeatureStatus(FeatureState state, OptionalInt level, String basis) {

    public FeatureStatus {
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(level, "level");
        Objects.requireNonNull(basis, "basis");
        if (level.isPresent() && level.getAsInt() < 0) {
            throw new IllegalArgumentException("feature level must be non-negative: " + level.getAsInt());
        }
    }

    public static FeatureStatus enabled(String basis) {
        return new FeatureStatus(FeatureState.ENABLED, OptionalInt.empty(), basis);
    }

    public static FeatureStatus enabledAtLevel(int level, String basis) {
        return new FeatureStatus(FeatureState.ENABLED, OptionalInt.of(level), basis);
    }

    public static FeatureStatus disabled(String basis) {
        return new FeatureStatus(FeatureState.DISABLED, OptionalInt.empty(), basis);
    }

    public static FeatureStatus absent(String basis) {
        return new FeatureStatus(FeatureState.ABSENT, OptionalInt.empty(), basis);
    }

    public static FeatureStatus unknown(String basis) {
        return new FeatureStatus(FeatureState.UNKNOWN, OptionalInt.empty(), basis);
    }
}
