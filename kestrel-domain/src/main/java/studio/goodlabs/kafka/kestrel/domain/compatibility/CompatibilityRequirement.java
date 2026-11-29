// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.compatibility;

import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import java.util.Objects;
import java.util.OptionalInt;

/**
 * Something a scenario needs from the Kafka it runs against. These are not backend
 * capabilities (ADR-0004): they are about Kafka, evaluated first, and never appear inside
 * capability ids.
 *
 * <p>Broker requirements are evaluated against a cluster profile. A client requirement is
 * evaluated against the workload's declared {@link ClientProfile}. The two sources are never
 * merged.
 */
public sealed interface CompatibilityRequirement {

    /** Whether this is a requirement on the broker side (as opposed to the workload's client). */
    boolean isBrokerRequirement();

    /**
     * The broker supports some version the scenario accepts: the supported and the accepted
     * ranges intersect. This says nothing about which version a client actually uses; that is a
     * premise about observed traffic.
     */
    record ApiVersions(KafkaApiKey api, ApiVersionRange accepted) implements CompatibilityRequirement {
        public ApiVersions {
            Objects.requireNonNull(api, "api");
            Objects.requireNonNull(accepted, "accepted");
        }

        @Override
        public boolean isBrokerRequirement() {
            return true;
        }

        @Override
        public String toString() {
            return api + " versions " + accepted;
        }
    }

    /** A feature must be in {@code required} state, and at least at {@code minLevel} when one is given. */
    record Feature(FeatureId feature, FeatureState required, OptionalInt minLevel) implements CompatibilityRequirement {
        public Feature {
            Objects.requireNonNull(feature, "feature");
            Objects.requireNonNull(required, "required");
            Objects.requireNonNull(minLevel, "minLevel");
            if (required == FeatureState.UNKNOWN) {
                throw new IllegalArgumentException("a requirement cannot demand that a feature be unknown");
            }
            if (minLevel.isPresent() && minLevel.getAsInt() < 0) {
                throw new IllegalArgumentException("a feature level is not negative: " + minLevel.getAsInt());
            }
            if (minLevel.isPresent() && required != FeatureState.ENABLED) {
                throw new IllegalArgumentException("a feature level only applies to an enabled feature");
            }
        }

        public static Feature enabled(FeatureId feature) {
            return new Feature(feature, FeatureState.ENABLED, OptionalInt.empty());
        }

        public static Feature enabledAtLevel(FeatureId feature, int minLevel) {
            return new Feature(feature, FeatureState.ENABLED, OptionalInt.of(minLevel));
        }

        public static Feature disabled(FeatureId feature) {
            return new Feature(feature, FeatureState.DISABLED, OptionalInt.empty());
        }

        public static Feature absent(FeatureId feature) {
            return new Feature(feature, FeatureState.ABSENT, OptionalInt.empty());
        }

        @Override
        public boolean isBrokerRequirement() {
            return true;
        }

        @Override
        public String toString() {
            return "feature " + feature + " " + required.name().toLowerCase(java.util.Locale.ROOT)
                    + (minLevel.isPresent() ? " at level >= " + minLevel.getAsInt() : "");
        }
    }

    /** The workload's client must be configured for this protocol mode. */
    record ClientMode(ClientProtocolMode mode) implements CompatibilityRequirement {
        public ClientMode {
            Objects.requireNonNull(mode, "mode");
        }

        @Override
        public boolean isBrokerRequirement() {
            return false;
        }

        @Override
        public String toString() {
            return "client mode " + mode;
        }
    }
}
