// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.compatibility;

import java.util.Objects;

/** A named Kafka behavior whose availability is not implied by the release alone. An open id, so new features need no domain change. */
public record FeatureId(String value) {

    public FeatureId {
        Objects.requireNonNull(value, "value");
        if (value.isBlank()) {
            throw new IllegalArgumentException("feature id must not be blank");
        }
    }

    @Override
    public String toString() {
        return value;
    }
}
