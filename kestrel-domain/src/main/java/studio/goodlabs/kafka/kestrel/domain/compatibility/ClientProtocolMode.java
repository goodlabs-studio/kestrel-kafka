// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.compatibility;

import java.util.Objects;

/** A protocol mode a workload's client is configured to use. An open id, like {@link FeatureId}. */
public record ClientProtocolMode(String value) {

    public ClientProtocolMode {
        Objects.requireNonNull(value, "value");
        if (value.isBlank()) {
            throw new IllegalArgumentException("client protocol mode must not be blank");
        }
    }

    @Override
    public String toString() {
        return value;
    }
}
