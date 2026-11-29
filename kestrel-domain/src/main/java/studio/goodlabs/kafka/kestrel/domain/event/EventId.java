// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.event;

import java.util.Objects;

/** Identifies one observation. Distinct from the rule and the request the observation concerns. */
public record EventId(String value) {

    public EventId {
        Objects.requireNonNull(value, "value");
        if (value.isBlank()) {
            throw new IllegalArgumentException("event id must not be blank");
        }
    }

    @Override
    public String toString() {
        return value;
    }
}
