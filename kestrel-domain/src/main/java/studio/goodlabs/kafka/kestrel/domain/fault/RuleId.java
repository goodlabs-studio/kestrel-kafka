// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.fault;

import java.util.Objects;

/** Identifies an installed rule. One rule may match many requests. */
public record RuleId(String value) {

    public RuleId {
        Objects.requireNonNull(value, "value");
        if (value.isBlank()) {
            throw new IllegalArgumentException("rule id must not be blank");
        }
    }

    @Override
    public String toString() {
        return value;
    }
}
