// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.capability;

import java.util.Objects;

/**
 * Names something a backend can do, such as {@code produce.after-apply-disconnect}. An open
 * string id, so a backend can introduce capabilities without changing the core.
 */
public record CapabilityId(String value) {

    public CapabilityId {
        Objects.requireNonNull(value, "value");
        if (value.isBlank()) {
            throw new IllegalArgumentException("capability id must not be blank");
        }
    }

    @Override
    public String toString() {
        return value;
    }
}
