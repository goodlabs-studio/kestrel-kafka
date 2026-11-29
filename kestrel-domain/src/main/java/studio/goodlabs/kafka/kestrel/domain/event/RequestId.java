// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.event;

import java.util.Objects;

/** Identifies one Kafka request as seen by a backend. Events of the same request share it. */
public record RequestId(String value) {

    public RequestId {
        Objects.requireNonNull(value, "value");
        if (value.isBlank()) {
            throw new IllegalArgumentException("request id must not be blank");
        }
    }

    @Override
    public String toString() {
        return value;
    }
}
