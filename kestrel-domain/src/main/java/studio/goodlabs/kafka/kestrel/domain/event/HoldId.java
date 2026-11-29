// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.event;

import java.util.Objects;

/**
 * Identifies one hold a backend made, for the life of its session (ADR-0015 section 3a): a request held before it
 * is applied, or a response withheld after its request was processed. It is opaque, unique within the session, and
 * appears in the hold's events and in the outcome of a release.
 */
public record HoldId(String value) {

    public HoldId {
        Objects.requireNonNull(value, "value");
        if (value.isBlank()) {
            throw new IllegalArgumentException("hold id must not be blank");
        }
    }

    @Override
    public String toString() {
        return value;
    }
}
