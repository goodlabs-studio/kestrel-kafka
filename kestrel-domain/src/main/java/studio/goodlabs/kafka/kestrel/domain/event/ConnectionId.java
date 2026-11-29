// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.event;

import java.util.Objects;

/**
 * Identifies one connection a backend accepted, for the life of its session (ADR-0006, #120). It is
 * opaque: the backend mints it when the connection is accepted, before any frame is read, never
 * reuses one within a session, and carries nothing in it that a consumer may parse. It is not the
 * identity of a client: one client may use several connections, and the id says nothing about the
 * Kafka {@code client.id}.
 *
 * <p>An event whose backend cannot name its connection has none (an empty {@code Optional}), never a
 * default.
 */
public record ConnectionId(String value) {

    public ConnectionId {
        Objects.requireNonNull(value, "value");
        if (value.isBlank()) {
            throw new IllegalArgumentException("connection id must not be blank");
        }
    }

    @Override
    public String toString() {
        return value;
    }
}
