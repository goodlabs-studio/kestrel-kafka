// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.cluster;

import java.util.List;

/** Kafka bootstrap addresses ({@code host:port}) that the system under test connects to directly. */
public record BootstrapEndpoints(List<String> addresses) {

    public BootstrapEndpoints {
        addresses = List.copyOf(addresses);
        if (addresses.isEmpty()) {
            throw new IllegalArgumentException("at least one bootstrap address is required");
        }
    }

    /** The comma-separated form used for {@code bootstrap.servers}. */
    public String asBootstrapServers() {
        return String.join(",", addresses);
    }
}
