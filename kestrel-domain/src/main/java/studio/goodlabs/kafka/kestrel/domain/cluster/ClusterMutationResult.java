// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.cluster;

import java.util.Objects;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;

/** Proposed established effect of a successful direct mutation. Not an independent state witness.
 * Unresolved effects remain BackendError.Unresolved; there is no "unknown success" result. */
public sealed interface ClusterMutationResult permits ClusterMutationResult.Applied, ClusterMutationResult.BrokerAdded {
    String kind();

    /** For result-bearing mutations with no allocated identity. Not valid for add-broker. */
    record Applied(String kind) implements ClusterMutationResult {
        public Applied {
            Objects.requireNonNull(kind, "kind");
            if (kind.isBlank() || kind.equals("add-broker")) throw new IllegalArgumentException("mutation requires its own effect type");
        }
    }

    /** Actual allocated broker identity, not a guessed next id or a later topology read. */
    record BrokerAdded(BrokerId brokerId) implements ClusterMutationResult {
        public BrokerAdded { Objects.requireNonNull(brokerId, "brokerId"); }
        @Override public String kind() { return "add-broker"; }
    }
}
