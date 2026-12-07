// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.state;

import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;

/** A query and the weakest consistency guarantee the asker accepts. */
public record StateRequest(StateQuery query, ConsistencyGuarantee minimum) {

    public StateRequest {
        Objects.requireNonNull(query, "query");
        Objects.requireNonNull(minimum, "minimum");
    }

    /** A request that asks for no ordering against the trace. */
    public static StateRequest unordered(StateQuery query) {
        return new StateRequest(query, ConsistencyGuarantee.UNORDERED);
    }

    /** What a backend must advertise to answer this request: state inspection, the kind and the guarantee. */
    public Set<CapabilityId> requiredCapabilities() {
        Set<CapabilityId> ids = new LinkedHashSet<>();
        ids.add(CoreCapabilities.STATE_INSPECTION);
        ids.add(query.capability());
        if (query instanceof StateQuery.Topology t && !t.transactionalIds().isEmpty()) {
            ids.add(new CapabilityId("state.field.topology.transaction-coordinator"));
        }
        if(query instanceof StateQuery.Topology t && !t.shareKeys().isEmpty())ids.add(new CapabilityId("state.field.topology.share-coordinator"));
        if (minimum.capability() != null) {
            ids.add(minimum.capability());
        }
        return Set.copyOf(ids);
    }
}
