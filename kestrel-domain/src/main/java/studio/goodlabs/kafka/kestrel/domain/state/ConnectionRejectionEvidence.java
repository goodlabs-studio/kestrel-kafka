// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.state;
import java.util.Set;
/** Compare monotonic transport counters from ordered, same-broker reads. */
public final class ConnectionRejectionEvidence {
    private ConnectionRejectionEvidence() {}
    public static StateRequest request(int broker) {
        return new StateRequest(new StateQuery.ConnectionStats(Set.of(broker)),ConsistencyGuarantee.AT_LEAST_FRONTIER);
    }
    private static StateValue.ConnectionCounts counts(StateSnapshot snapshot,int broker) {
        var request=request(broker);
        if(snapshot==null || !snapshot.query().equals(request.query()) || !snapshot.guarantee().satisfies(request.minimum()) || snapshot.frontier().isEmpty()
                || !(snapshot.answer() instanceof StateAnswer.Present p) || !(p.value() instanceof StateValue.ConnectionStatsValue v) || !v.brokers().keySet().equals(Set.of(broker)))
            throw new IllegalArgumentException("missing ordered connection accounting for broker "+broker);
        return v.brokers().get(broker);
    }
    public static long delta(StateSnapshot before,StateSnapshot after,int broker) {
        var a=counts(before,broker);var b=counts(after,broker);
        if(before.frontier().getAsLong()>after.frontier().getAsLong() || b.rejected()<a.rejected() || b.accepted()<a.accepted())
            throw new IllegalArgumentException("connection accounting regressed or was reordered");
        return b.rejected()-a.rejected();
    }
}
