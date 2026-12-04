// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.state;

import java.util.Set;

/** State-backed placement premise, not a substitute for retained topology evidence. */
public final class GroupPlacement {
    private GroupPlacement() {}
    public static StateRequest request(String group) {
        return StateRequest.unordered(new StateQuery.Topology(Set.of(),Set.of(group)));
    }
    public static StateRequest transactionRequest(String id) {
        return StateRequest.unordered(new StateQuery.Topology(Set.of(),Set.of(),Set.of(id)));
    }
    public static int currentTransaction(StateSnapshot snapshot,String id,int destination) {
        var t=topology(snapshot,transactionRequest(id),destination);
        var matches=t.transactionCoordinators().stream().filter(c->c.transactionalId().equals(id)).toList();
        if(matches.size()!=1 || !t.brokers().contains(matches.get(0).coordinator()))throw new IllegalArgumentException("missing or ambiguous transaction placement");
        return matches.get(0).coordinator();
    }
    private static StateValue.TopologyValue topology(StateSnapshot snapshot,StateRequest request,int destination) {
        if(snapshot==null || !snapshot.query().equals(request.query()) || !(snapshot.answer() instanceof StateAnswer.Present p) || !(p.value() instanceof StateValue.TopologyValue t))
            throw new IllegalArgumentException("missing coordinator placement witness");
        if(!t.brokers().contains(destination) || t.brokers().stream().distinct().count()!=t.brokers().size())
            throw new IllegalArgumentException("invalid destination or broker directory");
        return t;
    }
    public static int current(StateSnapshot snapshot,String group,int destination) {
        var t=topology(snapshot,request(group),destination);
        var matches=t.coordinators().stream().filter(c->c.group().equals(group)).toList();
        if(matches.size()!=1 || !t.brokers().contains(matches.get(0).coordinator()))throw new IllegalArgumentException("missing or ambiguous group placement");
        return matches.get(0).coordinator();
    }
}
