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
    public static int current(StateSnapshot snapshot,String group,int destination) {
        if(snapshot==null || !snapshot.query().equals(request(group).query()) || !(snapshot.answer() instanceof StateAnswer.Present p) || !(p.value() instanceof StateValue.TopologyValue t))
            throw new IllegalArgumentException("missing group placement witness");
        if(!t.brokers().contains(destination) || t.brokers().stream().distinct().count()!=t.brokers().size())
            throw new IllegalArgumentException("invalid destination or broker directory");
        var matches=t.coordinators().stream().filter(c->c.group().equals(group)).toList();
        if(matches.size()!=1 || !t.brokers().contains(matches.get(0).coordinator()))throw new IllegalArgumentException("missing or ambiguous group placement");
        return matches.get(0).coordinator();
    }
}
