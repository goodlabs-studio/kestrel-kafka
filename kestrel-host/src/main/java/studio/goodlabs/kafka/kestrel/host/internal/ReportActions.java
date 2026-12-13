// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs;
import studio.goodlabs.kafka.kestrel.definition.internal.ActorWorkloadCodec;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;

import java.util.*;
import java.util.function.Predicate;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Action;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/** Decode only the actions owned by a receipt family, keyed by the id of each action, in plan order. */
final class ReportActions {
    private ReportActions() {}
    static Map<ActionId,Action> select(RemoteProto.ActorWorkload plan, Predicate<RemoteProto.ActorAction> selected) {
        var result=new LinkedHashMap<ActionId,Action>();
        for(int i=0;i<plan.getActionsCount();i++)if(selected.test(plan.getActions(i)))result.put(planId(plan,i),ActorWorkloadCodec.action(plan.getActions(i)));
        return result;
    }
    /** The id of the action at this zero-based position of a wire plan: the id it states. */
    static ActionId planId(RemoteProto.ActorWorkload plan,int index) {
        return ActionId.parse(plan.getActions(index).getId());
    }
    /** The ids of every action of a wire plan, in plan order. */
    static List<ActionId> planIds(RemoteProto.ActorWorkload plan) {
        var ids=new ArrayList<ActionId>();
        for(int i=0;i<plan.getActionsCount();i++)ids.add(planId(plan,i));
        return ids;
    }
    static void admit(Runnable validation) {
        try {validation.run();}
        catch(IllegalArgumentException bad){throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,bad.getMessage());}
    }
}
