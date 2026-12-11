// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import studio.goodlabs.kafka.kestrel.definition.internal.ActorWorkloadCodec;

import java.util.*;
import java.util.function.Predicate;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Action;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/** Decode only the actions owned by a receipt family, retaining original ordinals. */
final class ReportActions {
    private ReportActions() {}
    static Map<Integer,Action> select(RemoteProto.ActorWorkload plan, Predicate<RemoteProto.ActorAction> selected) {
        var result=new TreeMap<Integer,Action>();
        for(int i=0;i<plan.getActionsCount();i++)if(selected.test(plan.getActions(i)))result.put(i+1,ActorWorkloadCodec.action(plan.getActions(i)));
        return result;
    }
    static void admit(Runnable validation) {
        try {validation.run();}
        catch(IllegalArgumentException bad){throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,bad.getMessage());}
    }
}
