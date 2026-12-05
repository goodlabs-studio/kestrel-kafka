// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;
import java.util.*;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
final class ResetPollReports {
    static void validate(RemoteProto.ActorWorkload w,RemoteProto.ActorObservation o){
        var expected=new HashSet<Integer>();for(int i=0;i<w.getActionsCount();i++){var a=w.getActions(i);if(a.hasResetAbandonablePoll() && a.getResetAbandonablePoll().getActor().equals(o.getActor()))expected.add(i+1);}
        for(var r:o.getResetPollsList())if(!expected.remove(r.getActionOrdinal()) || r.getSocketsReset()<=0 || !r.getPollPending() || !r.getJoined())throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,"invalid reset poll receipt");
        if(!expected.isEmpty())throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,"missing reset poll receipt");
    }
}
