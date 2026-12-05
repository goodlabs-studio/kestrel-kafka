// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;
import java.util.*;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
final class ThrottleReports {
    static void validate(RemoteProto.ActorWorkload plan,RemoteProto.ActorObservation observed){
        var raw=new HashMap<Integer,RemoteProto.ActorWireThrottleProbe>();var timed=new HashMap<Integer,RemoteProto.ActorNativeTimedProduce>();
        for(int i=0;i<plan.getActionsCount();i++){var a=plan.getActions(i);if(a.hasWireThrottleProbe() && a.getWireThrottleProbe().getActor().equals(observed.getActor()))raw.put(i+1,a.getWireThrottleProbe());if(a.hasNativeTimedProduce() && a.getNativeTimedProduce().getActor().equals(observed.getActor()))timed.put(i+1,a.getNativeTimedProduce());}
        for(var r:observed.getThrottleProbesList()){var a=raw.remove(r.getActionOrdinal());if(a==null || !r.hasMillis() || r.getMillis()<0 || a.hasExpectedMillis() && r.getMillis()!=a.getExpectedMillis())throw invalid("unexpected throttle observation");}
        for(var r:observed.getTimedProducesList()){var a=timed.remove(r.getActionOrdinal());if(a==null || !r.hasElapsedNanos() || r.getElapsedNanos()<a.getMinimumMillis()*1_000_000L || r.getElapsedNanos()>=a.getTimeoutMillis()*1_000_000L || a.hasMaximumExclusiveMillis() && r.getElapsedNanos()>=a.getMaximumExclusiveMillis()*1_000_000L || !r.hasOffset() || r.getOffset()<0 || r.getObservedThrottlesCount()>64 || r.getObservedThrottlesList().stream().anyMatch(x->x<=0) || a.hasObservedThrottleMillis() && !r.getObservedThrottlesList().contains(a.getObservedThrottleMillis()))throw invalid("invalid native timing observation");}
        if(!raw.isEmpty() || !timed.isEmpty())throw invalid("missing throttle or timing observations");
    }
    private static RuntimeException invalid(String message){return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,message);}
}
