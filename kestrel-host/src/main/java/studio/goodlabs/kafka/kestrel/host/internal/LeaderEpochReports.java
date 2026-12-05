// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;
import java.util.*;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
import studio.goodlabs.kafka.kestrel.domain.assertion.LeaderEpochReport;
final class LeaderEpochReports {
    private static LeaderEpochReport.Capture capture(String actor,RemoteProto.ActorLeaderEpochCapture c){if(!c.hasBroker() || !c.hasEpoch())throw invalid("missing epoch capture fields");return new LeaderEpochReport.Capture(actor,c.getActionOrdinal(),c.getPartition(),c.getBroker(),c.getEpoch(),c.getTopicId());}
    static void validate(RemoteProto.ActorWorkload workload,RemoteProto.ActorObservation observation){
        var wanted=new LinkedHashMap<Integer,RemoteProto.ActorCaptureLeaderEpoch>();var queries=new HashMap<Integer,RemoteProto.ActorEpochEndOffset>();
        for(int i=0;i<workload.getActionsCount();i++){var a=workload.getActions(i);if(a.hasCaptureLeaderEpoch() && a.getCaptureLeaderEpoch().getActor().equals(observation.getActor()))wanted.put(i+1,a.getCaptureLeaderEpoch());if(a.hasEpochEndOffset() && a.getEpochEndOffset().getActor().equals(observation.getActor()))queries.put(i+1,a.getEpochEndOffset());}
        var captures=new HashMap<Integer,LeaderEpochReport.Capture>();
        for(var c:observation.getLeaderEpochsList()){
            var a=wanted.remove(c.getActionOrdinal());if(a==null || a.getPartition()!=c.getPartition())throw invalid("unexpected epoch capture");var v=capture(observation.getActor(),c);
            if(a.getPriorOrdinal()!=0){var p=captures.get(a.getPriorOrdinal());if(p==null || !p.topicId().equals(v.topicId()) || (long)p.epoch()+a.getIncrement()!=v.epoch())throw invalid("incorrect epoch advance");}captures.put(c.getActionOrdinal(),v);
        }
        if(!wanted.isEmpty())throw invalid("missing epoch capture");
        for(var r:observation.getEpochEndOffsetsList()){
            var a=queries.remove(r.getActionOrdinal());if(a==null)throw invalid("unexpected epoch lookup");var current=captures.get(a.getCurrentOrdinal());var requested=captures.get(a.getRequestedOrdinal());
            if(current==null || requested==null || current.partition()!=a.getPartition() || requested.partition()!=a.getPartition() || !current.topicId().equals(requested.topicId()) || !r.hasCurrentEpoch() || r.getCurrentEpoch()!=current.epoch() || !r.hasRequestedEpoch() || r.getRequestedEpoch()!=requested.epoch() || !r.hasSelected() || !r.hasDirect() || !r.getSelected().equals(r.getDirect()) || !matches(r.getSelected(),requested.epoch(),a.getExpectedEndOffset()))throw invalid("epoch lookup differs from captured epochs or direct result");
        }
        if(!queries.isEmpty())throw invalid("missing epoch lookup");
    }
    private static boolean matches(RemoteProto.EpochEndOffsetResult r,int epoch,long end){return r.hasErrorCode() && r.getErrorCode()==0 && r.hasEpoch() && r.getEpoch()==epoch && r.hasEndOffset() && r.getEndOffset()==end;}
    static Optional<LeaderEpochReport> domain(RemoteProto.ActorCompletionReport r){var captures=new ArrayList<LeaderEpochReport.Capture>();for(var a:r.getActorsList())for(var c:a.getLeaderEpochsList())captures.add(capture(a.getActor(),c));return captures.isEmpty()?Optional.empty():Optional.of(new LeaderEpochReport(captures));}
    private static RuntimeException invalid(String message){return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,message);}
}
