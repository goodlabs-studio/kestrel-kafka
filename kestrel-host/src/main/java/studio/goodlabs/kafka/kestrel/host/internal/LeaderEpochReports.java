// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;
import studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReceiptFamilies;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
import studio.goodlabs.kafka.kestrel.domain.assertion.LeaderEpochReport;
final class LeaderEpochReports {
    private static LeaderEpochReport.Capture capture(String actor,RemoteProto.ActorLeaderEpochCapture c){if(!c.hasBroker() || !c.hasEpoch())throw invalid("missing epoch capture fields");return new LeaderEpochReport.Capture(actor,ActionRefs.idOf(c.getAction()),c.getTopic(),c.getPartition(),c.getBroker(),c.getEpoch(),c.getTopicId());}
    private static LeaderEpochReport.Result result(RemoteProto.EpochEndOffsetResult r) {
        if(!r.hasErrorCode() || !r.hasEpoch() || !r.hasEndOffset())throw invalid("missing epoch lookup result fields");
        return new LeaderEpochReport.Result(r.getErrorCode(),r.getEpoch(),r.getEndOffset());
    }
    private static LeaderEpochReport.Query query(String actor,RemoteProto.ActorEpochEndOffsetObservation r) {
        if(!r.hasCurrentEpoch() || !r.hasRequestedEpoch() || !r.hasSelected() || !r.hasDirect())throw invalid("missing epoch lookup fields");
        return new LeaderEpochReport.Query(actor,ActionRefs.idOf(r.getAction()),r.getCurrentEpoch(),r.getRequestedEpoch(),result(r.getSelected()),result(r.getDirect()));
    }
    static void validate(RemoteProto.ActorWorkload workload,RemoteProto.ActorObservation observation){
        ReportActions.admit(()->ActorReceiptFamilies.leaderEpoch(workload.getTopic(),ReportActions.select(workload,a->a.hasCaptureLeaderEpoch() && a.getCaptureLeaderEpoch().getActor().equals(observation.getActor()) || a.hasEpochEndOffset() && a.getEpochEndOffset().getActor().equals(observation.getActor())),observation.getLeaderEpochsList().stream().map(r->capture(observation.getActor(),r)).toList(),observation.getEpochEndOffsetsList().stream().map(r->query(observation.getActor(),r)).toList()));
    }
    static Optional<LeaderEpochReport> domain(RemoteProto.ActorCompletionReport r){
        var captures=new ArrayList<LeaderEpochReport.Capture>();var queries=new ArrayList<LeaderEpochReport.Query>();
        for(var a:r.getActorsList()){for(var c:a.getLeaderEpochsList())captures.add(capture(a.getActor(),c));for(var q:a.getEpochEndOffsetsList())queries.add(query(a.getActor(),q));}
        return captures.isEmpty()&&queries.isEmpty()?Optional.empty():Optional.of(new LeaderEpochReport(captures,queries));
    }
    private static RuntimeException invalid(String message){return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,message);}
}
