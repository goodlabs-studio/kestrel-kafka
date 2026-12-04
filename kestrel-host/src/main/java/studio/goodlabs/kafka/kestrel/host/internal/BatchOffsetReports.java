// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.BatchOffsetFetchReport;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

final class BatchOffsetReports {
    private BatchOffsetReports(){}
    static void validate(RemoteProto.ActorWorkload workload,RemoteProto.ActorObservation actor){
        var wanted=new HashMap<Integer,RemoteProto.ActorBatchOffsetFetch>();
        for(int i=0;i<workload.getActionsCount();i++){var a=workload.getActions(i);if(a.hasBatchOffsetFetch() && a.getBatchOffsetFetch().getActor().equals(actor.getActor()))wanted.put(i+1,a.getBatchOffsetFetch());}
        for(var actual:actor.getBatchOffsetsList()){
            var expected=wanted.remove(actual.getActionOrdinal());
            if(expected==null || !expected.getGroupsList().equals(actual.getGroupsList()))throw invalid("missing or contradictory batched OffsetFetch receipt");
            try {actual.getGroupsList().forEach(RemoteActorWorkloads::groupOffset);}catch(IllegalArgumentException ex){throw invalid("invalid batched OffsetFetch receipt");}
        }
        if(!wanted.isEmpty())throw invalid("missing batched OffsetFetch receipts");
    }
    static Optional<BatchOffsetFetchReport> domain(RemoteProto.ActorCompletionReport report){
        var receipts=new ArrayList<BatchOffsetFetchReport.Receipt>();
        for(var actor:report.getActorsList())for(var x:actor.getBatchOffsetsList())receipts.add(new BatchOffsetFetchReport.Receipt(actor.getActor(),x.getActionOrdinal(),x.getGroupsList().stream().map(RemoteActorWorkloads::groupOffset).toList()));
        return receipts.isEmpty()?Optional.empty():Optional.of(new BatchOffsetFetchReport(receipts));
    }
    private static RuntimeException invalid(String msg){return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,msg);}
}
