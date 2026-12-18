// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs;
import studio.goodlabs.kafka.kestrel.definition.internal.ActorWorkloadCodec;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReceiptFamilies;
import studio.goodlabs.kafka.kestrel.domain.assertion.BatchOffsetFetchReport;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

final class BatchOffsetReports {
    private BatchOffsetReports(){}
    private static BatchOffsetFetchReport.Receipt receipt(String actor,RemoteProto.ActorBatchOffsetObservation r) {
        return new BatchOffsetFetchReport.Receipt(actor,ActionRefs.idOf(r.getAction()),r.getGroupsList().stream().map(ActorWorkloadCodec::groupOffset).toList());
    }
    static void validate(RemoteProto.ActorWorkload workload,RemoteProto.ActorObservation actor){
        ReportActions.admit(()->ActorReceiptFamilies.batchOffsets(ReportActions.select(workload,a->a.hasBatchOffsetFetch() && a.getBatchOffsetFetch().getActor().equals(actor.getActor())),actor.getBatchOffsetsList().stream().map(r->receipt(actor.getActor(),r)).toList()));
    }
    static Optional<BatchOffsetFetchReport> domain(RemoteProto.ActorCompletionReport report){
        var receipts=new ArrayList<BatchOffsetFetchReport.Receipt>();
        for(var actor:report.getActorsList())for(var x:actor.getBatchOffsetsList())receipts.add(receipt(actor.getActor(),x));
        return receipts.isEmpty()?Optional.empty():Optional.of(new BatchOffsetFetchReport(receipts));
    }
}
