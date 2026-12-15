// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs;
import studio.goodlabs.kafka.kestrel.definition.internal.ActorWorkloadCodec;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.PartitionedOffsetReport;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReceiptFamilies;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/** The receipts of the multi-partition group offset requests a consumer's binding performed, admitted against the plan and handed to the oracle that judges them. */
final class PartitionedOffsetReports {
    private PartitionedOffsetReports(){}
    private static PartitionedOffsetReport.Receipt receipt(String actor,RemoteProto.ActorPartitionedOffsetObservation r) {
        return new PartitionedOffsetReport.Receipt(actor,ActionRefs.idOf(r.getAction()),r.getTopic(),r.getResultsList().stream().map(ActorWorkloadCodec::partitionOffset).toList());
    }
    static void validate(RemoteProto.ActorWorkload workload,RemoteProto.ActorObservation actor){
        ReportActions.admit(()->ActorReceiptFamilies.partitionedOffsets(workload.getTopic(),ReportActions.select(workload,a->(a.hasPartitionedOffsetCommit() && a.getPartitionedOffsetCommit().getActor().equals(actor.getActor()))
                || (a.hasPartitionedOffsetFetch() && a.getPartitionedOffsetFetch().getActor().equals(actor.getActor()))),actor.getPartitionedOffsetsList().stream().map(r->receipt(actor.getActor(),r)).toList()));
    }
    static Optional<PartitionedOffsetReport> domain(RemoteProto.ActorCompletionReport report){
        var receipts=new ArrayList<PartitionedOffsetReport.Receipt>();
        for(var actor:report.getActorsList())for(var x:actor.getPartitionedOffsetsList())receipts.add(receipt(actor.getActor(),x));
        return receipts.isEmpty()?Optional.empty():Optional.of(new PartitionedOffsetReport(receipts));
    }
}
