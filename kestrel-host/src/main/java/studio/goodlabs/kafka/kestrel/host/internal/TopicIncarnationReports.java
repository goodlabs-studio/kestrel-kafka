// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs;
import java.util.*;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
import studio.goodlabs.kafka.kestrel.domain.assertion.TopicIdFetchReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolExchangeReport;
import studio.goodlabs.kafka.kestrel.domain.scenario.TopicIdFetchAdmission;

final class TopicIncarnationReports {
    static final String FEATURE="scenario.topic-incarnation.v1";
    static boolean typedAction(RemoteProto.ActorAction a){return a.hasWirePartitionRead() && a.getWirePartitionRead().getVersion()==13 || a.hasPollRecords() && a.getPollRecords().getPositionsOnly();}
    static void validate(RemoteProto.ActorWorkload plan,RemoteProto.ActorCompletionReport report){
        ReportActions.admit(()->TopicIdFetchAdmission.validate(plan.getTopic(),ReportActions.select(plan,a->a.hasWireMetadata() || a.hasWirePartitionRead()),domain(report).map(TopicIdFetchReport::receipts).orElse(List.of()),ProtocolExchangeReports.domain(plan,report).map(ProtocolExchangeReport::receipts).orElse(List.of()).stream().filter(ProtocolExchangeReport.Metadata.class::isInstance).map(ProtocolExchangeReport.Metadata.class::cast).toList()));
    }
    static Optional<TopicIdFetchReport> domain(RemoteProto.ActorCompletionReport report){
        var receipts=new ArrayList<TopicIdFetchReport.Receipt>();
        for(var a:report.getActorsList())for(var r:a.getWireFetchesList()){
            if(!r.hasErrorCode() || r.hasHighWatermark()!=r.hasRecordBytes() || !r.hasHighWatermark() && !r.getMatchedToken().isEmpty())throw new IllegalArgumentException("missing or foreign Fetch field");
            var extent=r.hasHighWatermark()?Optional.of(new TopicIdFetchReport.Extent(r.getHighWatermark(),r.getRecordBytes(),r.getMatchedToken())):Optional.<TopicIdFetchReport.Extent>empty();
            receipts.add(new TopicIdFetchReport.Receipt(a.getActor(),ActionRefs.idOf(r.getAction()),r.getPartition(),HexFormat.of().formatHex(r.getTopicId().toByteArray()),r.getErrorCode(),extent));
        }
        return receipts.isEmpty()?Optional.empty():Optional.of(new TopicIdFetchReport(receipts));
    }
}
