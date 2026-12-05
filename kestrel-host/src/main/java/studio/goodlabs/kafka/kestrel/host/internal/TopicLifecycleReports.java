// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.MetadataTopologyReport;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/** Validate action-specific discovery reports; only actual identity-bearing success is exposed as a claim. */
final class TopicLifecycleReports {
    private TopicLifecycleReports() {}
    static void validate(RemoteProto.ActorWorkload workload,RemoteProto.ActorObservation observation){
        var expected=new HashMap<Integer,RemoteProto.ActorAwaitDiscovery>();
        for(int i=0;i<workload.getActionsCount();i++){
            var a=workload.getActions(i);if(a.hasAwaitDiscovery() && a.getAwaitDiscovery().getActor().equals(observation.getActor()))expected.put(i+1,a.getAwaitDiscovery());
        }
        for(var r:observation.getDiscoveryList()){
            var a=expected.remove(r.getActionOrdinal());
            if(a==null || r.getMetadataReads()<=0 || r.hasPendingProduce()!=a.getRequirePendingProduce() || a.getRequirePendingProduce() && !r.getPendingProduce())throw invalid("missing or contradictory native discovery receipt");
        }
        if(!expected.isEmpty())throw invalid("missing native discovery receipt");
        for(var m:observation.getWireMetadataList())if(!m.getTopicId().isEmpty()){
            if(!m.getTopicId().matches("[0-9a-f]{32}") || m.getTopicId().equals("00000000000000000000000000000000") || m.getTopicError()!=0 || m.getPartitionsCount()==0 || m.getActionOrdinal()<=0 || m.getActionOrdinal()>workload.getActionsCount() || !workload.getActions(m.getActionOrdinal()-1).hasWireMetadata() || workload.getActions(m.getActionOrdinal()-1).getWireMetadata().getVersion()<10)throw invalid("invalid Metadata identity observation");
        }
    }
    static Optional<MetadataTopologyReport> domain(RemoteProto.ActorCompletionReport report){
        var receipts=new ArrayList<MetadataTopologyReport.Receipt>();
        for(var a:report.getActorsList())for(var m:a.getWireMetadataList())if(m.getTopicError()==0 && !m.getTopicId().isEmpty())receipts.add(new MetadataTopologyReport.Receipt(a.getActor(),m.getActionOrdinal(),m.getTopic(),m.getTopicId(),m.getPartitionsList().stream().map(p->new MetadataTopologyReport.Partition(p.getPartition(),p.getLeader())).toList()));
        return receipts.isEmpty()?Optional.empty():Optional.of(new MetadataTopologyReport(receipts));
    }
    private static RuntimeException invalid(String message){return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,message);}
}
