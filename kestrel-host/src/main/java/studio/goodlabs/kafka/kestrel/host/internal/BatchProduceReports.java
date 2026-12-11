// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;
import studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.BatchProduceReport;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
final class BatchProduceReports {
    private static TopicPartition partition(RemoteProto.TopicPartitionRef p){return new TopicPartition(p.getTopic(),p.getPartition());}
    private static BatchProduceReport.Receipt receipt(String actor,RemoteProto.ActorBatchProduceObservation r){var errors=new HashMap<TopicPartition,Integer>();for(var e:r.getEntitiesList())if(!e.hasPartition() || !e.hasErrorCode() || errors.put(partition(e.getPartition()),e.getErrorCode())!=null)throw invalid("invalid or duplicate batch Produce entity");return new BatchProduceReport.Receipt(actor,ActionRefs.idOf(r.getAction()),errors);}
    static void validate(RemoteProto.ActorWorkload plan,RemoteProto.ActorObservation observed){
        var wanted=new HashMap<studio.goodlabs.kafka.kestrel.domain.identity.ActionId,RemoteProto.ActorWireBatchProduce>();for(int i=0;i<plan.getActionsCount();i++){var a=plan.getActions(i);if(a.hasWireBatchProduce() && a.getWireBatchProduce().getActor().equals(observed.getActor()))wanted.put(ReportActions.planId(plan,i),a.getWireBatchProduce());}
        for(var r:observed.getBatchProducesList()){var a=wanted.remove(ActionRefs.idOf(r.getAction()));if(a==null)throw invalid("unexpected batch Produce receipt");try{var entities=a.getEntitiesList().stream().map(e->new studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.ProduceEntity(partition(e.getPartition()),e.getValue(),Set.copyOf(e.getErrorsList()))).toList();studio.goodlabs.kafka.kestrel.domain.scenario.ActorReportContract.validateBatchProduce(a.getActor(),entities,receipt(observed.getActor(),r));}catch(IllegalArgumentException bad){throw invalid("batch Produce result differs from declared entity verdicts");}}
        if(!wanted.isEmpty())throw invalid("missing batch Produce receipt");
    }
    static Optional<BatchProduceReport> domain(RemoteProto.ActorCompletionReport report){var all=new ArrayList<BatchProduceReport.Receipt>();for(var a:report.getActorsList())for(var r:a.getBatchProducesList())all.add(receipt(a.getActor(),r));return all.isEmpty()?Optional.empty():Optional.of(new BatchProduceReport(all));}
    private static RuntimeException invalid(String message){return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,message);}
}
