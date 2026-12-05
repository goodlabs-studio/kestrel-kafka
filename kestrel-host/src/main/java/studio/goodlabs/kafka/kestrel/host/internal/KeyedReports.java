// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.host.internal;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.KeyedBatchReport;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
final class KeyedReports {
    private static KeyedBatchReport.Receipt receipt(String actor,RemoteProto.ActorKeyedBatchObservation r){
        if(r.getRecordsList().stream().anyMatch(v->!v.hasOffset()))throw invalid("missing keyed offset");
        try{return new KeyedBatchReport.Receipt(actor,r.getActionOrdinal(),r.getRecordsList().stream().map(v->new KeyedBatchReport.Record(v.getPartition(),v.getOffset(),v.getKey(),v.getValue())).toList());}catch(IllegalArgumentException e){throw invalid(e.getMessage());}
    }
    static Optional<KeyedBatchReport> domain(RemoteProto.ActorCompletionReport report){var all=new ArrayList<KeyedBatchReport.Receipt>();for(var a:report.getActorsList())for(var r:a.getKeyedBatchesList())all.add(receipt(a.getActor(),r));return all.isEmpty()?Optional.empty():Optional.of(new KeyedBatchReport(all));}
    static void validate(RemoteProto.ActorWorkload plan,RemoteProto.ActorCompletionReport report){
        var remaining=new HashMap<Integer,KeyedBatchReport.Receipt>();for(var a:report.getActorsList())for(var r:a.getKeyedBatchesList())if(remaining.put(r.getActionOrdinal(),receipt(a.getActor(),r))!=null)throw invalid("duplicate keyed action receipt");
        var produced=new HashMap<Integer,KeyedBatchReport.Receipt>();
        for(int i=0;i<plan.getActionsCount();i++){
            var action=plan.getActions(i);int ordinal=i+1;
            if(action.hasProduceKeyed()){
                var expected=action.getProduceKeyed();var actual=remaining.remove(ordinal);if(actual==null || !actual.actor().equals(expected.getActor()))throw invalid("missing keyed Produce receipt");var records=actual.records();int n=records.size(),batch=expected.getBatchSize();
                if(batch<=0 || n%batch!=0 || n>expected.getRecordsCount() || expected.getRequiredPartitionsCount()==0 && n!=expected.getRecordsCount())throw invalid("keyed batch length differs");
                var visited=new HashSet<Integer>();for(int j=0;j<n;j++){var a=records.get(j);var e=expected.getRecords(j);if(a.partition()>=expected.getPartitionLimit() || !a.key().equals(e.getKey()) || !a.value().equals(e.getValue()))throw invalid("keyed record differs");visited.add(a.partition());if(expected.getRequiredPartitionsCount()!=0 && (j+1)%batch==0 && j+1<n && visited.containsAll(expected.getRequiredPartitionsList()))throw invalid("continued after completing keyed coverage");}
                if(!visited.containsAll(expected.getRequiredPartitionsList()))throw invalid("missing required keyed destinations");produced.put(ordinal,actual);
            } else if(action.hasPollProduced()){
                var expected=action.getPollProduced();var actual=remaining.remove(ordinal);var prior=produced.get(expected.getProduceOrdinal());
                if(actual==null || prior==null || !actual.actor().equals(expected.getActor()) || !prior.actor().equals(expected.getProducer()) || !new HashSet<>(actual.records()).equals(new HashSet<>(prior.records())))throw invalid("consumer keyed delivery differs from prior actual acknowledgements");
                var positions=new HashMap<Integer,Long>();for(var r:actual.records()){var previous=positions.put(r.partition(),r.offset());if(previous!=null && previous>=r.offset())throw invalid("out-of-order keyed delivery");}
            }
        }
        if(!remaining.isEmpty())throw invalid("unexpected keyed receipts");
    }
    private static RuntimeException invalid(String message){return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,message);}
}
