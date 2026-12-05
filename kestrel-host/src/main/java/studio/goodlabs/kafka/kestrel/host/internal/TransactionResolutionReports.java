// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.TransactionResolutionReport;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
/** Validate complete typed receipts against both the action plan and the prior outcome. */
final class TransactionResolutionReports {
    private static TransactionResolutionReport.Resolution receipt(String actor,RemoteProto.ActorTransactionResolutionObservation r){
        if(!r.hasProduced() || !r.hasCommitAttempted() || !r.hasCommitted() || !r.hasAbortAttempted())throw invalid("missing resolution verdict");
        return new TransactionResolutionReport.Resolution(actor,r.getActionOrdinal(),r.getProduced(),r.getProduceError(),r.getCommitAttempted(),r.getCommitted(),r.getCommitError(),r.getAbortAttempted(),r.getAbortError());
    }
    static void validate(RemoteProto.ActorWorkload plan,RemoteProto.ActorCompletionReport report){
        var resolutions=new HashMap<Integer,RemoteProto.ActorTransactionResolutionObservation>();var recoveries=new HashMap<Integer,RemoteProto.ActorTransactionRecoveryObservation>();var settlement=new HashMap<Integer,Integer>();
        var actions=plan.getActionsList();
        for(int i=0;i<actions.size();i++){var a=actions.get(i);if(a.hasSettleTransaction() && settlement.put(a.getSettleTransaction().getPriorOrdinal(),i+1)!=null)throw invalid("duplicate settlement");}
        for(var actor:report.getActorsList()){
            for(var r:actor.getTransactionResolutionsList()){
                int n=r.getActionOrdinal();if(n<1 || n>actions.size() || !actions.get(n-1).hasResolveTransaction() || resolutions.put(n,r)!=null)throw invalid("unexpected resolution receipt");
                var a=actions.get(n-1).getResolveTransaction();var observed=receipt(actor.getActor(),r);boolean nativeProducer=a.getAbortMillis()!=0;
                if(!a.getActor().equals(actor.getActor()) || observed.produced()!=a.hasLastRecord() || r.getSettlementOrdinal()!=settlement.getOrDefault(n,0) || nativeProducer!=(r.getSettlementOrdinal()!=0) || observed.abortAttempted()!=(nativeProducer && !observed.committed()) || a.getRequireAbort() && !observed.abortError().isEmpty() || nativeProducer && observed.commitAttempted() && !observed.committed() && observed.commitError().isBlank())throw invalid("contradictory resolution policy or settlement");
            }
            for(var r:actor.getTransactionRecoveriesList()){
                int n=r.getActionOrdinal();if(n<1 || n>actions.size() || !actions.get(n-1).hasRecoverTransaction() || recoveries.put(n,r)!=null || !r.hasSkipped() || !r.hasCommitted() || r.getSkipped()==r.getCommitted())throw invalid("unexpected recovery receipt");
                var a=actions.get(n-1).getRecoverTransaction();if(!a.getActor().equals(actor.getActor()) || a.getPriorOrdinal()!=r.getPriorOrdinal())throw invalid("wrong recovery identity");
            }
        }
        for(int i=0;i<actions.size();i++){
            var a=actions.get(i);if(a.hasResolveTransaction() && !resolutions.containsKey(i+1))throw invalid("missing resolution receipt");
            if(a.hasRecoverTransaction()){var r=recoveries.get(i+1);var prior=resolutions.get(a.getRecoverTransaction().getPriorOrdinal());if(r==null || prior==null || r.getSkipped()!=prior.getCommitted())throw invalid("recovery branch disagrees with prior resolution");}
        }
        if(!resolutions.isEmpty()){
            var expected=new HashSet<String>();for(var a:actions)if(a.hasReadValuesWindow() && !a.getReadValuesWindow().getLogWitness().isEmpty() && !expected.add(a.getReadValuesWindow().getLogWitness()))throw invalid("duplicate declared read witness");
            for(var l:report.getLogsList())if(!expected.remove(l.getWitness()))throw invalid("unexpected or duplicate read witness");
            if(!expected.isEmpty())throw invalid("missing read witness: "+expected);
        }
    }
    static Optional<TransactionResolutionReport> domain(RemoteProto.ActorCompletionReport report){var all=new ArrayList<TransactionResolutionReport.Resolution>();for(var a:report.getActorsList())for(var r:a.getTransactionResolutionsList())all.add(receipt(a.getActor(),r));if(all.isEmpty())return Optional.empty();var logs=new HashMap<String,List<String>>();for(var l:report.getLogsList())if(logs.put(l.getWitness(),l.getValuesList())!=null)throw invalid("duplicate read witness");return Optional.of(new TransactionResolutionReport(all,logs));}
    private static RuntimeException invalid(String message){return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,message);}
}
