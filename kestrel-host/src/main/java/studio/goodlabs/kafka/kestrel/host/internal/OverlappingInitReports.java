// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;
import java.util.*;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
import studio.goodlabs.kafka.kestrel.domain.assertion.OverlappingInitReport;
final class OverlappingInitReports {
    static final String FEATURE="scenario.overlapping-init.v1";
    static boolean typedAction(RemoteProto.ActorAction a){return a.hasStartTransactionInit()||a.hasAwaitTransactionInit()||a.hasProbeSupersededTransaction();}
    private static OverlappingInitReport.Init init(String actor,RemoteProto.ActorTransactionInitReceipt r){if(!r.hasErrorCode())throw invalid();return new OverlappingInitReport.Init(actor,r.getActionOrdinal(),r.getStartOrdinal(),r.getErrorCode(),r.hasProducerId()?OptionalLong.of(r.getProducerId()):OptionalLong.empty(),r.hasEpoch()?OptionalInt.of(r.getEpoch()):OptionalInt.empty());}
    private static OverlappingInitReport.Probe probe(String actor,RemoteProto.ActorSupersededTransactionReceipt r){return new OverlappingInitReport.Probe(actor,r.getActionOrdinal(),r.getCodesList());}
    static void validate(RemoteProto.ActorWorkload plan,RemoteProto.ActorObservation owner){
        var expected=new HashMap<Integer,RemoteProto.ActorAwaitTransactionInit>();var probes=new HashSet<Integer>();for(int i=0;i<plan.getActionsCount();i++){var a=plan.getActions(i);if(a.hasAwaitTransactionInit()&&a.getAwaitTransactionInit().getActor().equals(owner.getActor()))expected.put(i+1,a.getAwaitTransactionInit());if(a.hasProbeSupersededTransaction()&&a.getProbeSupersededTransaction().getActor().equals(owner.getActor()))probes.add(i+1);}
        OverlappingInitReport.Init last=null;for(var r:owner.getTransactionInitReceiptsList()){var a=expected.remove(r.getActionOrdinal());if(a==null||r.getStartOrdinal()!=a.getStartOrdinal())throw invalid();try{last=init(owner.getActor(),r);}catch(IllegalArgumentException bad){throw invalid();}if(a.getRequireSuccess()&&last.error()!=0)throw invalid();}
        for(var r:owner.getSupersededTransactionReceiptsList()){if(!probes.remove(r.getActionOrdinal())||last==null||r.getActionOrdinal()<=last.ordinal())throw invalid();try{var p=probe(owner.getActor(),r);if((last.error()==0)!=!p.codes().isEmpty())throw invalid();}catch(IllegalArgumentException bad){throw invalid();}}
        if(!expected.isEmpty()||!probes.isEmpty())throw invalid();
    }
    static Optional<OverlappingInitReport> domain(RemoteProto.ActorCompletionReport report){var inits=new ArrayList<OverlappingInitReport.Init>();var probes=new ArrayList<OverlappingInitReport.Probe>();for(var a:report.getActorsList()){for(var r:a.getTransactionInitReceiptsList())inits.add(init(a.getActor(),r));for(var r:a.getSupersededTransactionReceiptsList())probes.add(probe(a.getActor(),r));}return inits.isEmpty()&&probes.isEmpty()?Optional.empty():Optional.of(new OverlappingInitReport(inits,probes));}
    private static RuntimeException invalid(){return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,"overlapping init receipt differs from declared action");}
}
