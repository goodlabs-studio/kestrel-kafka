// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;
import java.util.*;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
final class ScopedTopicReports {
    static final String FEATURE="scenario.scoped-topic-exchange.v1";
    static Map<String,Integer> verdicts(List<RemoteProto.ScopedTopicVerdict> list){var result=new TreeMap<String,Integer>();for(var v:list)if(!v.hasErrorCode()||v.getTopic().isBlank()||v.getErrorCode()<0||v.getErrorCode()>Short.MAX_VALUE||result.put(v.getTopic(),v.getErrorCode())!=null)throw invalid();return result;}
    static List<RemoteProto.ScopedTopicVerdict> wire(Map<String,Integer> values){return new TreeMap<>(values).entrySet().stream().map(e->RemoteProto.ScopedTopicVerdict.newBuilder().setTopic(e.getKey()).setErrorCode(e.getValue()).build()).toList();}
    static ScopedTopicReport.Receipt receipt(String actor,RemoteProto.ActorScopedTopicReceipt r){return new ScopedTopicReport.Receipt(actor,r.getActionOrdinal(),verdicts(r.getMetadataList()),verdicts(r.getProduceList()));}
    static void validate(RemoteProto.ActorWorkload plan,RemoteProto.ActorObservation owner){
        var expected=new HashMap<Integer,studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.ScopedTopicExchange>();
        try {
            for(int i=0;i<plan.getActionsCount();i++) { var a=plan.getActions(i); if(a.hasScopedTopicExchange()&&a.getScopedTopicExchange().getActor().equals(owner.getActor())) {
                var x=a.getScopedTopicExchange(); expected.put(i+1,new studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.ScopedTopicExchange(x.getActor(),x.getValuesMap(),x.getMetadataTimeoutMillis(),x.getTimeoutMillis()));
            }}
            for(var r:owner.getScopedTopicReceiptsList()) {var action=expected.remove(r.getActionOrdinal()); if(action==null)throw invalid(); studio.goodlabs.kafka.kestrel.domain.scenario.ActorReportContract.validateScoped(action,receipt(owner.getActor(),r));}
            if(!expected.isEmpty())throw invalid();
        } catch(IllegalArgumentException bad){throw invalid();}
    }
    static Optional<ScopedTopicReport> domain(RemoteProto.ActorCompletionReport report){var receipts=new ArrayList<ScopedTopicReport.Receipt>();for(var a:report.getActorsList())for(var r:a.getScopedTopicReceiptsList())receipts.add(receipt(a.getActor(),r));return receipts.isEmpty()?Optional.empty():Optional.of(new ScopedTopicReport(receipts));}
    private static RuntimeException invalid(){return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,"invalid scoped topic receipt");}
}
