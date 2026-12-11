// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.NativeProducerIdentityReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProducerOutcomeReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProducerOutcomeReport.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** Shared fixed-scope native Produce, refusal, identity and transactional offset evidence contract. */
public final class ProducerOutcomeAdmission {
    private ProducerOutcomeAdmission(){}
    private static void require(boolean ok,String msg){if(!ok)throw new IllegalArgumentException(msg);}
    public static boolean typedAttempt(ProduceAttempt a){return a.record().partition() instanceof Fixed || a.record().partition() instanceof Bound;}
    public static boolean supports(Action a){return a instanceof ProduceAttempt p && typedAttempt(p) || a instanceof ActorWorkload.FailedCommit || a instanceof StageTransactionalOffset || a instanceof StableOffsetFetch || a instanceof ObserveProducerIdentity;}
    private static <T extends Receipt> T take(Map<ActionId,Receipt> receipts,ActionId i,String actor,Class<T> type){var r=receipts.remove(i);require(type.isInstance(r) && actor.equals(r.actor()),"missing or foreign producer receipt "+i);return type.cast(r);}
    public static void validate(String topic,Map<ActionId,Action> actions,Optional<ProducerOutcomeReport> report,List<NativeProducerIdentityReport.Observation> identities){
        validate(topic,actions,report,identities,Map.of());
    }
    public static void validate(String topic,Map<ActionId,Action> actions,Optional<ProducerOutcomeReport> report,List<NativeProducerIdentityReport.Observation> identities,Map<ActionId,Integer> resolved){
        var remaining=new HashMap<ActionId,Receipt>();for(var r:report.map(ProducerOutcomeReport::receipts).orElse(List.of()))remaining.put(r.action(),r);
        var ids=new HashMap<ActionId,NativeProducerIdentityReport.Observation>();for(var r:identities)require(ids.put(r.action(),r)==null,"duplicate native identity");
        for(var e:new LinkedHashMap<>(actions).entrySet()){
            var i=e.getKey();var action=e.getValue();
            if(action instanceof ProduceAttempt a && typedAttempt(a)){
                var r=take(remaining,i,a.actor(),Attempt.class);require(r.topic().equals(a.topic().isEmpty()?topic:a.topic()) && Objects.equals(r.partition(),a.record().partition() instanceof Fixed f?Integer.valueOf(f.partition()):resolved.get(i)),"wrong Produce topic or partition");
                require(switch(a.outcome()){
                    case SUCCESS -> r.succeeded() && !r.nativeCallback();
                    case CLIENT_FAILURE -> !r.succeeded() && r.nativeCallback();
                    case FAILURE -> !r.succeeded() && !r.nativeCallback();
                    case EITHER -> !r.nativeCallback();
                    case ERROR_CODES -> !r.succeeded() && !r.nativeCallback() && r.kafkaCode().isPresent() && a.errorCodes().contains(r.kafkaCode().getAsInt());
                },"native Produce attempt outcome differs");
            } else if(action instanceof ActorWorkload.FailedCommit a){var r=take(remaining,i,a.actor(),ProducerOutcomeReport.FailedCommit.class);require(r.returnedBeforeDeadline() && (a.expectedError().isEmpty() || a.expectedError().equals(r.kafkaCode())),"invalid native commit refusal");}
            else if(action instanceof StageTransactionalOffset a){var r=take(remaining,i,a.transactionActor(),StagedOffset.class);require(r.groupActor().equals(a.groupActor()) && r.producerId()>=0 && r.producerEpoch()>=0 && r.producerEpoch()<=Short.MAX_VALUE && r.addOffsetsError()==0 && r.txnOffsetCommitError()==0,"invalid staged transactional offset report");}
            else if(action instanceof StableOffsetFetch a){var r=take(remaining,i,a.actor(),StableOffset.class);require(r.topError()==0 && r.partitionError()==a.partitionError() && r.offset().equals(a.offset()) && r.attempts()>0 && (a.retryUnstable() || r.attempts()==1),"invalid stable offset report");}
            else if(action instanceof ObserveProducerIdentity a){var r=ids.remove(i);require(r!=null && r.actor().equals(a.actor()),"missing or foreign native producer identity");}
        }
        require(remaining.isEmpty() && ids.isEmpty(),"foreign producer outcome or identity receipt");
    }
}
