// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.assertion;

import org.junit.jupiter.api.Test;
import java.time.Instant;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static org.junit.jupiter.api.Assertions.*;

class TransactionCoordinatorRecoveryOracleTest {
    private static final RuleId RULE=new RuleId("move");
    private static final PartitionReference P=new PartitionReference(new TopicReference.Resolved("orders"),0);
    private static final TransactionCoordinatorRecoveryOracle O=new TransactionCoordinatorRecoveryOracle("same","before","moved","after",RULE);
    private static EventId id(long n){return new EventId("e"+n);}
    private static RequestId req(long n){return new RequestId("r"+n);}
    private static ScenarioEvent.RequestObserved request(long n,int api,int broker,String txn,boolean commit,boolean truncated,int version){
        return new ScenarioEvent.RequestObserved(id(n),n,Instant.EPOCH,req(n),KafkaApiKey.of(api),(short)version,broker,api==24?List.of(P):List.of(),truncated,Optional.of(new ProducerIdentity(42,(short)1,Optional.of(txn),List.of(),false)),Optional.empty(),Optional.empty(),OptionalInt.empty(),false,Optional.empty(),OptionalInt.empty(),api==26?RequestDetails.ofEndTxn(commit):RequestDetails.NONE,Optional.empty());
    }
    private static ScenarioEvent.ResponseWritten answer(long n,long request,int code,boolean enrollment,boolean truncated){
        return new ScenarioEvent.ResponseWritten(id(n),n,Instant.EPOCH,req(request),Optional.empty(),Optional.of(new ResponseErrors(enrollment?Optional.empty():Optional.of(KafkaErrorCode.of(code)),enrollment?List.of(new ResponseErrors.EntityError(new ResponseErrors.Entity.Partition(P),KafkaErrorCode.of(code),Optional.empty())):List.of(),truncated)),OptionalInt.empty(),Optional.empty(),Optional.of(id(request)));
    }
    private static ScenarioEvent.FaultApplied trigger(String action){return new ScenarioEvent.FaultApplied(id(2),2,Instant.EPOCH,RULE,req(1),RequestPhase.BEFORE_APPLY,action,Optional.of(id(1)));}
    private static List<ScenarioEvent> trace(){return new ArrayList<>(List.of(request(1,24,0,"same",false,false,3),trigger("apply-mutation"),answer(3,1,16,true,false),request(4,24,1,"same",false,false,3),answer(5,4,0,true,false),request(6,26,1,"same",true,false,3),answer(7,6,0,false,false)));}
    private static StateSnapshot state(int txn,int group,long frontier){
        return new StateSnapshot(new StateQuery.Topology(Set.of(),Set.of("same"),Set.of("same")),new StateAnswer.Present(new StateValue.TopologyValue(List.of(0,1),List.of(),List.of(new StateValue.GroupCoordinator("same",group)),List.of(new StateValue.TransactionCoordinator("same",txn)))),OptionalLong.of(frontier),ConsistencyGuarantee.AT_LEAST_FRONTIER,"test");
    }
    private static Evidence evidence(List<ScenarioEvent> t,int moved,int after){return new Evidence(t,Map.of("before",state(0,1,0),"moved",state(moved,0,3),"after",state(after,0,7)),Optional.empty());}
    @Test void requiresActualTransactionalNamespaceAndOrderedRecovery(){
        assertTrue(O.evaluate(evidence(trace(),1,1)).passed());
        assertFalse(O.evaluate(evidence(trace(),0,0)).passed());
        assertFalse(O.evaluate(evidence(trace(),0,1)).passed());
        var t=trace();t.set(0,request(1,24,0,"other",false,false,3));assertFalse(O.evaluate(evidence(t,1,1)).passed());
        t=trace();t.set(1,trigger("return-error"));assertFalse(O.evaluate(evidence(t,1,1)).passed());
        t=trace();t.set(2,answer(3,1,0,true,false));assertFalse(O.evaluate(evidence(t,1,1)).passed());
        t=trace();t.set(3,request(4,24,0,"same",false,false,3));assertFalse(O.evaluate(evidence(t,1,1)).passed());
        t=trace();t.set(5,request(6,26,1,"same",false,false,3));assertFalse(O.evaluate(evidence(t,1,1)).passed());
        t=trace();t.set(6,answer(7,6,16,false,false));assertFalse(O.evaluate(evidence(t,1,1)).passed());
        t=trace();t.set(3,request(4,24,1,"same",false,false,4));assertFalse(O.evaluate(evidence(t,1,1)).passed());
    }
    @Test void missingOrTruncatedEvidenceCannotPass(){
        var t=trace();t.set(0,request(1,24,0,"same",false,true,3));assertThrows(AssertionEvidenceException.class,()->O.evaluate(evidence(t,1,1)));
        var r=trace();r.set(2,answer(3,1,16,true,true));assertThrows(AssertionEvidenceException.class,()->O.evaluate(evidence(r,1,1)));
        var e=evidence(trace(),1,1);var w=new HashMap<>(e.witnesses());w.put("before",new StateSnapshot(new StateQuery.Topology(Set.of(),Set.of("same")),new StateAnswer.Present(new StateValue.TopologyValue(List.of(0,1),List.of(),List.of(new StateValue.GroupCoordinator("same",0)))),OptionalLong.of(0),ConsistencyGuarantee.AT_LEAST_FRONTIER,"test"));assertThrows(AssertionEvidenceException.class,()->O.evaluate(new Evidence(e.trace(),w,Optional.empty())));
        assertThrows(IllegalArgumentException.class,()->new StateSnapshot(new StateQuery.Topology(Set.of(),Set.of(),Set.of("same")),new StateAnswer.Present(new StateValue.TopologyValue(List.of(0,1),List.of(),List.of())),OptionalLong.of(0),ConsistencyGuarantee.AT_LEAST_FRONTIER,"test"));
    }
}
