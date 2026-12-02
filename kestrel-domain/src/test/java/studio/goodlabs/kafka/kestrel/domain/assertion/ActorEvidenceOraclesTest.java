// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.assertion;

import org.junit.jupiter.api.Test;
import java.time.Instant;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static org.junit.jupiter.api.Assertions.*;

class ActorEvidenceOraclesTest {
    private static final TopicPartition T0=new TopicPartition("t",0);
    private static final PartitionReference P0=new PartitionReference(new TopicReference.Resolved("t"),0);
    private static StateSnapshot witness(StateQuery query, StateValue value,long frontier) {
        return new StateSnapshot(query,new StateAnswer.Present(value),OptionalLong.of(frontier),ConsistencyGuarantee.AT_LEAST_FRONTIER,"test");
    }
    private static StateSnapshot topology(int coordinator,long frontier) {
        return witness(new StateQuery.Topology(Set.of(),Set.of("g")),new StateValue.TopologyValue(List.of(0,1),List.of(),List.of(new StateValue.GroupCoordinator("g",coordinator))),frontier);
    }
    private static StateValue.GroupMemberState member(String id,Integer... partitions) {
        return new StateValue.GroupMemberState(id,Optional.empty(),Map.of("t",Set.of(partitions)));
    }
    private static StateSnapshot group(long epoch,long frontier,StateValue.GroupMemberState... members) {
        return witness(new StateQuery.GroupState("g"),new StateValue.GroupStateValue("g",true,"Stable",epoch,List.of(members),Optional.of("classic")),frontier);
    }
    private static ScenarioEvent.RequestObserved request(long sequence,int api,int broker,List<PartitionReference> partitions,boolean truncated,RequestDetails details) {
        Optional<GroupMember> group=Set.of(11,12,14).contains(api)?Optional.of(new GroupMember("g",Optional.of("m1"),Optional.empty(),OptionalInt.of(2))):Optional.empty();
        return new ScenarioEvent.RequestObserved(new EventId("e"+sequence),sequence,Instant.EPOCH,new RequestId("r"+sequence),KafkaApiKey.of(api),(short)3,broker,partitions,truncated,
                Optional.empty(),Optional.empty(),group,OptionalInt.empty(),false,Optional.empty(),details,Optional.empty());
    }
    private static List<ScenarioEvent> churn() {
        return List.of(request(1,13,0,List.of(),false,RequestDetails.ofGroups(new RequestGroups(List.of("g"),false))),
                request(2,11,0,List.of(),false,RequestDetails.NONE),request(3,14,0,List.of(),false,RequestDetails.NONE));
    }
    private static Evidence churnEvidence(List<ScenarioEvent> trace,StateSnapshot after,int finalCoordinator) {
        return new Evidence(trace,Map.of("start",topology(0,0),"split",group(1,0,member("m1",0),member("m2",1)),"after",after,"end",topology(finalCoordinator,trace.size())),Optional.empty());
    }
    @Test void explicitLeaveMustBeFollowedByJoinAndSyncOnTheRetainedCoordinator() {
        var oracle=new GroupChurnOracle("g","t",2,"start","split","after","end",true);
        assertTrue(oracle.evaluate(churnEvidence(churn(),group(2,3,member("m1",0,1)),0)).passed());
        assertFalse(oracle.evaluate(churnEvidence(churn(),group(2,3,member("m3",0,1)),0)).passed());
        assertFalse(oracle.evaluate(churnEvidence(churn(),group(2,3,member("m1",0,1)),1)).passed());
        var wrong=new ArrayList<>(churn());wrong.set(1,request(2,11,1,List.of(),false,RequestDetails.NONE));
        assertFalse(oracle.evaluate(churnEvidence(wrong,group(2,3,member("m1",0,1)),0)).passed());
        var reordered=List.<ScenarioEvent>of(request(1,11,0,List.of(),false,RequestDetails.NONE),request(2,13,0,List.of(),false,RequestDetails.ofGroups(new RequestGroups(List.of("g"),false))),request(3,14,0,List.of(),false,RequestDetails.NONE));
        assertFalse(oracle.evaluate(churnEvidence(reordered,group(2,3,member("m1",0,1)),0)).passed());
    }
    @Test void missingCoordinatorKeysCannotProveNoRediscovery() {
        var oracle=new GroupChurnOracle("g","t",2,"start","split","after","end",true);
        var trace=new ArrayList<>(churn());trace.add(request(4,10,0,List.of(),false,RequestDetails.NONE));
        assertThrows(AssertionEvidenceException.class,()->oracle.evaluate(churnEvidence(trace,group(2,3,member("m1",0,1)),0)));
        trace.set(3,request(4,10,0,List.of(),false,RequestDetails.ofCoordinatorKeys(new CoordinatorKeys(OptionalInt.of(0),List.of("g"),false))));
        assertFalse(oracle.evaluate(churnEvidence(trace,group(2,3,member("m1",0,1)),0)).passed());
    }
    @Test void groupTrafficCountsShortApiKeysAndRejectsWrongRoutesAndMissingTraffic() {
        var oracle=new GroupTrafficOracle("g","start","end",List.of(
                new GroupTrafficOracle.Expected(11,1,1,"start",Set.of()),
                new GroupTrafficOracle.Expected(14,1,1,"start",Set.of())),List.of(11,14),false);
        var join=request(1,11,0,List.of(),false,RequestDetails.NONE);
        var sync=request(2,14,0,List.of(),false,RequestDetails.NONE);
        var witnesses=Map.of("start",topology(0,0),"end",topology(0,2));
        assertTrue(oracle.evaluate(new Evidence(List.of(join,sync),witnesses,Optional.empty())).passed());
        assertFalse(oracle.evaluate(new Evidence(List.of(join,request(2,14,1,List.of(),false,RequestDetails.NONE)),witnesses,Optional.empty())).passed());
        assertFalse(oracle.evaluate(new Evidence(List.of(join),Map.of("start",topology(0,0),"end",topology(0,1)),Optional.empty())).passed());
    }
    private static Evidence partitionEvidence(List<ScenarioEvent> trace) {
        var query=new StateQuery.PartitionOffsets(Set.of(T0));var value=new StateValue.PartitionOffsetsValue(Map.of(T0,new StateValue.PartitionOffset(0,1,OptionalLong.empty())));
        return new Evidence(trace,Map.of("before",witness(query,value,0),"after",witness(query,value,trace.size())),Optional.empty());
    }
    @Test void windowCountDoesNotAcceptTruncatedAttributionOrExtraRetry() {
        var oracle=new PartitionRequestWindowOracle(KafkaApiKey.of(0),T0,"before","after",1,1);
        var produce=request(1,0,0,List.of(P0),false,RequestDetails.NONE);
        assertTrue(oracle.evaluate(partitionEvidence(List.of(produce))).passed());
        assertFalse(oracle.evaluate(partitionEvidence(List.of(produce,request(2,0,0,List.of(P0),false,RequestDetails.NONE)))).passed());
        assertThrows(AssertionEvidenceException.class,()->oracle.evaluate(partitionEvidence(List.of(request(1,0,0,List.of(P0),true,RequestDetails.NONE)))));
    }
    private static ScenarioEvent.RequestObserved txnRequest(long sequence,int api,int version,String txn,RequestDetails details) {
        return new ScenarioEvent.RequestObserved(new EventId("e"+sequence),sequence,Instant.EPOCH,new RequestId("r"+sequence),KafkaApiKey.of(api),(short)version,0,
                api==0?List.of(P0):List.of(),false,api==10?Optional.empty():Optional.of(new ProducerIdentity(1,(short)0,Optional.of(txn),List.of(),false)),
                Optional.empty(),Optional.empty(),OptionalInt.empty(),false,Optional.empty(),details,Optional.empty());
    }
    @Test void transactionProtocolRequiresActualOrderIntentAndVersions() {
        var oracle=new TransactionProtocolOracle("txn",T0,"","before","after",true,true,true,false);
        var trace=new ArrayList<ScenarioEvent>(List.of(
                txnRequest(1,10,3,"txn",RequestDetails.ofCoordinatorKeys(new CoordinatorKeys(OptionalInt.of(1),List.of("txn"),false))),
                txnRequest(2,22,5,"txn",RequestDetails.NONE),txnRequest(3,0,12,"txn",RequestDetails.NONE),txnRequest(4,26,5,"txn",RequestDetails.ofEndTxn(true))));
        assertTrue(oracle.evaluate(partitionEvidence(trace)).passed());
        trace.set(3,txnRequest(4,26,5,"txn",RequestDetails.ofEndTxn(false)));
        assertFalse(oracle.evaluate(partitionEvidence(trace)).passed());
        trace.set(3,txnRequest(4,26,5,"txn",RequestDetails.NONE));
        assertThrows(AssertionEvidenceException.class,()->oracle.evaluate(partitionEvidence(trace)));
        trace.set(3,txnRequest(4,26,5,"txn",RequestDetails.ofEndTxn(true)));
        trace.set(2,txnRequest(3,0,11,"txn",RequestDetails.NONE));
        assertFalse(oracle.evaluate(partitionEvidence(trace)).passed());
        trace.set(2,txnRequest(3,24,3,"txn",RequestDetails.NONE));
        assertFalse(oracle.evaluate(partitionEvidence(trace)).passed());
    }
}
