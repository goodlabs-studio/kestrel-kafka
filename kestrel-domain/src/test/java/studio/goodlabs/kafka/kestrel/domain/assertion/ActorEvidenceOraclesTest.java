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
    @Test void groupResponseVerdictRejectsUnknownAttributionAndMissingResponse() {
        var oracle=new GroupTrafficOracle("g","start","end",List.of(new GroupTrafficOracle.Expected(12,1,1,"start",Set.of(0))),List.of(),false);
        var known=request(1,12,0,List.of(),false,RequestDetails.NONE);
        var ambiguous=new ScenarioEvent.RequestObserved(known.eventId(),known.sequence(),known.timestamp(),known.requestId(),known.api(),known.version(),known.broker(),known.partitions(),known.partitionsTruncated(),known.producer(),known.fetchSession(),known.groupMember(),known.requestBytes(),true,Optional.empty(),known.produceAcks(),known.details(),known.causedBy());
        var reply=response(2,1,0);
        var witnesses=Map.of("start",topology(0,0),"end",topology(0,1));
        assertTrue(oracle.evaluate(new Evidence(List.of(known,reply),witnesses,Optional.empty())).passed());
        assertFalse(oracle.evaluate(new Evidence(List.of(known,response(2,1,14)),witnesses,Optional.empty())).passed());
        assertThrows(AssertionEvidenceException.class,()->oracle.evaluate(new Evidence(List.of(ambiguous,reply),witnesses,Optional.empty())));
        assertThrows(AssertionEvidenceException.class,()->oracle.evaluate(new Evidence(List.of(known),witnesses,Optional.empty())));
    }
    @Test void groupLifecycleRequiresJoinBeforeSyncButAllowsOtherInterleavings() {
        var oracle=new GroupTrafficOracle("g","start","end",List.of(
                new GroupTrafficOracle.Expected(11,1,10,"start",Set.of()),new GroupTrafficOracle.Expected(14,1,10,"start",Set.of()),new GroupTrafficOracle.Expected(12,1,10,"start",Set.of())),List.of(),false,true);
        var witnesses=Map.of("start",topology(0,0),"end",topology(0,3));
        var valid=List.<ScenarioEvent>of(request(1,11,0,List.of(),false,RequestDetails.NONE),request(2,12,0,List.of(),false,RequestDetails.NONE),request(3,14,0,List.of(),false,RequestDetails.NONE));
        assertTrue(oracle.evaluate(new Evidence(valid,witnesses,Optional.empty())).passed());
        var reversed=List.<ScenarioEvent>of(request(1,14,0,List.of(),false,RequestDetails.NONE),request(2,12,0,List.of(),false,RequestDetails.NONE),request(3,11,0,List.of(),false,RequestDetails.NONE));
        assertFalse(oracle.evaluate(new Evidence(reversed,witnesses,Optional.empty())).passed());
    }
    @Test void selectedCoordinatorWindowRequiresTrafficOnTheNewRoute() {
        var oracle=new GroupTrafficOracle("g","start","end",List.of(new GroupTrafficOracle.Expected(12,1,10,"end",Set.of(),true)),List.of(),true);
        var witnesses=Map.of("start",topology(0,0),"end",topology(1,2));
        var old=request(1,12,0,List.of(),false,RequestDetails.NONE);
        assertTrue(oracle.evaluate(new Evidence(List.of(old,request(2,12,1,List.of(),false,RequestDetails.NONE)),witnesses,Optional.empty())).passed());
        assertFalse(oracle.evaluate(new Evidence(List.of(old,request(2,12,0,List.of(),false,RequestDetails.NONE)),witnesses,Optional.empty())).passed());
    }
    private static Evidence partitionEvidence(List<ScenarioEvent> trace) {
        var query=new StateQuery.PartitionOffsets(Set.of(T0));var value=new StateValue.PartitionOffsetsValue(Map.of(T0,new StateValue.PartitionOffset(0,1,OptionalLong.empty())));
        return new Evidence(trace,Map.of("before",witness(query,value,0),"after",witness(query,value,trace.size())),Optional.empty());
    }
    @Test void windowCountDoesNotAcceptTruncatedAttributionOrExtraRetry() {
        var oracle=new CountOracle(KafkaApiKey.of(0),CountOracle.Target.REQUESTS,Comparison.EXACTLY,1,"before","after").onPartition(T0);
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
    private static ScenarioEvent.RequestObserved produce(long seq,int broker,long pid,short epoch,int base,int codec) {
        var identity=new ProducerIdentity(pid,epoch,Optional.empty(),List.of(new ProducerIdentity.ProducedBatch(P0,base)),false);
        var detail=RequestDetails.ofProduce(Optional.of(new ProduceCompression(List.of(new ProduceCompression.BatchCodec(P0,codec)),false)));
        return new ScenarioEvent.RequestObserved(new EventId("e"+seq),seq,Instant.EPOCH,new RequestId("r"+seq),KafkaApiKey.of(0),(short)7,broker,List.of(P0),false,Optional.of(identity),Optional.empty(),Optional.empty(),OptionalInt.empty(),false,Optional.empty(),OptionalInt.of(-1),detail,Optional.empty());
    }
    private static ScenarioEvent.ResponseWritten response(long seq,long request,int code) {
        var errors=new ResponseErrors(Optional.empty(),List.of(new ResponseErrors.EntityError(new ResponseErrors.Entity.Partition(P0),KafkaErrorCode.of(code),Optional.empty())),false);
        return new ScenarioEvent.ResponseWritten(new EventId("e"+seq),seq,Instant.EPOCH,new RequestId("r"+request),Optional.of(KafkaErrorCode.of(code)),Optional.of(errors),OptionalInt.empty(),Optional.of(new EventId("e"+request)));
    }
    @Test void partitionTrafficRequiresActualPartitionErrorAndRoute() {
        var oracle=new PartitionTrafficOracle(KafkaApiKey.of(0),T0,"before","after",1,1,OptionalInt.of(0),true,Set.of(10));
        assertTrue(oracle.evaluate(partitionEvidence(List.of(produce(1,0,9,(short)0,1,1),response(2,1,10)))).passed());
        assertFalse(oracle.evaluate(partitionEvidence(List.of(produce(1,1,9,(short)0,1,1),response(2,1,10)))).passed());
        assertFalse(oracle.evaluate(partitionEvidence(List.of(produce(1,0,9,(short)0,1,1),response(2,1,0)))).passed());
        assertFalse(oracle.evaluate(partitionEvidence(List.of(produce(1,0,9,(short)0,1,1)))).passed());
    }
    @Test void brokerSelectionDoesNotConfuseOldErrorWithNewRoute() {
        var oracle=new PartitionTrafficOracle(KafkaApiKey.of(0),T0,"before","after",1,1,OptionalInt.of(0),true,Set.of(6),true);
        var events=List.<ScenarioEvent>of(produce(1,0,9,(short)0,1,1),response(2,1,6),produce(3,1,9,(short)0,1,1),response(4,3,0));
        assertTrue(oracle.evaluate(partitionEvidence(events)).passed());
        var wrong=List.<ScenarioEvent>of(produce(1,0,9,(short)0,1,1),response(2,1,0),produce(3,1,9,(short)0,1,1),response(4,3,6));
        assertFalse(oracle.evaluate(partitionEvidence(wrong)).passed());
    }
    @Test void compressedRetryRequiresMatchingIdentityCodecAndSuccessfulNewRoute() {
        var oracle=new CompressionRetryOracle(T0,"before","after",1,0);
        var events=new ArrayList<ScenarioEvent>(List.of(produce(1,0,9,(short)0,1,1),response(2,1,6),produce(3,1,9,(short)0,1,1),response(4,3,0)));
        assertTrue(oracle.evaluate(partitionEvidence(events)).passed());
        events.set(2,produce(3,1,10,(short)0,1,1));assertFalse(oracle.evaluate(partitionEvidence(events)).passed());
        events.set(2,produce(3,1,9,(short)0,1,2));assertFalse(oracle.evaluate(partitionEvidence(events)).passed());
        events.set(2,produce(3,0,9,(short)0,1,1));assertFalse(oracle.evaluate(partitionEvidence(events)).passed());
    }
    @Test void unknownProducerRetryRequiresActualErrorAndStableOrRenewedIdentity() {
        var rule=new studio.goodlabs.kafka.kestrel.domain.fault.RuleId("unknown");
        var oracle=new ProducerReinitializationOracle(T0,rule,"before","after",4);
        var events=new ArrayList<ScenarioEvent>(List.of(produce(1,0,9,(short)0,0,1),response(2,1,0),produce(3,0,9,(short)0,1,1),
            new ScenarioEvent.FaultApplied(new EventId("e4"),4,Instant.EPOCH,rule,new RequestId("r3"),studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_APPLY,"return-error",Optional.of(new EventId("e3"))),response(5,3,59),produce(6,0,9,(short)0,1,1),response(7,6,0)));
        var base=partitionEvidence(events);var old=base.witness("before");var witnesses=Map.of("before",witness(old.query(),((StateAnswer.Present)old.answer()).value(),2),"after",base.witness("after"));
        assertTrue(oracle.evaluate(new Evidence(events,witnesses,Optional.empty())).passed());
        events.set(5,produce(6,0,10,(short)0,1,1));assertFalse(oracle.evaluate(new Evidence(events,witnesses,Optional.empty())).passed());
        events.set(5,produce(6,0,9,(short)0,1,1));events.set(4,response(5,3,0));assertFalse(oracle.evaluate(new Evidence(events,witnesses,Optional.empty())).passed());
    }
    @Test void unknownProducerRetryAcceptsClientSideEpochBumpAtSequenceZeroOnly() {
        var rule=new studio.goodlabs.kafka.kestrel.domain.fault.RuleId("unknown");
        var oracle=new ProducerReinitializationOracle(T0,rule,"before","after",4);
        var events=new ArrayList<ScenarioEvent>(List.of(produce(1,0,9,(short)0,0,1),response(2,1,0),produce(3,0,9,(short)0,1,1),
            new ScenarioEvent.FaultApplied(new EventId("e4"),4,Instant.EPOCH,rule,new RequestId("r3"),studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_APPLY,"return-error",Optional.of(new EventId("e3"))),response(5,3,59),produce(6,0,9,(short)1,0,1),response(7,6,0)));
        var base=partitionEvidence(events);var old=base.witness("before");var witnesses=Map.of("before",witness(old.query(),((StateAnswer.Present)old.answer()).value(),2),"after",base.witness("after"));
        assertTrue(oracle.evaluate(new Evidence(events,witnesses,Optional.empty())).passed());
        events.set(5,produce(6,0,9,(short)1,1,1));assertFalse(oracle.evaluate(new Evidence(events,witnesses,Optional.empty())).passed());
        events.set(5,produce(6,0,9,(short)0,0,1));assertFalse(oracle.evaluate(new Evidence(events,witnesses,Optional.empty())).passed());
        events.set(5,produce(6,0,10,(short)1,0,1));assertFalse(oracle.evaluate(new Evidence(events,witnesses,Optional.empty())).passed());
    }
    @Test void coordinatorRouteRejectsIncorrectBrokerAndMissingApi() {
        var oracle=new CoordinatorRouteOracle("g",false,"routes","before","after",Set.of(11,14));
        var trace=List.<ScenarioEvent>of(request(1,11,0,List.of(),false,RequestDetails.NONE),request(2,14,0,List.of(),false,RequestDetails.NONE));
        var b=partitionEvidence(trace);var witnesses=Map.of("routes",topology(0,0),"before",b.witness("before"),"after",b.witness("after"));
        assertTrue(oracle.evaluate(new Evidence(trace,witnesses,Optional.empty())).passed());
        assertFalse(oracle.evaluate(new Evidence(List.of(trace.get(0),request(2,14,1,List.of(),false,RequestDetails.NONE)),witnesses,Optional.empty())).passed());
    }

    @Test void responseWindowUsesResponseEntityAndAllowsDrainAfterAdmissionFrontier() {
        var oracle=new PartitionResponseWindowOracle(KafkaApiKey.of(1),T0,"before","after",OptionalInt.of(0),1,1);
        var fetch=request(1,1,0,List.of(),false,RequestDetails.NONE); // incremental Fetch need not name a partition
        var query=new StateQuery.PartitionOffsets(Set.of(T0));var value=new StateValue.PartitionOffsetsValue(Map.of(T0,new StateValue.PartitionOffset(0,1,OptionalLong.empty())));
        var trace=List.<ScenarioEvent>of(fetch,response(2,1,1));
        assertTrue(oracle.evaluate(new Evidence(trace,Map.of("before",witness(query,value,0),"after",witness(query,value,1)),Optional.empty())).passed());
        assertFalse(oracle.evaluate(new Evidence(trace,Map.of("before",witness(query,value,1),"after",witness(query,value,2)),Optional.empty())).passed());
        assertFalse(oracle.evaluate(partitionEvidence(List.of(fetch,response(2,1,0)))).passed());
        assertFalse(oracle.evaluate(partitionEvidence(List.of(request(1,1,1,List.of(),false,RequestDetails.NONE),response(2,1,1)))).passed());
    }
    private static ScenarioEvent.RequestObserved commit(long seq, String group) {
        return new ScenarioEvent.RequestObserved(new EventId("e"+seq),seq,Instant.EPOCH,new RequestId("r"+seq),KafkaApiKey.of(8),(short)8,0,List.of(P0),false,Optional.empty(),Optional.empty(),group==null?Optional.empty():Optional.of(new GroupMember(group,Optional.of("m"),Optional.empty(),OptionalInt.of(2))),OptionalInt.empty(),false,Optional.empty(),RequestDetails.NONE,Optional.empty());
    }
    @Test void offsetCommitResponseWindowRequiresTheSelectedGroup() {
        var oracle=new PartitionResponseWindowOracle(KafkaApiKey.of(8),T0,"before","after",OptionalInt.empty(),14,2,2,Optional.of("g"));
        var trace=List.<ScenarioEvent>of(commit(1,"g"),response(2,1,14),commit(3,"other"),response(4,3,14));
        assertFalse(oracle.evaluate(partitionEvidence(trace)).passed());
        var correct=List.<ScenarioEvent>of(commit(1,"g"),response(2,1,14),commit(3,"g"),response(4,3,14),commit(5,"other"),response(6,5,14));
        assertTrue(oracle.evaluate(partitionEvidence(correct)).passed());
        assertThrows(AssertionEvidenceException.class,()->oracle.evaluate(partitionEvidence(List.of(commit(1,null),response(2,1,14)))));
        assertThrows(IllegalArgumentException.class,()->new PartitionResponseWindowOracle(KafkaApiKey.of(8),T0,"before","after",OptionalInt.empty(),14,2,2));
    }

    @Test void namedTopicCountIgnoresUnrelatedAndAllTopicRequestsButRejectsUnknownEvidence() {
        var oracle=new CountOracle(KafkaApiKey.of(3),CountOracle.Target.REQUESTS,Comparison.EXACTLY,1,"before","after","t");
        var named=RequestDetails.ofTopics(new RequestTopics(false,List.of(RequestTopics.Target.of("t")),false));
        var unrelated=RequestDetails.ofTopics(new RequestTopics(false,List.of(RequestTopics.Target.of("other")),false));
        var all=RequestDetails.ofTopics(new RequestTopics(true,List.of(),false));
        var truncated=RequestDetails.ofTopics(new RequestTopics(false,List.of(),true));
        var unresolved=RequestDetails.ofTopics(new RequestTopics(false,List.of(new RequestTopics.Target(new TopicReference.Unresolved("unknown-id"),OptionalInt.empty())),false));
        var selected=request(1,3,0,List.of(),false,named);
        assertTrue(oracle.evaluate(partitionEvidence(List.of(selected,request(2,3,0,List.of(),false,unrelated),request(3,3,0,List.of(),false,all)))).passed());
        assertFalse(oracle.evaluate(partitionEvidence(List.of(selected,request(2,3,0,List.of(),false,named)))).passed());
        for(var missing:List.of(RequestDetails.NONE,truncated,unresolved)) {
            assertThrows(AssertionEvidenceException.class,()->oracle.evaluate(partitionEvidence(List.of(selected,request(2,3,0,List.of(),false,missing)))));
        }
        assertThrows(IllegalArgumentException.class,()->new CountOracle(KafkaApiKey.of(0),CountOracle.Target.REQUESTS,Comparison.EXACTLY,1,"before","after","t"));
    }
}
