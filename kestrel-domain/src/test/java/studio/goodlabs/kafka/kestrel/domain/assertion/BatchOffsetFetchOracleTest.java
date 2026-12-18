// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.time.Instant;
import java.util.*;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
import static org.junit.jupiter.api.Assertions.*;

class BatchOffsetFetchOracleTest {
    private static final TopicPartition P=new TopicPartition("orders",0);
    private static final List<GroupOffsetResult> MIXED=List.of(new GroupOffsetResult("a",0,OptionalLong.of(10)),new GroupOffsetResult("b",14,OptionalLong.empty()),new GroupOffsetResult("c",16,OptionalLong.empty()));
    private static StateSnapshot topology(long n){return new StateSnapshot(new StateQuery.Topology(Set.of(),Set.of("a","b","c")),new StateAnswer.Present(new StateValue.TopologyValue(List.of(0,1),List.of(),List.of(new StateValue.GroupCoordinator("a",0),new StateValue.GroupCoordinator("b",0),new StateValue.GroupCoordinator("c",1)))),OptionalLong.of(n),ConsistencyGuarantee.AT_LEAST_FRONTIER,"test");}
    private static ScenarioEvent.RequestObserved req(List<String> groups,boolean truncated,boolean ambiguous,int broker){return new ScenarioEvent.RequestObserved(new EventId("e1"),1,Instant.EPOCH,new RequestId("r1"),KafkaApiKey.of(9),(short)8,broker,List.of(),false,Optional.empty(),Optional.empty(),Optional.empty(),OptionalInt.empty(),ambiguous,ambiguous?Optional.empty():Optional.of(new ConnectionId("conn")),OptionalInt.empty(),RequestDetails.ofGroups(new RequestGroups(groups,truncated)),Optional.empty());}
    private static ResponseErrors.EntityError group(String g,int code){return new ResponseErrors.EntityError(new ResponseErrors.Entity.Group(g),KafkaErrorCode.of(code));}
    private static ResponseErrors.EntityError part(String g,int code){return new ResponseErrors.EntityError(new ResponseErrors.Entity.Partition(new PartitionReference(new TopicReference.Resolved(P.topic()),P.partition())),KafkaErrorCode.of(code),Optional.of(g));}
    private static ScenarioEvent.ResponseWritten answer(List<ResponseErrors.EntityError> codes,boolean truncated){return new ScenarioEvent.ResponseWritten(new EventId("e2"),2,Instant.EPOCH,new RequestId("r1"),Optional.empty(),Optional.of(new ResponseErrors(Optional.empty(),codes,truncated)),OptionalInt.empty(),Optional.empty(),Optional.of(new EventId("e1")));}
    private static Evidence evidence(List<ScenarioEvent> trace,List<GroupOffsetResult> results){return new Evidence(trace,Map.of("before",topology(0),"after",topology(trace.size())),Optional.of(new BatchOffsetFetchReport(List.of(new BatchOffsetFetchReport.Receipt("reader",ActionId.generated(1),results)))));}
    @Test void mixedBatchRequiresExactOrderedAndAttributedEvidence(){
        var oracle=new BatchOffsetFetchOracle("reader",ActionRef.generated(1),P,0,"before","after",MIXED,Optional.empty(),Optional.empty());
        var r=req(List.of("a","b","c"),false,false,0);
        var codes=List.of(group("a",0),part("a",0),group("b",14),group("c",16));
        assertTrue(oracle.evaluate(evidence(List.of(r,answer(codes,false)),MIXED)).passed());
        assertFalse(oracle.evaluate(evidence(List.of(r,answer(List.of(group("a",0),part("b",0),group("b",14),group("c",16)),false)),MIXED)).passed());
        assertFalse(oracle.evaluate(evidence(List.of(r,answer(List.of(group("a",0),part("a",0),group("b",16),group("c",14)),false)),MIXED)).passed());
        assertFalse(oracle.evaluate(evidence(List.of(req(List.of("c","b","a"),false,false,0),answer(codes,false)),MIXED)).passed());
        assertFalse(oracle.evaluate(evidence(List.of(req(List.of("a","b","c"),false,false,1),answer(codes,false)),MIXED)).passed());
        assertThrows(AssertionEvidenceException.class,()->oracle.evaluate(evidence(List.of(req(List.of("a","b","c"),true,false,0),answer(codes,false)),MIXED)));
        assertThrows(AssertionEvidenceException.class,()->oracle.evaluate(evidence(List.of(req(List.of("a","b","c"),false,true,0),answer(codes,false)),MIXED)));
        assertThrows(AssertionEvidenceException.class,()->oracle.evaluate(evidence(List.of(r,answer(codes,true)),MIXED)));
        assertThrows(AssertionEvidenceException.class,()->oracle.evaluate(evidence(List.of(r),MIXED)));
        assertFalse(oracle.evaluate(evidence(List.of(r,answer(codes,false)),List.of(new GroupOffsetResult("a",0,OptionalLong.of(11)),MIXED.get(1),MIXED.get(2)))).passed());
        assertThrows(IllegalArgumentException.class,()->new GroupOffsetResult("a",14,OptionalLong.of(10)));
        assertThrows(IllegalArgumentException.class,()->new BatchOffsetFetch("reader",0,List.of(MIXED.get(0).group(),MIXED.get(0).group()),20000));
    }
    @Test void aCleanAnswerWithNoCommitIsAnUncommittedGroupDistinctFromARefusalAndFromACommit(){
        var none=new GroupOffsetResult("a",0,OptionalLong.empty());
        assertTrue(none.uncommitted());
        assertFalse(new GroupOffsetResult("a",0,OptionalLong.of(0)).uncommitted());
        assertFalse(new GroupOffsetResult("a",14,OptionalLong.empty()).uncommitted());
        assertNotEquals(none,new GroupOffsetResult("a",14,OptionalLong.empty()));
        assertNotEquals(none,new GroupOffsetResult("a",0,OptionalLong.of(0)));
        assertThrows(IllegalArgumentException.class,()->new GroupOffsetResult("a",0,OptionalLong.of(-1)));
        assertThrows(IllegalArgumentException.class,()->new GroupOffsetResult("a",14,OptionalLong.of(3)));
        // the oracle judges the declaration against the response: an uncommitted group is a clean group and partition answer
        var oracle=new BatchOffsetFetchOracle("reader",ActionRef.generated(1),P,0,"before","after",List.of(none),Optional.empty(),Optional.empty());
        var r=request(1,List.of("a"),"conn");
        var clean=response(2,1,List.of(group("a",0),part("a",0)));
        assertTrue(oracle.evaluate(evidence(List.of(r,clean),List.of(none))).passed());
        assertFalse(oracle.evaluate(evidence(List.of(r,clean),List.of(new GroupOffsetResult("a",0,OptionalLong.of(0))))).passed(), "a receipt with an offset does not satisfy a declared uncommitted group");
    }
    private static ScenarioEvent.RequestObserved request(long n,List<String> groups,String conn){return new ScenarioEvent.RequestObserved(new EventId("e"+n),n,Instant.EPOCH,new RequestId("r"+n),KafkaApiKey.of(9),(short)8,0,List.of(),false,Optional.empty(),Optional.empty(),Optional.empty(),OptionalInt.empty(),false,Optional.of(new ConnectionId(conn)),OptionalInt.empty(),RequestDetails.ofGroups(new RequestGroups(groups,false)),Optional.empty());}
    private static ScenarioEvent.ResponseWritten response(long n,long r,List<ResponseErrors.EntityError> codes){return new ScenarioEvent.ResponseWritten(new EventId("e"+n),n,Instant.EPOCH,new RequestId("r"+r),Optional.empty(),Optional.of(new ResponseErrors(Optional.empty(),codes,false)),OptionalInt.empty(),Optional.empty(),Optional.of(new EventId("e"+r)));}
    private static ScenarioEvent.FaultApplied applied(RuleId rule,RequestPhase phase,long r){return new ScenarioEvent.FaultApplied(new EventId("e2"),2,Instant.EPOCH,rule,new RequestId("r"+r),phase,"return-partition-error",Optional.of(new EventId("e1")));}
    @Test void faultMustActuallyApplyToTheBatchBeforeItsResponse(){
        var rule=new RuleId("loading");var oracle=new BatchOffsetFetchOracle("reader",ActionRef.generated(1),P,0,"before","after",MIXED,Optional.of(rule),Optional.empty());
        var request=request(1,List.of("a","b","c"),"conn");var codes=List.of(group("a",0),part("a",0),group("b",14),group("c",16));
        var answer=response(3,1,codes);
        assertTrue(oracle.evaluate(evidence(List.of(request,applied(rule,RequestPhase.BEFORE_APPLY,1),answer),MIXED)).passed());
        assertFalse(oracle.evaluate(evidence(List.of(request,applied(rule,RequestPhase.BEFORE_SEND,1),answer),MIXED)).passed());
        assertFalse(oracle.evaluate(evidence(List.of(request,applied(rule,RequestPhase.BEFORE_APPLY,9),answer),MIXED)).passed());
        assertFalse(oracle.evaluate(evidence(List.of(request,response(2,1,codes)),MIXED)).passed());
    }
    @Test void retryCannotUseAnotherConnectionOnTheSameBroker(){
        var retry=List.of(MIXED.get(0),new GroupOffsetResult("b",0,OptionalLong.of(11)));
        var oracle=new BatchOffsetFetchOracle("reader",ActionRef.generated(2),P,0,"before","after",retry,Optional.empty(),Optional.of("previous"));
        var events=new ArrayList<ScenarioEvent>(List.of(request(1,List.of("a","b","c"),"conn"),response(2,1,List.of(group("a",0),part("a",0),group("b",14),group("c",16))),request(3,List.of("a","b"),"conn"),response(4,3,List.of(group("a",0),part("a",0),group("b",0),part("b",0)))));
        var snapshots=Map.of("previous",topology(0),"before",topology(2),"after",topology(4));var report=Optional.<WorkloadObservations>of(new BatchOffsetFetchReport(List.of(new BatchOffsetFetchReport.Receipt("reader",ActionId.generated(2),retry))));
        assertTrue(oracle.evaluate(new Evidence(events,snapshots,report)).passed());
        events.set(2,request(3,List.of("a","b"),"other"));assertFalse(oracle.evaluate(new Evidence(events,snapshots,report)).passed());
        assertThrows(AssertionEvidenceException.class,()->oracle.evaluate(new Evidence(events,snapshots,Optional.empty())));
        assertThrows(IllegalArgumentException.class,()->new BatchOffsetFetchReport(List.of(new BatchOffsetFetchReport.Receipt("reader",ActionId.generated(2),retry),new BatchOffsetFetchReport.Receipt("other",ActionId.generated(2),retry))));
    }
}
