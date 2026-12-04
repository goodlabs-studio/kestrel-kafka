// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.time.Instant;
import java.util.*;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static org.junit.jupiter.api.Assertions.*;

class FetchLeaderTransitionOracleTest {
    private static final TopicPartition P = new TopicPartition("orders",0);
    private static final PartitionReference REF = new PartitionReference(new TopicReference.Resolved("orders"),0);
    private static final RuleId RULE = new RuleId("hold");
    private static final HoldId HOLD = new HoldId("h");
    private static final FetchLeaderTransitionOracle FRESH = new FetchLeaderTransitionOracle(P,0,1,"before","after",true,Optional.empty());
    private static final FetchLeaderTransitionOracle HELD = new FetchLeaderTransitionOracle(P,0,1,"before","after",false,Optional.of(RULE));
    private static EventId id(long n){return new EventId("e"+n);}
    private static RequestId rid(long n){return new RequestId("r"+n);}
    private static ScenarioEvent.RequestObserved request(long n,int broker,int session,int epoch){
        return new ScenarioEvent.RequestObserved(id(n),n,Instant.EPOCH,rid(n),KafkaApiKey.of(1),(short)12,broker,epoch==0?List.of(REF):List.of(),false,Optional.empty(),Optional.of(new FetchSession(session,epoch,0)),Optional.empty(),Optional.empty());
    }
    private static StateSnapshot topology(int broker,long frontier,String topicId){
        return new StateSnapshot(new StateQuery.Topology(Set.of("orders"),Set.of()),new StateAnswer.Present(new StateValue.TopologyValue(List.of(0,1),List.of(new StateValue.TopicTopology("orders",true,topicId,1,List.of(new StateValue.PartitionLeader(0,broker,OptionalInt.of(broker))))),List.of())),OptionalLong.of(frontier),ConsistencyGuarantee.AT_LEAST_FRONTIER,"test");
    }
    private static Evidence evidence(List<ScenarioEvent> t,long lo,long hi){return new Evidence(t,Map.of("before",topology(0,lo,"topic-id"),"after",topology(1,hi,"topic-id")),Optional.empty());}
    private static List<ScenarioEvent> fresh(){return new ArrayList<>(List.of(request(1,0,0,0),request(2,0,8,1),request(3,1,0,0),request(4,1,9,1)));}
    @Test void establishedOldSessionAndFirstSuccessorFetchStartsFresh(){
        assertTrue(FRESH.evaluate(evidence(fresh(),2,3)).passed());
        var t=fresh();t.set(2,request(3,1,8,0));assertFalse(FRESH.evaluate(evidence(t,2,3)).passed());
        t=fresh();t.set(2,request(3,1,8,2));assertFalse(FRESH.evaluate(evidence(t,2,3)).passed());
        t=fresh();t.set(1,request(2,0,0,0));assertFalse(FRESH.evaluate(evidence(t,2,3)).passed());
        assertFalse(FRESH.evaluate(evidence(fresh(),3,3)).passed());
        assertFalse(FRESH.evaluate(new Evidence(fresh(),Map.of("before",topology(0,2,"old"),"after",topology(1,3,"new")),Optional.empty())).passed());
    }
    private static List<ScenarioEvent> held(){return new ArrayList<>(List.of(request(1,0,0,0),request(2,0,8,1),new ScenarioEvent.RuleArmed(id(3),3,Instant.EPOCH,RULE,Optional.empty()),request(4,0,8,2),new ScenarioEvent.RuleMatched(id(5),5,Instant.EPOCH,RULE,rid(4),"cluster",Optional.of(id(4))),new ScenarioEvent.FaultApplied(id(6),6,Instant.EPOCH,RULE,rid(4),RequestPhase.BEFORE_SEND,"withhold-response",Optional.of(id(5))),new ScenarioEvent.ResponseWithheld(id(7),7,Instant.EPOCH,HOLD,RULE,rid(4),Optional.of(id(6))),new ScenarioEvent.ResponseReleased(id(8),8,Instant.EPOCH,HOLD,rid(4),HoldState.RELEASED,HoldCause.RELEASE_REQUESTED,Optional.of(id(7))),new ScenarioEvent.ResponseWritten(id(9),9,Instant.EPOCH,rid(4),Optional.of(KafkaErrorCode.of(0)),Optional.of(id(6))),request(10,1,0,0),request(11,1,9,1)));}
    @Test void realIncrementalHoldMustSpanWitnessedMoveAndRelease(){
        assertTrue(HELD.evaluate(evidence(held(),7,7)).passed());
        assertFalse(HELD.evaluate(evidence(held(),7,8)).passed());
        var t=held();t.set(3,request(4,0,0,0));assertFalse(HELD.evaluate(evidence(t,7,7)).passed());
        t=held();t.remove(6);assertFalse(HELD.evaluate(evidence(t,7,7)).passed());
        t=held();t.remove(8);assertFalse(HELD.evaluate(evidence(t,7,7)).passed());
        t=held();t.remove(10);t.remove(9);assertFalse(HELD.evaluate(evidence(t,7,7)).passed());
        t=held();t.set(7,new ScenarioEvent.ResponseReleased(id(8),8,Instant.EPOCH,HOLD,rid(4),HoldState.DISCARDED,HoldCause.CONNECTION_LOST,Optional.of(id(7))));assertFalse(HELD.evaluate(evidence(t,7,7)).passed());
    }
}
