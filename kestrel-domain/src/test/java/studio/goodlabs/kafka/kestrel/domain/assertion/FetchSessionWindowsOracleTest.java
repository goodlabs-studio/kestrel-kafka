// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.time.Instant;
import java.util.*;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static org.junit.jupiter.api.Assertions.*;

class FetchSessionWindowsOracleTest {
    private static final TopicPartition P = new TopicPartition("orders",0);
    private static final PartitionReference REF = new PartitionReference(new TopicReference.Resolved("orders"),0);
    private static final FetchSessionWindowsOracle ORACLE = new FetchSessionWindowsOracle(P,0,List.of(
            new FetchSessionWindowsOracle.Window("first-start","first-end",1),
            new FetchSessionWindowsOracle.Window("second-start","second-end",1)));
    private static ScenarioEvent.RequestObserved request(long n,String connection,int session,int epoch){
        return new ScenarioEvent.RequestObserved(new EventId("e"+n),n,Instant.EPOCH,new RequestId("r"+n),KafkaApiKey.of(1),(short)12,0,
                epoch==0?List.of(REF):List.of(),false,Optional.empty(),Optional.of(new FetchSession(session,epoch,0)),Optional.empty(),OptionalInt.empty(),
                connection==null,Optional.ofNullable(connection).map(ConnectionId::new),OptionalInt.empty(),RequestDetails.NONE,Optional.empty());
    }
    private static StateSnapshot topology(long frontier,String id){
        return new StateSnapshot(new StateQuery.Topology(Set.of("orders"),Set.of()),new StateAnswer.Present(new StateValue.TopologyValue(List.of(0),List.of(new StateValue.TopicTopology("orders",true,id,1,List.of(new StateValue.PartitionLeader(0,0,OptionalInt.of(0))))),List.of())),OptionalLong.of(frontier),ConsistencyGuarantee.AT_LEAST_FRONTIER,"test");
    }
    private static Evidence evidence(List<ScenarioEvent> t,long firstEnd,long secondStart,long secondEnd,String id){
        return new Evidence(t,Map.of("first-start",topology(0,"topic-id"),"first-end",topology(firstEnd,"topic-id"),"second-start",topology(secondStart,id),"second-end",topology(secondEnd,id)),Optional.empty());
    }
    private static List<ScenarioEvent> trace(){return new ArrayList<>(List.of(request(1,"a",0,0),request(2,"a",8,1),request(3,"a",8,2),request(4,"b",0,0),request(5,"b",9,1)));}
    @Test void liveWaitCountsDistinctAttributableConnectionsAfterEntry(){
        assertTrue(FetchSessionEvidence.incrementalOn(trace(),0,0,2).isPresent());
        assertTrue(FetchSessionEvidence.incrementalOn(trace(),0,3,2).isEmpty());
        assertTrue(FetchSessionEvidence.incrementalOn(trace(),1,0,2).isEmpty());
        var t=trace();t.set(4,request(5,"a",8,3));assertTrue(FetchSessionEvidence.incrementalOn(t,0,0,2).isEmpty());
        t=trace();t.set(4,request(5,null,9,1));assertTrue(FetchSessionEvidence.incrementalOn(t,0,0,2).isEmpty());
        assertThrows(IllegalArgumentException.class,()->new studio.goodlabs.kafka.kestrel.domain.scenario.Step.AwaitIncrementalFetch(0,java.time.Duration.ofSeconds(1),0));
    }
    @Test void concurrentWindowsCountConnectionsNotRequests(){
        var oracle=new FetchSessionWindowsOracle(P,0,List.of(new FetchSessionWindowsOracle.Window("start","end",2)));
        var t=trace();
        assertTrue(oracle.evaluate(new Evidence(t,Map.of("start",topology(0,"topic-id"),"end",topology(5,"topic-id")),Optional.empty())).passed());
        t.set(3,request(4,"a",0,0));t.set(4,request(5,"a",9,1));
        assertFalse(oracle.evaluate(new Evidence(t,Map.of("start",topology(0,"topic-id"),"end",topology(5,"topic-id")),Optional.empty())).passed());
        t=trace();t.set(4,request(5,"a",8,3));
        assertFalse(oracle.evaluate(new Evidence(t,Map.of("start",topology(0,"topic-id"),"end",topology(5,"topic-id")),Optional.empty())).passed());
        assertThrows(IllegalArgumentException.class,()->new FetchSessionWindowsOracle.Window("start","end",0));
    }
    @Test void eachReaderHasAnIndependentFreshAndIncrementalSession(){
        assertTrue(ORACLE.evaluate(evidence(trace(),2,3,5,"topic-id")).passed());
        var t=trace();t.set(4,request(5,"b",8,1)); // session IDs may legitimately be recycled after closure
        assertTrue(ORACLE.evaluate(evidence(t,2,3,5,"topic-id")).passed());
        t=trace();t.set(4,request(5,"a",8,3)); // late traffic from first connection cannot satisfy second
        assertFalse(ORACLE.evaluate(evidence(t,2,3,5,"topic-id")).passed());
        t=trace();t.set(3,request(4,"b",9,1));assertFalse(ORACLE.evaluate(evidence(t,2,3,5,"topic-id")).passed());
        t=trace();t.set(4,request(5,null,9,1));assertFalse(ORACLE.evaluate(evidence(t,2,3,5,"topic-id")).passed());
        t=trace();t.set(3,request(4,"a",0,0));t.set(4,request(5,"a",9,1));assertFalse(ORACLE.evaluate(evidence(t,2,3,5,"topic-id")).passed());
        assertFalse(ORACLE.evaluate(evidence(trace(),2,3,4,"topic-id")).passed());
        assertFalse(ORACLE.evaluate(evidence(trace(),2,3,5,"different")).passed());
        assertThrows(AssertionEvidenceException.class,()->ORACLE.evaluate(evidence(trace(),3,2,5,"topic-id")));
        assertThrows(AssertionEvidenceException.class,()->ORACLE.evaluate(evidence(trace(),2,3,6,"topic-id")));
    }
}
