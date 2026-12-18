// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.*;
import static org.junit.jupiter.api.Assertions.*;
class FetchForgottenOracleTest {
    private static final TopicPartition P=new TopicPartition("t",0);
    private static final FetchForgottenOracle O=new FetchForgottenOracle(P,0,"before","after",1);
    private static ScenarioEvent.RequestObserved request(long n,int id,int epoch,int forgotten){
        return new ScenarioEvent.RequestObserved(new EventId("e"+n),n,Instant.EPOCH,new RequestId("r"+n),KafkaApiKey.of(1),(short)12,0,List.of(),false,Optional.empty(),Optional.of(new FetchSession(id,epoch,forgotten)),Optional.empty(),OptionalInt.empty(),false,Optional.of(new ConnectionId("c")),Optional.empty());
    }
    private static StateSnapshot state(long n){return new StateSnapshot(new StateQuery.Topology(Set.of("t"),Set.of()),new StateAnswer.Present(new StateValue.TopologyValue(List.of(0),List.of(new StateValue.TopicTopology("t",true,"id",1,List.of(new StateValue.PartitionLeader(0,0,OptionalInt.of(0))))),List.of())),OptionalLong.of(n),ConsistencyGuarantee.AT_LEAST_FRONTIER,"test");}
    private static boolean verdict(ScenarioEvent.RequestObserved third){return O.evaluate(new Evidence(List.of(request(1,0,0,0),request(2,7,1,0),third),Map.of("before",state(2),"after",state(3)),Optional.empty())).passed();}
    @Test void forgottenRequestMustContinueTheEstablishedSessionWithinTheWindow(){
        assertTrue(verdict(request(3,7,2,1)));
        assertFalse(verdict(request(3,8,2,1)));
        assertFalse(verdict(request(3,7,2,0)));
        assertFalse(verdict(request(3,7,0,1)));
        assertFalse(verdict(request(3,7,1,1)));
    }
    @Test void waitUsesPriorFrontierAndRequiresActualForgottenCount(){
        var events=List.<ScenarioEvent>of(request(1,7,1,0),request(2,7,2,1));
        assertTrue(FetchSessionEvidence.incrementalOn(events,0,0,1,1).isPresent());
        assertTrue(FetchSessionEvidence.incrementalOn(events,0,2,1,1).isEmpty());
        assertTrue(FetchSessionEvidence.incrementalOn(events,0,0,1,2).isEmpty());
        assertTrue(Steps.problem(List.of(new Step.StartWorkload(),new Step.AwaitIncrementalFetch(0,Duration.ofSeconds(1),1,1,Optional.of("absent")),new Step.AwaitWorkload())).isPresent());
    }
    @Test void invalidPauseLifecycleRefused(){
        var a=ActorWorkload.Actor.subscribedConsumer("reader");
        var pause=new ActorWorkload.SetFetchPaused("reader",List.of(1),true);
        var resume=new ActorWorkload.SetFetchPaused("reader",List.of(1),false);
        var open=new ActorWorkload.Open("reader");var close=new ActorWorkload.Close("reader");
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(List.of(open,resume,close)).build("t",List.of(a)));
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(List.of(open,pause,pause,close)).build("t",List.of(a)));
        var valid=new PlanBuilder().operations(List.of(open,pause,resume,close)).build("t",List.of(a));
        assertThrows(IllegalArgumentException.class,()->valid.validateAgainst(List.of(),1));
    }
}
