// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.*;
import static org.junit.jupiter.api.Assertions.*;

class FetchSessionOracleTest {
    private static final RuleId RULE=new RuleId("session-error");
    private static final FetchSessionOracle RECOVERY=new FetchSessionOracle(0,Optional.of(RULE),OptionalInt.of(70));
    private static final FetchSessionOracle REUSE=new FetchSessionOracle(0,Optional.empty(),OptionalInt.empty());
    private static EventId id(long n){return new EventId("e"+n);}
    private static RequestId requestId(long n){return new RequestId("r"+n);}
    private static ScenarioEvent.RequestObserved request(long n,int broker,FetchSession session){
        return new ScenarioEvent.RequestObserved(id(n),n,Instant.EPOCH,requestId(n),KafkaApiKey.of(1),(short)12,broker,List.of(),false,Optional.empty(),Optional.ofNullable(session),Optional.empty(),Optional.empty());
    }
    private static ScenarioEvent.ResponseWritten response(int error){
        return new ScenarioEvent.ResponseWritten(id(7),7,Instant.EPOCH,requestId(4),Optional.of(KafkaErrorCode.of(error)),Optional.of(new ResponseErrors(Optional.of(KafkaErrorCode.of(error)),List.of(),false)),Optional.of(id(6)));
    }
    private static List<ScenarioEvent> trace(){return new ArrayList<>(List.of(
        request(1,0,new FetchSession(0,0,0)),request(2,0,new FetchSession(8,1,0)),
        new ScenarioEvent.RuleArmed(id(3),3,Instant.EPOCH,RULE,Optional.empty()),
        request(4,0,new FetchSession(8,2,0)),
        new ScenarioEvent.RuleMatched(id(5),5,Instant.EPOCH,RULE,requestId(4),"cluster",Optional.of(id(4))),
        new ScenarioEvent.FaultApplied(id(6),6,Instant.EPOCH,RULE,requestId(4),RequestPhase.BEFORE_APPLY,"return-error",Optional.of(id(5))),
        response(70),request(8,0,new FetchSession(0,0,0))));}
    @Test void givenEstablishedSession_whenCorrelatedTopLevelError_thenFreshSessionOnSameLeader(){
        assertTrue(RECOVERY.evaluate(trace()).passed());
        assertTrue(REUSE.evaluate(trace().subList(0,2)).passed());
        assertFalse(REUSE.evaluate(trace().subList(0,1)).passed());
    }
    @Test void aRebuildMayStillNameTheLostSessionButAClosingFetchIsNotARebuild(){
        // The native client reopens with epoch 0 while naming the session it lost; only a full (epoch 0) Fetch opens a replacement.
        var t=trace();t.set(7,request(8,0,new FetchSession(8,0,0)));assertTrue(RECOVERY.evaluate(t).passed());
        t=trace();t.set(7,request(8,0,new FetchSession(9,-1,0)));assertFalse(RECOVERY.evaluate(t).passed());
    }
    @Test void missingFieldsWrongBrokerAndNoRebuildCannotPass(){
        var t=trace();t.set(7,request(8,1,new FetchSession(0,0,0)));assertFalse(RECOVERY.evaluate(t).passed());
        t=trace();t.set(1,request(2,0,null));assertFalse(RECOVERY.evaluate(t).passed());
        t=trace();t.remove(7);assertFalse(RECOVERY.evaluate(t).passed());
        t=trace();t.set(7,request(8,0,new FetchSession(8,3,0)));assertFalse(RECOVERY.evaluate(t).passed());
    }
    @Test void armedOrMatchedIsNotAppliedAndWrongOrMissingResponseIsNotEvidence(){
        var t=trace();t.remove(5);assertFalse(RECOVERY.evaluate(t).passed());
        t=trace();t.set(6,response(71));assertFalse(RECOVERY.evaluate(t).passed());
        t=trace();t.set(6,response(106));assertFalse(new FetchSessionOracle(0,Optional.of(RULE),OptionalInt.of(106)).evaluate(t).passed());
        t=trace();t.remove(6);assertFalse(RECOVERY.evaluate(t).passed());
        t=trace();t.set(1,request(2,0,new FetchSession(0,0,0)));assertFalse(RECOVERY.evaluate(t).passed());
        t=trace();t.set(3,request(4,0,new FetchSession(0,0,0)));assertFalse(RECOVERY.evaluate(t).passed());
    }
    @Test void incrementalWaitOnlyAcceptsPositiveEvidenceAfterItsFrontier(){
        assertEquals(requestId(4),FetchSessionEvidence.incrementalOn(trace(),0,2).orElseThrow().requestId());
        assertTrue(FetchSessionEvidence.incrementalOn(trace(),1,0).isEmpty());
        assertTrue(FetchSessionEvidence.incrementalOn(trace(),0,4).isEmpty());
        assertTrue(Steps.problem(List.of(new Step.AwaitIncrementalFetch(0,Duration.ofSeconds(1)))).isPresent());
        assertTrue(Steps.problem(List.of(new Step.StartWorkload(),new Step.AwaitWorkload(),new Step.AwaitIncrementalFetch(0,Duration.ofSeconds(1)))).isPresent());
    }
    @Test void pendingFetchPermissionIsExplicitBoundedAndLive(){
        var base=new RequestSelector(KafkaApiKey.of(1),Optional.empty(),Optional.empty(),Optional.empty(),new Occurrence(1,OccurrenceScope.CLUSTER));
        var good=inject(base.onBroker(0).includingPending());
        assertTrue(good.liveScoped());assertFalse(inject(base.includingPending()).liveScoped());
        assertFalse(inject(base.onBroker(0)).liveScoped());
        var plan=List.<Step>of(new Step.StartWorkload(),new Step.AwaitWorkloadCheckpoint("ready",Step.CheckpointMode.LIVE_CONTROL_LANE),good,new Step.ResumeWorkload("ready"),new Step.AwaitWorkload());
        assertTrue(Steps.problem(plan).isEmpty());assertTrue(Steps.hasLivePendingFetch(plan));
        assertFalse(Steps.hasLivePendingFetch(List.of(good)));
        assertTrue(Steps.problem(List.of(new Step.StartWorkload(),new Step.AwaitWorkloadCheckpoint("ready"),new Step.AwaitIncrementalFetch(0,Duration.ofSeconds(1)),new Step.ResumeWorkload("ready"),new Step.AwaitWorkload())).isPresent());
    }
    private static Step.Inject inject(RequestSelector s){return new Step.Inject(new FaultRule(RULE,s,RequestPhase.BEFORE_APPLY,new RuleAction.ReturnError(KafkaErrorCode.of(70))));}
}
