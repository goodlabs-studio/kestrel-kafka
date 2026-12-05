// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import java.time.Instant;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
public final class MetadataPipelineChecks {
    private static final RuleId RULE=new RuleId("hold");
    private static EventId e(long n){return new EventId("e"+n);}
    private static RequestId r(long n){return new RequestId("r"+n);}
    private static ScenarioEvent.RequestObserved req(long n,String topic,String conn){return new ScenarioEvent.RequestObserved(e(n),n,Instant.EPOCH,r(n),KafkaApiKey.of(3),(short)12,0,List.of(),false,Optional.empty(),Optional.empty(),Optional.empty(),OptionalInt.empty(),false,Optional.of(new ConnectionId(conn)),OptionalInt.empty(),RequestDetails.ofTopics(new RequestTopics(false,List.of(RequestTopics.Target.of(topic)),false)),Optional.empty());}
    private static ScenarioEvent.FaultApplied applied(){return new ScenarioEvent.FaultApplied(e(2),2,Instant.EPOCH,RULE,r(1),RequestPhase.BEFORE_APPLY,"hold-request",Optional.of(e(1)));}
    private static ScenarioEvent.ResponseWritten response(long n,long request,String conn,long cause){return new ScenarioEvent.ResponseWritten(e(n),n,Instant.EPOCH,r(request),Optional.empty(),Optional.empty(),OptionalInt.empty(),Optional.of(new ConnectionId(conn)),Optional.of(e(cause)));}
    private static ScenarioEvent.RequestHoldResolved release(HoldState state,HoldCause cause){return new ScenarioEvent.RequestHoldResolved(e(5),5,Instant.EPOCH,new HoldId("h"),RULE,r(1),new ConnectionId("head"),state,cause,Optional.of(e(2)));}
    private static void expect(MetadataPipelineOracle oracle,List<ScenarioEvent> trace,boolean pass){if(oracle.evaluate(trace).passed()!=pass)throw new AssertionError("unexpected pipeline verdict");}
    public static void main(String[] args){
        var fifo=new MetadataPipelineOracle(RULE,"a",Optional.empty());var isolated=new MetadataPipelineOracle(RULE,"a",Optional.of("b"));
        List<ScenarioEvent> trace=List.of(req(1,"a","head"),applied(),req(3,"b","other"),response(4,3,"other",3),release(HoldState.RELEASED,HoldCause.RELEASE_REQUESTED),response(6,1,"head",2));
        expect(fifo,trace,true);expect(isolated,trace,true);
        var wrong=new ArrayList<>(trace);wrong.set(0,req(1,"other","head"));expect(fifo,wrong,false);
        wrong=new ArrayList<>(trace);wrong.remove(3);expect(isolated,wrong,false);
        wrong=new ArrayList<>(trace);wrong.set(2,req(3,"b","head"));wrong.set(3,response(4,3,"head",3));expect(isolated,wrong,false);
        wrong=new ArrayList<>(trace);wrong.set(4,release(HoldState.DISCARDED,HoldCause.CONNECTION_LOST));expect(fifo,wrong,false);
        wrong=new ArrayList<>(trace);wrong.remove(5);expect(fifo,wrong,false);
        wrong=new ArrayList<>(trace);wrong.add(response(7,1,"head",2));expect(fifo,wrong,false);
        System.out.println("8 Metadata pipeline oracle checks passed");
    }
}
