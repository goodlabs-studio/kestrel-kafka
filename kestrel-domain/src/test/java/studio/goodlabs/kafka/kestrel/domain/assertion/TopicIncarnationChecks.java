// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.assertion;

import studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.TopicRef;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.Expect;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.scenario.WorkloadContract;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

public final class TopicIncarnationChecks {
    private static final TopicPartition P=new TopicPartition("t",0);
    private static final String OLD="00000000000000000000000000000001", NEW="00000000000000000000000000000002";
    private static final Optional<ConnectionId> CONN=Optional.of(new ConnectionId("wire"));
    private static final RequestId R=new RequestId("r");
    private static int checks;
    private static void check(boolean ok){checks++;if(!ok)throw new AssertionError("check "+checks);}
    private static void reject(Runnable r){checks++;try{r.run();throw new AssertionError("expected refusal "+checks);}catch(IllegalArgumentException|AssertionEvidenceException expected){}}
    private static void fails(TopicIdFetchOracle o,Evidence e){checks++;try{if(o.evaluate(e).passed())throw new AssertionError("unexpected pass "+checks);}catch(AssertionEvidenceException expected){}}
    private static StateSnapshot layout(String id,long seq){return new StateSnapshot(new StateQuery.Topology(Set.of("t"),Set.of()),new StateAnswer.Present(new StateValue.TopologyValue(List.of(0,1),List.of(new StateValue.TopicTopology("t",true,id,1,List.of(new StateValue.PartitionLeader(0,1,OptionalInt.empty())))),List.of())),OptionalLong.of(seq),ConsistencyGuarantee.AT_LEAST_FRONTIER,"test");}
    private static StateSnapshot extent(long seq){return new StateSnapshot(new StateQuery.PartitionOffsets(Set.of(P)),new StateAnswer.Present(new StateValue.PartitionOffsetsValue(Map.of(P,new StateValue.PartitionOffset(0,2,OptionalLong.of(2))))),OptionalLong.of(seq),ConsistencyGuarantee.AT_LEAST_FRONTIER,"test");}
    private static ScenarioEvent.RequestObserved request(PartitionReference ref,int version,int broker){return new ScenarioEvent.RequestObserved(new EventId("e1"),1,Instant.EPOCH,R,KafkaApiKey.of(1),(short)version,broker,List.of(ref),false,Optional.empty(),Optional.empty(),Optional.empty(),OptionalInt.empty(),false,CONN,OptionalInt.empty(),Optional.empty());}
    private static ScenarioEvent.ResponseWritten reply(PartitionReference ref,int code,boolean truncated,Optional<ConnectionId> conn){return new ScenarioEvent.ResponseWritten(new EventId("e2"),2,Instant.EPOCH,R,Optional.empty(),Optional.of(new ResponseErrors(Optional.of(KafkaErrorCode.of(0)),List.of(new ResponseErrors.EntityError(new ResponseErrors.Entity.Partition(ref),KafkaErrorCode.of(code))),truncated)),OptionalInt.empty(),conn,Optional.of(new EventId("e1")));}
    private static TopicIdFetchReport receipt(String id,int code,long hwm,int bytes,String token){return new TopicIdFetchReport(List.of(new TopicIdFetchReport.Receipt("wire",ActionId.generated(4),0,id,code,hwm,bytes,token.isEmpty()?List.<String>of():List.of(token))));}
    private static Evidence evidence(List<ScenarioEvent> trace,Map<String,StateSnapshot> state,TopicIdFetchReport receipts){return new Evidence(trace,state,Optional.of(receipts));}
    private static void verdict(boolean retired){
        int code=retired?100:0;String id=retired?OLD:NEW;
        var ref=new PartitionReference(retired?new TopicReference.Unresolved(OLD):new TopicReference.Resolved("t"),0);
        var wrong=new PartitionReference(new TopicReference.Resolved("other"),0);
        var oracle=new TopicIdFetchOracle("wire",ActionRef.generated(4),P,"source","current","before","after",code,retired?OptionalLong.empty():OptionalLong.of(2),!retired,retired?"":"new1");
        var state=Map.of("source",layout(id,0),"current",layout(NEW,0),"before",extent(0),"after",extent(2));
        var trace=List.<ScenarioEvent>of(request(ref,13,1),reply(ref,code,false,CONN));
        var good=receipt(id,code,retired?-1:2,retired?0:20,retired?"":"new1");
        check(oracle.evaluate(evidence(trace,state,good)).passed());
        fails(oracle,evidence(List.of(request(ref,16,1),trace.get(1)),state,good));
        fails(oracle,evidence(List.of(request(ref,13,0),trace.get(1)),state,good));
        fails(oracle,evidence(List.of(request(wrong,13,1),trace.get(1)),state,good));
        fails(oracle,evidence(List.of(trace.get(0),reply(ref,1,false,CONN)),state,good));
        fails(oracle,evidence(List.of(trace.get(0),reply(wrong,code,false,CONN)),state,good));
        fails(oracle,evidence(List.of(trace.get(0),reply(ref,code,true,CONN)),state,good));
        fails(oracle,evidence(List.of(trace.get(0),reply(ref,code,false,Optional.of(new ConnectionId("other")))),state,good));
        fails(oracle,evidence(List.of(trace.get(0)),state,good));
        fails(oracle,evidence(trace,state,receipt(retired?NEW:OLD,code,2,20,retired?"":"new1")));
        if(!retired){fails(oracle,evidence(trace,state,receipt(id,0,3,20,"new1")));fails(oracle,evidence(trace,state,receipt(id,0,2,0,"")));fails(oracle,evidence(trace,state,receipt(id,0,2,20,"wrong")));}
        else {var reused=new HashMap<>(state);reused.put("current",layout(OLD,0));fails(oracle,evidence(trace,reused,good));}
    }
    private static TopicIdFetchReport application(String id,int code){return new TopicIdFetchReport(List.of(new TopicIdFetchReport.Receipt("wire",ActionId.generated(4),0,id,code,Optional.empty())));}
    /** The Fetch v16 (#616): the application found the identity itself, so the receipt carries no extent and the identity it names must be the one the cluster holds now. */
    private static void applicationResolved(int code){
        var ref=new PartitionReference(new TopicReference.Resolved("t"),0);
        var oracle=new TopicIdFetchOracle("wire",ActionRef.generated(4),P,"current","current","before","after",code,OptionalLong.empty(),false,"");
        var state=Map.of("current",layout(NEW,0),"before",extent(0),"after",extent(2));
        var trace=List.<ScenarioEvent>of(request(ref,16,1),reply(ref,code,false,CONN));
        check(oracle.evaluate(evidence(trace,state,application(NEW,code))).passed());
        // a Fetch that was sent at another version, to another broker or for another partition is not the one the receipt answers
        fails(oracle,evidence(List.of(request(ref,13,1),trace.get(1)),state,application(NEW,code)));
        fails(oracle,evidence(List.of(request(ref,16,0),trace.get(1)),state,application(NEW,code)));
        fails(oracle,evidence(List.of(request(new PartitionReference(new TopicReference.Resolved("other"),0),16,1),trace.get(1)),state,application(NEW,code)));
        // an identity that is not the cluster's, and an answer that is not the stated error, are failures
        fails(oracle,evidence(trace,state,application(OLD,code)));
        fails(oracle,evidence(trace,state,application(NEW,code==0?75:0)));
        // no Fetch in the window the evidence is read over is never a pass
        fails(oracle,evidence(List.of(),state,application(NEW,code)));
        // an extent claimed of a Fetch whose receipt reports none is a failure of the statement, not a pass
        var claimed=new TopicIdFetchOracle("wire",ActionRef.generated(4),P,"current","current","before","after",0,OptionalLong.of(2),true,"");
        fails(claimed,evidence(List.of(request(ref,16,1),reply(ref,0,false,CONN)),state,application(NEW,0)));
        // a Fetch v13 receipt for a request that went out as v16 is refused the same way
        fails(oracle,evidence(trace,state,receipt(NEW,code,2,20,"")));
    }
    private static void lifecycle(){
        var wire=Actor.wire("wire");var metadata=new WireMetadata("wire","t",12,10000);
        var fetch=new WirePartitionRead("wire",0,PartitionReadOperation.FETCH,13,-1,1000,Optional.of(ActionRef.generated(2)),0);
        check(new PlanBuilder().operations(List.of(new Open("wire"),metadata,new WireConnect("wire",0,1000),fetch,new Close("wire"))).build("t",List.of(wire)).requiresTopicIncarnation());
        reject(()->new PlanBuilder().operations(List.of(new Open("wire"),new WireConnect("wire",0,1000),fetch,new Close("wire"))).build("t",List.of(wire)));
        reject(()->new WirePartitionRead("wire",0,PartitionReadOperation.FETCH,13,-1,1000,Optional.empty(),0));
        reject(()->new WirePartitionRead("wire",0,PartitionReadOperation.FETCH,16,-1,1000,Optional.of(ActionRef.generated(2)),0));
        // an extent claimed beside a refusal is the assertion's to refuse, not the request's (#525, S21)
        reject(()->new TopicIdFetchOracle("wire",ActionRef.generated(4),P,"source","current","before","after",100,OptionalLong.of(2),false,""));
        // positions are stated without values (the statement, not the request)
        reject(()->new ActionAnswerOracle.Positions(List.of(new ActionAnswerOracle.DeliveredRecord(0,0,"value"))));
        reject(()->new TopicIdFetchReport.Receipt("wire",ActionId.generated(1),0,"00000000000000000000000000000000",0,2,10,List.of("x")));
    }
    /**
     * The oracle's topic must be the topic the referenced Fetch addresses, not merely the workload's primary topic: a Fetch of a named topic judged against the
     * primary is the mismatch the plan-level check exists to refuse (#616).
     */
    private static void topicMatch(){
        var addressed=TopicRef.named("audit");
        var plan=new PlanBuilder();
        plan.operation(new Open("reader"));
        plan.operation(new WireConnect("reader",0,10_000,"audit"));
        var fetch=plan.operation(new WirePartitionRead("reader",0,PartitionReadOperation.FETCH,16,-1,10_000,Optional.empty(),0,addressed))
                .expecting(Expect.wireError(ActorWireReport.Kind.PARTITION_READ,0));
        plan.operation(new Checkpoint("done"));
        plan.operation(new Close("reader"));
        var steps=List.<Step>of(
                new Step.StartWorkload(),
                new Step.AwaitWorkloadCheckpoint("done"),
                new Step.Witness("topology",new StateRequest(new StateQuery.Topology(Set.of("audit"),Set.of()),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED),
                new Step.Witness("start",new StateRequest(new StateQuery.PartitionOffsets(Set.of(new TopicPartition("audit",0))),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED),
                new Step.Witness("read",new StateRequest(new StateQuery.PartitionOffsets(Set.of(new TopicPartition("audit",0))),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED),
                new Step.ResumeWorkload("done"),
                new Step.AwaitWorkload());
        var wire=new ArrayList<Assertion>();
        plan.assertions("orders").wire().ifPresent(wire::add);
        var workload=plan.build("orders",List.of(Actor.wire("reader")));
        var cluster=new ClusterSpecification(1,List.of(new TopicSpec("orders",1),new TopicSpec("audit",1)),KafkaTarget.of(3,7));
        // Fetch addresses audit, oracle claims the primary topic — refused only when the check compares against the action
        var mismatched=new ArrayList<>(wire);
        mismatched.add(0,new TopicIdFetchOracle("reader",fetch.ref(),new TopicPartition("orders",0),"topology","topology","start","read",0,OptionalLong.empty(),false,""));
        reject(()->new PortableScenario(new Scenario("topic-id-fetch-topic-mismatch",cluster,Set.of(),steps,mismatched,Duration.ofMinutes(1)),new WorkloadContract.ActorPlan(workload)));
        // the same Fetch judged against the topic it addresses is valid
        var matching=new ArrayList<>(wire);
        matching.add(0,new TopicIdFetchOracle("reader",fetch.ref(),new TopicPartition("audit",0),"topology","topology","start","read",0,OptionalLong.empty(),false,""));
        check(new PortableScenario(new Scenario("topic-id-fetch-topic-match",cluster,Set.of(),steps,matching,Duration.ofMinutes(1)),new WorkloadContract.ActorPlan(workload))!=null);
    }
    public static void main(String[] args){checks=0;verdict(false);verdict(true);applicationResolved(0);applicationResolved(75);lifecycle();topicMatch();System.out.println(checks+" topic incarnation contract checks passed");}
}
