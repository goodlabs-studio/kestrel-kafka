// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.scenario;

import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
import java.time.Duration;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

final class FetchLifetimeCatalogue {
    static final String SEQUENTIAL="fetch.sequential-reader-sessions", CONCURRENT="fetch.concurrent-reader-sessions";
    static final List<String> IDS=List.of(SEQUENTIAL,CONCURRENT);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    static Catalogue.Entry instantiate(String id,Map<String,String> arguments){
        if(!IDS.contains(id))throw new IllegalArgumentException("unknown Fetch window recipe");
        boolean concurrent=id.equals(CONCURRENT);
        String topic=Fragment.binding(List.of(TOPIC),arguments).apply("${topic}");var p=new TopicPartition(topic,0);
        var plan=new PlanBuilder();var steps=new ArrayList<Step>();
        steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(0))));steps.add(new Step.StartWorkload());
        plan.operation(new Open("writer"));
        List<String> values;
        List<FetchSessionWindowsOracle.Window> windows;
        String description;
        if(concurrent){
            values=List.of("a","b","c","d","e");
            for(var value:values.subList(0,3))plan.operation(write(value));
            boundary(plan,steps,"both-start",topic,false);
            plan.operation(new Open("first"));plan.operation(new Open("second"));
            for(var actor:List.of("first","second")){plan.operation(new PollRecords(actor,3,45000)).expecting(Expect.delivered(records(values.subList(0,3),0)));}
            for(var value:values.subList(3,5))plan.operation(write(value));
            for(var actor:List.of("first","second")){plan.operation(new PollRecords(actor,2,45000)).expecting(Expect.delivered(records(values.subList(3,5),3)));}
            boundary(plan,steps,"both-end",topic,2);
            plan.operation(new Close("first"));plan.operation(new Close("second"));
            windows=List.of(new FetchSessionWindowsOracle.Window("both-start","both-end",2));
            description="Two overlapping native subscriptions each read the complete ordered record stream, with at least two distinct backend connections establishing fresh and incremental Fetch on the partition leader.";
        }else{
            values=List.of("seed","more","for-second","for-second-2");
            plan.operation(write("seed"));boundary(plan,steps,"first-start",topic,false);
            plan.operation(new Open("first"));plan.operation(new PollRecords("first",1,45000)).expecting(Expect.delivered(List.of(ActionAnswers.at(0,0,"seed"))));
            plan.operation(write("more"));plan.operation(new PollRecords("first",1,45000)).expecting(Expect.delivered(List.of(ActionAnswers.at(0,1,"more"))));
            boundary(plan,steps,"first-end",topic,true);plan.operation(new Close("first"));
            plan.operation(write("for-second"));boundary(plan,steps,"second-start",topic,false);
            plan.operation(new Open("second"));plan.operation(new PollNative("second",PollMode.NONEMPTY,"",false,45000)).expecting(Expect.pollNonEmpty());
            plan.operation(write("for-second-2"));plan.operation(new PollNative("second",PollMode.NONEMPTY,"",false,45000)).expecting(Expect.pollNonEmpty());
            boundary(plan,steps,"second-end",topic,true);plan.operation(new Close("second"));
            windows=List.of(new FetchSessionWindowsOracle.Window("first-start","first-end",1),new FetchSessionWindowsOracle.Window("second-start","second-end",1));
            description="Two sequential native subscribers read one topic and each establishes a fresh then incremental Fetch session within a separately witnessed lifetime; prior connection traffic cannot satisfy a later lifetime.";
        }
        plan.operation(new Close("writer"));steps.add(new Step.AwaitWorkload());
        steps.add(new Step.Witness("durable",new StateRequest(new StateQuery.LogRead(p,16,ReadIsolation.READ_UNCOMMITTED),ConsistencyGuarantee.UNORDERED),Step.WitnessTiming.AFTER_WORKLOAD));
        var assertions=new ArrayList<Assertion>(List.of(new LogValuesOracle("durable",p,values,Set.of()),new FetchSessionWindowsOracle(p,0,windows)));plan.assertions(topic).answers().ifPresent(assertions::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(5));
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(plan.build(topic,List.of(Actor.idempotentProducer("writer"),Actor.subscribedConsumer("first"),Actor.subscribedConsumer("second")))));
    }
    private static List<ActionAnswerOracle.DeliveredRecord> records(List<String> values,int offset){return ActionAnswers.run(0,offset,values);}
    private static Produce write(String value){return new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(0),value)));}
    private static void boundary(PlanBuilder plan,List<Step> steps,String name,String topic,boolean active){boundary(plan,steps,name,topic,active?1:0);}
    private static void boundary(PlanBuilder plan,List<Step> steps,String name,String topic,int minimumConnections){
        boolean active=minimumConnections>0;
        plan.operation(new Checkpoint(name));steps.add(new Step.AwaitWorkloadCheckpoint(name,active?Step.CheckpointMode.LIVE_CONTROL_LANE:Step.CheckpointMode.QUIESCENT));
        if(active)steps.add(new Step.AwaitIncrementalFetch(0,Duration.ofSeconds(45),minimumConnections));
        steps.add(new Step.Witness(name,new StateRequest(new StateQuery.Topology(Set.of(topic),Set.of()),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED));steps.add(new Step.ResumeWorkload(name));
    }
}
