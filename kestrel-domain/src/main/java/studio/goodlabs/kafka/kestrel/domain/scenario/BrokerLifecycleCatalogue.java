// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.scenario;

import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.time.Duration;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

final class BrokerLifecycleCatalogue {
    static final String REPLACE="client.broker-incarnation-recovery", RETIRE="client.broker-retirement-recovery", ADD="client.new-broker-discovery";
    static final List<String> IDS=List.of(REPLACE,RETIRE,ADD);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    private final String topic;private final TopicPartition p;private final PlanBuilder plan=new PlanBuilder();private final List<Step> steps=new ArrayList<>();private final List<String> values=new ArrayList<>();
    private BrokerLifecycleCatalogue(String topic){this.topic=topic;p=new TopicPartition(topic,0);}
    static Catalogue.Entry instantiate(String id,Map<String,String> args){return new BrokerLifecycleCatalogue(Fragment.binding(List.of(TOPIC),args).apply("${topic}")).build(id);}
    private Catalogue.Entry build(String id){
        if(!IDS.contains(id))throw new IllegalArgumentException("unknown broker lifecycle recipe");
        boolean replace=id.equals(REPLACE),retire=id.equals(RETIRE);int old=replace?1:retire?2:0, next=replace?1:retire?-1:2,changed=replace?1:2;
        if(retire){
            // Publish only the initial bootstrap endpoints; add the retiring broker before any application client opens.
            steps.add(new Step.StartWorkload());plan.operation(new Checkpoint("setup"));steps.add(new Step.AwaitWorkloadCheckpoint("setup"));steps.add(new Step.Mutate(ClusterMutation.AddBroker.withId(2)));steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(old))));steps.add(new Step.ResumeWorkload("setup"));
        }else {steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(old))));if(replace)steps.add(topology("session-start"));steps.add(new Step.StartWorkload());}
        plan.operation(new Open("writer"));plan.operation(new OpenDirectConsumer("reader",List.of(new DirectPartition(0,0)),ResetPolicy.EARLIEST,0,200,3000));
        batch(retire||replace?3:2,retire?60000:30000,30000);
        var transition=new ArrayList<Step>();
        if(replace)transition.add(new Step.AwaitIncrementalFetch(old,Duration.ofSeconds(45),1,0,Optional.of("session-start")));
        transition.add(topology("before"));
        if(replace||retire)transition.add(live(new ClusterMutation.RemoveBroker(new BrokerId(changed))));
        transition.add(topology("absent"));
        if(!retire)transition.add(live(ClusterMutation.AddBroker.withId(changed)));
        // Removal may itself move leadership. Set the successor only if this is an explicit move, not for retirement.
        if(!retire)transition.add(live(new ClusterMutation.MoveLeader(p,new BrokerId(next))));
        transition.add(topology("ready"));
        at("transition",transition.toArray(Step[]::new));
        batch(retire?3:2,replace?60000:90000,replace?60000:90000);at("recovered",topology("recovered"));
        batch(1,retire?30000:replace?60000:90000,retire?30000:replace?60000:90000);at("final",topology("terminal"));
        plan.operation(new Close("reader"));plan.operation(new Close("writer"));steps.add(new Step.AwaitWorkload());
        steps.add(new Step.Witness("log",new StateRequest(new StateQuery.LogRead(p,16,ReadIsolation.READ_UNCOMMITTED),ConsistencyGuarantee.UNORDERED),Step.WitnessTiming.AFTER_WORKLOAD));
        steps.add(new Step.Witness("end",new StateRequest(new StateQuery.PartitionOffsets(Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.AFTER_WORKLOAD));
        var assertions=new ArrayList<Assertion>(List.of(new BrokerLifecycleOracle(p,changed,old,next,replace?BrokerLifecycleOracle.Kind.REPLACE:retire?BrokerLifecycleOracle.Kind.RETIRE:BrokerLifecycleOracle.Kind.ADD,"before","absent","ready","recovered","terminal"),new LogValuesOracle("log",p,values,Set.of()),new StateInvariantOracle("exact durable extent",List.of(new StateInvariant.EndOffset("end",p,Comparison.EXACTLY,values.size())))));
        plan.assertions(topic).answers().ifPresent(assertions::add);
        String description="Long-lived native idempotent producer and direct consumer recover across "+(replace?"same-ID same-endpoint broker replacement":retire?"leader retirement":"addition of a previously absent broker and leader movement")+" without externally supplied Metadata; independent membership, connection and data-plane evidence and exact durable log support the verdict.";
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(9));
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(plan.build(topic,List.of(Actor.recoveringProducer("writer",120000,200,false).withMetadataMaxAge(3000),Actor.directConsumer("reader")))));
    }
    private void batch(int count,int bound,int readBound){int start=values.size();for(int i=0;i<count;i++){String v="r"+values.size();values.add(v);plan.operation(new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(0),v)),bound));}plan.operation(new PollRecords("reader",values.size()-start,false,true,readBound)).expecting(Expect.delivered(ActionAnswers.run(0,start,values.subList(start,values.size())),ActionAnswerOracle.PollErrors.ANY));}
    private void at(String name,Step... body){plan.operation(new Checkpoint(name));steps.add(new Step.AwaitWorkloadCheckpoint(name,Step.CheckpointMode.LIVE_CONTROL_LANE));steps.addAll(List.of(body));steps.add(new Step.ResumeWorkload(name));}
    private Step live(ClusterMutation m){return new Step.Mutate(m,Step.MutationTiming.DURING_WORKLOAD);}
    private Step.Witness topology(String name){return new Step.Witness(name,new StateRequest(StateQuery.Topology.ofTopics(topic),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
}
