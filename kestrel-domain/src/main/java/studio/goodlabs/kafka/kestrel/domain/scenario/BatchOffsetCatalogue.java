// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.time.Duration;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** Mixed OffsetFetch on retained coordinator connections, with per-key state and traffic witnesses. */
final class BatchOffsetCatalogue {
    static final String ID="consumer.mixed-offset-fetch";
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    static Catalogue.Entry instantiate(String id,Map<String,String> args){
        String topic=Fragment.binding(List.of(TOPIC),args).apply("${topic}"),a="a-"+topic,b="b-"+topic,c="c-"+topic;
        var partition=new TopicPartition(topic,0);var groups=Set.of(a,b,c);
        var plan=new PlanBuilder();var steps=new ArrayList<Step>();var assertions=new ArrayList<Assertion>();
        steps.addAll(List.of(new Step.PlaceGroupCoordinator(a,0),new Step.PlaceGroupCoordinator(b,0),new Step.PlaceGroupCoordinator(c,1),new Step.StartWorkload()));
        plan.operation(new Open("seed"));plan.operation(new Metadata("seed"));
        for(int i=0;i<10;i++)plan.operation(new Produce("seed",List.of(new ActorWorkload.Record(new Fixed(0),"r"+i)),45000));
        plan.operation(new Close("seed"));plan.operation(new Open("probe"));
        boundary(plan,steps,"setup",topology("setup",groups));
        var initialKeys=List.of(new CoordinatorKey(a,0),new CoordinatorKey(b,0),new CoordinatorKey(c,0));
        var initialLookup=plan.operation(new LookupCoordinator("probe",CoordinatorKind.GROUP,4,keyNames(initialKeys),false,20000));
        boundary(plan,steps,"discovered",topology("discovered",groups));
        assertions.add(new CoordinatorLookupOracle("probe",initialLookup.ref(),"setup","discovered",CoordinatorKind.GROUP,4,initialKeys,Optional.empty()));
       String[] names={"first","second","third-seed"};String[] ids={a,b,c};int[] nodes={0,0,1};
        for(int i=0;i<3;i++){
            plan.operation(new Open(names[i]));
            var ordinal=plan.operation(new BindGroupCoordinator(names[i],"probe",initialLookup.ref(),20000));
            plan.operation(new GroupExchange(names[i],GroupOperation.COMMIT,OptionalLong.of(10+i),true,20000,"")).expecting(Expect.wireError(ActorWireReport.Kind.GROUP,0));
            assertions.add(new GroupBindingOracle(names[i],ordinal.ref(),"probe",initialLookup.ref(),ids[i],nodes[i],"discovered","before"));
        }
        plan.operation(new Close("second"));plan.operation(new Close("third-seed"));
        var fault=new RuleId("loading-group");
        var beforeSteps=new ArrayList<Step>();beforeSteps.add(topology("before",groups));
        for(int i=0;i<3;i++)beforeSteps.add(committed("before-"+i,ids[i],partition));
        beforeSteps.add(new Step.Inject(new FaultRule(fault,RequestSelector.ofGroup(KafkaApiKey.of(9),b,new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_APPLY,new RuleAction.ReturnPartitionError(KafkaErrorCode.of(14)))));
        boundary(plan,steps,"before",beforeSteps.toArray(Step[]::new));
        var mixed=List.of(ok(a,10),error(b,14),error(c,16));
        var first=plan.operation(new BatchOffsetFetch("first",0,groupNames(mixed),20000));boundary(plan,steps,"mixed",topology("mixed",groups));
        assertions.add(new BatchOffsetFetchOracle("first",first.ref(),partition,0,"before","mixed",mixed,Optional.of(fault),Optional.empty()));
        var retry=List.of(ok(a,10),ok(b,11));
        var second=plan.operation(new BatchOffsetFetch("first",0,groupNames(retry),20000));boundary(plan,steps,"retried",topology("retried",groups));
        assertions.add(new BatchOffsetFetchOracle("first",second.ref(),partition,0,"mixed","retried",retry,Optional.empty(),Optional.of("before")));
        var finalKeys=List.of(new CoordinatorKey(c,0));
        var finalLookup=plan.operation(new LookupCoordinator("probe",CoordinatorKind.GROUP,3,keyNames(finalKeys),true,20000));boundary(plan,steps,"rediscovered",topology("rediscovered",groups));
        assertions.add(new CoordinatorLookupOracle("probe",finalLookup.ref(),"retried","rediscovered",CoordinatorKind.GROUP,3,finalKeys,Optional.empty()));
        plan.operation(new Open("third"));var bind=plan.operation(new BindGroupCoordinator("third","probe",finalLookup.ref(),20000));
        var recovered=List.of(ok(c,12));var last=plan.operation(new BatchOffsetFetch("third",0,groupNames(recovered),20000));
        var afterSteps=new ArrayList<Step>();afterSteps.add(topology("after",groups));for(int i=0;i<3;i++)afterSteps.add(committed("after-"+i,ids[i],partition));
        boundary(plan,steps,"after",afterSteps.toArray(Step[]::new));
        assertions.add(new GroupBindingOracle("third",bind.ref(),"probe",finalLookup.ref(),c,1,"rediscovered","after"));
        assertions.add(new BatchOffsetFetchOracle("third",last.ref(),partition,1,"rediscovered","after",recovered,Optional.empty(),Optional.empty()));
        for(String group:List.of(a,b))assertions.add(new GroupTrafficOracle(group,"before","after",List.of(new GroupTrafficOracle.Expected(9,2,2,"before",Set.of()),new GroupTrafficOracle.Expected(10,0,0,"",Set.of())),List.of(9,9),false));
        var invariants=new ArrayList<StateInvariant>();for(int i=0;i<3;i++){invariants.add(new StateInvariant.CommittedOffset("before-"+i,partition,Comparison.EXACTLY,10+i));invariants.add(new StateInvariant.CommittedOffset("after-"+i,partition,Comparison.EXACTLY,10+i));}
        assertions.add(new StateInvariantOracle("all committed offsets unchanged",invariants));
        plan.operation(new Close("first"));plan.operation(new Close("third"));plan.operation(new Close("probe"));steps.add(new Step.AwaitWorkload());
        var compiled=plan.assertions(topic);compiled.wire().ifPresent(assertions::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(5));
        String description="One OffsetFetch v8 names three groups, yielding a success, a scoped loading error and a genuine wrong-coordinator error. A and B retry on their retained connection with no rediscovery, while only C discovers its own endpoint. Ordered response evidence and independent committed offsets prove per-group isolation.";
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(plan.build(topic,List.of(Actor.producer("seed",1),Actor.wire("probe"),Actor.classicGroupWire("first",a),Actor.classicGroupWire("second",b),Actor.classicGroupWire("third-seed",c),Actor.classicGroupWire("third",c)))));
    }
    private static GroupOffsetResult ok(String group,long offset){return new GroupOffsetResult(group,0,OptionalLong.of(offset));}
    private static GroupOffsetResult error(String group,int code){return new GroupOffsetResult(group,code,OptionalLong.empty());}
    private static Step.Witness topology(String name,Set<String> groups){return witness(name,new StateQuery.Topology(Set.of(),groups));}
    private static Step.Witness committed(String name,String group,TopicPartition p){return witness(name,new StateQuery.CommittedOffsets(group,Set.of(p)));}
    private static Step.Witness witness(String name,StateQuery query){return new Step.Witness(name,new StateRequest(query,ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private static void boundary(PlanBuilder plan,List<Step> steps,String name,Step... inside){plan.operation(new Checkpoint(name));steps.add(new Step.AwaitWorkloadCheckpoint(name));steps.addAll(List.of(inside));steps.add(new Step.ResumeWorkload(name));}
}
