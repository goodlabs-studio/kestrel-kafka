// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;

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
        var actions=new ArrayList<Action>();var steps=new ArrayList<Step>();var assertions=new ArrayList<Assertion>();
        steps.addAll(List.of(new Step.PlaceGroupCoordinator(a,0),new Step.PlaceGroupCoordinator(b,0),new Step.PlaceGroupCoordinator(c,1),new Step.StartWorkload()));
        actions.add(new Open("seed"));actions.add(new Metadata("seed"));
        for(int i=0;i<10;i++)actions.add(new Produce("seed",List.of(new ActorWorkload.Record(new Fixed(0),"r"+i)),45000));
        actions.add(new Close("seed"));actions.add(new Open("probe"));
        boundary(actions,steps,"setup",topology("setup",groups));
        int initialLookup=actions.size()+1;var initialKeys=List.of(new CoordinatorKey(a,0),new CoordinatorKey(b,0),new CoordinatorKey(c,0));
        actions.add(new LookupCoordinator("probe",CoordinatorKind.GROUP,4,keyNames(initialKeys),false,20000));
        boundary(actions,steps,"discovered",topology("discovered",groups));
        assertions.add(new CoordinatorLookupOracle("probe",ActionRef.generated(initialLookup),"setup","discovered",CoordinatorKind.GROUP,4,initialKeys,Optional.empty()));
        var wire=new WireExpectations();String[] names={"first","second","third-seed"};String[] ids={a,b,c};int[] nodes={0,0,1};
        for(int i=0;i<3;i++){
            actions.add(new Open(names[i]));int ordinal=actions.size()+1;
            actions.add(new BindGroupCoordinator(names[i],"probe",ActionRef.generated(initialLookup),20000));
            actions.add(new GroupExchange(names[i],GroupOperation.COMMIT,OptionalLong.of(10+i),true,20000,""));wire.group(ActionRef.generated(actions.size()),0);
            assertions.add(new GroupBindingOracle(names[i],ActionRef.generated(ordinal),"probe",ActionRef.generated(initialLookup),ids[i],nodes[i],"discovered","before"));
        }
        actions.add(new Close("second"));actions.add(new Close("third-seed"));
        var fault=new RuleId("loading-group");
        var beforeSteps=new ArrayList<Step>();beforeSteps.add(topology("before",groups));
        for(int i=0;i<3;i++)beforeSteps.add(committed("before-"+i,ids[i],partition));
        beforeSteps.add(new Step.Inject(new FaultRule(fault,RequestSelector.ofGroup(KafkaApiKey.of(9),b,new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_APPLY,new RuleAction.ReturnPartitionError(KafkaErrorCode.of(14)))));
        boundary(actions,steps,"before",beforeSteps.toArray(Step[]::new));
        var mixed=List.of(ok(a,10),error(b,14),error(c,16));int first=actions.size()+1;
        actions.add(new BatchOffsetFetch("first",0,groupNames(mixed),20000));boundary(actions,steps,"mixed",topology("mixed",groups));
        assertions.add(new BatchOffsetFetchOracle("first",ActionRef.generated(first),partition,0,"before","mixed",mixed,Optional.of(fault),Optional.empty()));
        var retry=List.of(ok(a,10),ok(b,11));int second=actions.size()+1;
        actions.add(new BatchOffsetFetch("first",0,groupNames(retry),20000));boundary(actions,steps,"retried",topology("retried",groups));
        assertions.add(new BatchOffsetFetchOracle("first",ActionRef.generated(second),partition,0,"mixed","retried",retry,Optional.empty(),Optional.of("before")));
        int finalLookup=actions.size()+1;var finalKeys=List.of(new CoordinatorKey(c,0));
        actions.add(new LookupCoordinator("probe",CoordinatorKind.GROUP,3,keyNames(finalKeys),true,20000));boundary(actions,steps,"rediscovered",topology("rediscovered",groups));
        assertions.add(new CoordinatorLookupOracle("probe",ActionRef.generated(finalLookup),"retried","rediscovered",CoordinatorKind.GROUP,3,finalKeys,Optional.empty()));
        actions.add(new Open("third"));int bind=actions.size()+1;actions.add(new BindGroupCoordinator("third","probe",ActionRef.generated(finalLookup),20000));
        int last=actions.size()+1;var recovered=List.of(ok(c,12));actions.add(new BatchOffsetFetch("third",0,groupNames(recovered),20000));
        var afterSteps=new ArrayList<Step>();afterSteps.add(topology("after",groups));for(int i=0;i<3;i++)afterSteps.add(committed("after-"+i,ids[i],partition));
        boundary(actions,steps,"after",afterSteps.toArray(Step[]::new));
        assertions.add(new GroupBindingOracle("third",ActionRef.generated(bind),"probe",ActionRef.generated(finalLookup),c,1,"rediscovered","after"));
        assertions.add(new BatchOffsetFetchOracle("third",ActionRef.generated(last),partition,1,"rediscovered","after",recovered,Optional.empty(),Optional.empty()));
        for(String group:List.of(a,b))assertions.add(new GroupTrafficOracle(group,"before","after",List.of(new GroupTrafficOracle.Expected(9,2,2,"before",Set.of()),new GroupTrafficOracle.Expected(10,0,0,"",Set.of())),List.of(9,9),false));
        var invariants=new ArrayList<StateInvariant>();for(int i=0;i<3;i++){invariants.add(new StateInvariant.CommittedOffset("before-"+i,partition,Comparison.EXACTLY,10+i));invariants.add(new StateInvariant.CommittedOffset("after-"+i,partition,Comparison.EXACTLY,10+i));}
        assertions.add(new StateInvariantOracle("all committed offsets unchanged",invariants));
        actions.add(new Close("first"));actions.add(new Close("third"));actions.add(new Close("probe"));steps.add(new Step.AwaitWorkload());
        wire.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(5));
        String description="One OffsetFetch v8 names three groups, yielding a success, a scoped loading error and a genuine wrong-coordinator error. A and B retry on their retained connection with no rediscovery, while only C discovers its own endpoint. Ordered response evidence and independent committed offsets prove per-group isolation.";
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,List.of(Actor.producer("seed",1),Actor.wire("probe"),Actor.classicGroupWire("first",a),Actor.classicGroupWire("second",b),Actor.classicGroupWire("third-seed",c),Actor.classicGroupWire("third",c)),actions)));
    }
    private static GroupOffsetResult ok(String group,long offset){return new GroupOffsetResult(group,0,OptionalLong.of(offset));}
    private static GroupOffsetResult error(String group,int code){return new GroupOffsetResult(group,code,OptionalLong.empty());}
    private static Step.Witness topology(String name,Set<String> groups){return witness(name,new StateQuery.Topology(Set.of(),groups));}
    private static Step.Witness committed(String name,String group,TopicPartition p){return witness(name,new StateQuery.CommittedOffsets(group,Set.of(p)));}
    private static Step.Witness witness(String name,StateQuery query){return new Step.Witness(name,new StateRequest(query,ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private static void boundary(List<Action> actions,List<Step> steps,String name,Step... inside){actions.add(new Checkpoint(name));steps.add(new Step.AwaitWorkloadCheckpoint(name));steps.addAll(List.of(inside));steps.add(new Step.ResumeWorkload(name));}
}
