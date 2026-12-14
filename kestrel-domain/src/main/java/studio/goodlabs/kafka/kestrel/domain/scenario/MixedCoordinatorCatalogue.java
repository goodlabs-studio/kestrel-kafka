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

/** Mixed per-key coordinator responses and actual group operations through their returned endpoints. */
final class MixedCoordinatorCatalogue {
    static final String ID="consumer.mixed-coordinator-discovery";
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    static Catalogue.Entry instantiate(String id,Map<String,String> args){
        String topic=Fragment.binding(List.of(TOPIC),args).apply("${topic}");String a="a-"+topic,b="b-"+topic,c="c-"+topic;
        var groups=Set.of(a,b,c);var actions=new ArrayList<Action>();var steps=new ArrayList<Step>();var assertions=new ArrayList<Assertion>();
        steps.addAll(List.of(new Step.PlaceGroupCoordinator(a,0),new Step.PlaceGroupCoordinator(b,1),new Step.PlaceGroupCoordinator(c,1),new Step.StartWorkload()));
        actions.add(new Open("seed"));actions.add(new Metadata("seed"));
        for(int i=0;i<10;i++)actions.add(new Produce("seed",List.of(new ActorWorkload.Record(new Fixed(0),"r"+i)),45000));
        actions.add(new Close("seed"));actions.add(new Open("probe"));
        var fault=new RuleId("mixed-coordinator-answer");
        at(actions,steps,"before",topology("before",groups),new Step.Inject(new FaultRule(fault,new RequestSelector(KafkaApiKey.of(10),Optional.empty(),Optional.empty(),new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_SEND,new RuleAction.PatchResponse(List.of(new ResponsePatch.SetCoordinatorError(b,KafkaErrorCode.of(15)))))));
        var keys=List.of(new CoordinatorKey(a,0),new CoordinatorKey(b,15),new CoordinatorKey(c,0));int first=actions.size()+1;
        actions.add(new LookupCoordinator("probe",CoordinatorKind.GROUP,4,keyNames(keys),false,20000));
        at(actions,steps,"mixed",topology("mixed",groups));
        assertions.add(new CoordinatorLookupOracle("probe",ActionRef.generated(first),"before","mixed",CoordinatorKind.GROUP,4,keys,Optional.of(fault)));
        var wire=new WireExpectations();
        join(actions,steps,assertions,wire,"member-a",a,0,first,"mixed","joined-a",groups);
        join(actions,steps,assertions,wire,"member-c",c,1,first,"joined-a","joined-c",groups);
        // Check the first member again after the second has joined, as in the original test.
        steps.add(steps.size()-1,witness("both-members-a",new StateQuery.GroupState(a)));
        assertions.add(StateFacts.members(a,"both-members-a",1,"joined-a-membership",StateInvariant.MembershipRelation.SAME,""));
        int retry=actions.size()+1;var retryKeys=List.of(new CoordinatorKey(b,0));actions.add(new LookupCoordinator("probe",CoordinatorKind.GROUP,4,keyNames(retryKeys),false,20000));
        at(actions,steps,"recovered",topology("recovered",groups));
        assertions.add(new CoordinatorLookupOracle("probe",ActionRef.generated(retry),"joined-c","recovered",CoordinatorKind.GROUP,4,retryKeys,Optional.empty()));
        // B was deliberately failed and must later name broker 1; use an explicit placement verdict on the successful retry.
        assertions.add(StateFacts.groupPlacement(b,1,"before","recovered"));
        actions.add(new Close("member-a"));actions.add(new Close("member-c"));actions.add(new Close("probe"));steps.add(new Step.AwaitWorkload());
        wire.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(5));
        String description="An exact FindCoordinator v4 batch spans two independently established group coordinators and one per-key failure. Both successful entries bind classic group actors directly, and exact JoinGroup/SyncGroup and membership evidence prove they work there. A later lookup for the failed group succeeds on its own coordinator.";
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,List.of(Actor.producer("seed",1),Actor.wire("probe"),Actor.classicGroupWire("member-a",a),Actor.classicGroupWire("member-c",c)),actions)));
    }
    private static void join(List<Action> a,List<Step> s,List<Assertion> verdicts,WireExpectations wire,String actor,String group,int broker,int lookup,String before,String after,Set<String> groups){
        a.add(new Open(actor));int ordinal=a.size()+1;a.add(new BindGroupCoordinator(actor,"probe",ActionRef.generated(lookup),20000));
        a.add(new GroupExchange(actor,GroupOperation.JOIN_PHASE_ONE,OptionalLong.empty(),false,20000,""));wire.group(ActionRef.generated(a.size()),79);
        a.add(new GroupExchange(actor,GroupOperation.JOIN,OptionalLong.empty(),false,20000,""));wire.group(ActionRef.generated(a.size()),0);
        a.add(new GroupExchange(actor,GroupOperation.SYNC,OptionalLong.empty(),false,20000,""));wire.group(ActionRef.generated(a.size()),0);
        at(a,s,after,topology(after,groups),witness(after+"-membership",new StateQuery.GroupState(group)));
        verdicts.add(new GroupBindingOracle(actor,ActionRef.generated(ordinal),"probe",ActionRef.generated(lookup),group,broker,before,after));
        verdicts.add(new GroupTrafficOracle(group,before,after,List.of(new GroupTrafficOracle.Expected(11,2,2,before,Set.of(0,79)),new GroupTrafficOracle.Expected(14,1,1,before,Set.of(0))),List.of(11,11,14),false));
        verdicts.add(StateFacts.members(group,after+"-membership",1,"",StateInvariant.MembershipRelation.ANY,before));
    }
    private static void at(List<Action> a,List<Step> s,String name,Step... inside){a.add(new Checkpoint(name));s.add(new Step.AwaitWorkloadCheckpoint(name));s.addAll(List.of(inside));s.add(new Step.ResumeWorkload(name));}
    private static Step.Witness topology(String name,Set<String> groups){return witness(name,new StateQuery.Topology(Set.of(),groups));}
    private static Step.Witness witness(String name,StateQuery q){return new Step.Witness(name,new StateRequest(q,ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
}
