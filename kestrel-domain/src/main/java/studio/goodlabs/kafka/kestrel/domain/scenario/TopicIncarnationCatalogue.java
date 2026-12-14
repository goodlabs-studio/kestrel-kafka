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

final class TopicIncarnationCatalogue {
    static final String ID="metadata.topic-incarnation";
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    private final String topic;private final TopicPartition p;
    private final List<Action> actions=new ArrayList<>();private final List<Step> steps=new ArrayList<>();private final List<Assertion> assertions=new ArrayList<>(); private final ActionAnswers answers=new ActionAnswers();
    private TopicIncarnationCatalogue(String topic){this.topic=topic;p=new TopicPartition(topic,0);}
    static Catalogue.Entry instantiate(Map<String,String> args){return new TopicIncarnationCatalogue(Fragment.binding(List.of(TOPIC),args).apply("${topic}")).build();}
    private Catalogue.Entry build(){
        steps.add(new Step.StartWorkload());
        produce("old-writer",List.of("old0","old1","old2"));
        actions.add(new Open("old"));actions.add(new WireConnect("old",0,10000));int old=metadata("old");
        at("old-ready",layout("old-topology"),log("old-log"),offset("old-start"));
        assertions.add(new MetadataTopologyOracle("old",ActionRef.generated(old),topic,"old-topology"));
        fetch("old",old,0,0,OptionalLong.of(3),true,"old2","old-topology","old-topology","old-start","old-end");
        actions.add(new Close("old"));
        at("old-pointer",new Step.Mutate(new ClusterMutation.DeleteTopic(topic),Step.MutationTiming.QUIESCENT),layout("absent"),new Step.Mutate(new ClusterMutation.CreateTopic(new TopicSpec(topic,1)),Step.MutationTiming.QUIESCENT),layout("new-empty-topology"),offset("new-empty"));
        produce("new-writer",List.of("new0","new1"));
        actions.add(new Open("new"));int fresh=metadata("new");actions.add(new WireConnect("new",0,10000));
        at("new-ready",layout("new-topology"),offset("new-start"));assertions.add(new MetadataTopologyOracle("new",ActionRef.generated(fresh),topic,"new-topology"));
        fetch("new",old,0,100,OptionalLong.empty(),false,"","old-topology","new-topology","new-start","retired-end");
        fetch("new",fresh,0,0,OptionalLong.of(2),true,"","new-topology","new-topology","retired-end","current-end");
        fetch("new",fresh,3,1,OptionalLong.empty(),false,"","new-topology","new-topology","current-end","range-end");
        actions.add(new Close("new"));actions.add(new OpenDirectConsumer("reader",List.of(new DirectPartition(0,0)),ResetPolicy.EARLIEST,0));
        actions.add(new PollRecords("reader",2,45000));answers.deliveredPositions(ActionRef.generated(actions.size()),List.of(ActionAnswers.at(0,0,""),ActionAnswers.at(0,1,"")));
        actions.add(new NativeListOffset("reader",0,-2,10000));answers.listOffset(ActionRef.generated(actions.size()),0);actions.add(new NativeListOffset("reader",0,-1,10000));answers.listOffset(ActionRef.generated(actions.size()),2);actions.add(new Close("reader"));
        at("new-pointer",layout("final-topology"),offset("final-offset"));steps.add(new Step.AwaitWorkload());
        assertions.add(new LogValuesOracle("old-log",p,List.of("old0","old1","old2"),Set.of()));
        assertions.add(new StateInvariantOracle("topic lifecycle and extents",List.of(new StateInvariant.TopicLayout("absent",topic,OptionalInt.empty()),new StateInvariant.TopicLayout("new-empty-topology",topic,OptionalInt.of(1)),new StateInvariant.TopicIdentityUnchanged("new-empty-topology","new-topology",topic),new StateInvariant.TopicIdentityUnchanged("new-topology","final-topology",topic),new StateInvariant.EndOffset("old-start",p,Comparison.EXACTLY,3),new StateInvariant.EndOffset("new-empty",p,Comparison.EXACTLY,0),new StateInvariant.EndOffset("final-offset",p,Comparison.EXACTLY,2))));
        String description="Delete and recreate a topic under the same name; verify independent old/new identity and extents, exact Fetch v13 with retired ID and old offset refusal, and native position readback. Product adapters may independently verify their persisted identity pointers. No new-incarnation record-value claim is made.";
        answers.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(ID,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(5));
        return new Catalogue.Entry(ID,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,List.of(Actor.producer("old-writer",1),Actor.producer("new-writer",1),Actor.wire("old"),Actor.wire("new"),Actor.directConsumer("reader")),actions,List.of("old-pointer","new-pointer"))));
    }
    private void produce(String actor,List<String> values){actions.add(new Open(actor));actions.add(new Produce(actor,values.stream().map(v->new ActorWorkload.Record(new Fixed(0),v)).toList(),30000));actions.add(new Close(actor));}
    private int metadata(String actor){actions.add(new WireMetadata(actor,topic,12,10000));answers.metadata(ActionRef.generated(actions.size()),0,List.of(new ActionAnswerOracle.MetadataPartition(0,0,OptionalInt.empty(),List.of(),List.of())),List.of());return actions.size();}
    private void fetch(String actor,int metadata,long pos,int error,OptionalLong watermark,boolean records,String token,String source,String current,String before,String after){actions.add(new WirePartitionRead(actor,0,PartitionReadOperation.FETCH,13,-1,10000,Optional.of(ActionRef.generated(metadata)),pos));int ordinal=actions.size();at(after,offset(after));assertions.add(new TopicIdFetchOracle(actor,ActionRef.generated(ordinal),p,source,current,before,after,error,watermark,records,token));}
    private void at(String name,Step... body){actions.add(new Checkpoint(name));steps.add(new Step.AwaitWorkloadCheckpoint(name));steps.addAll(List.of(body));steps.add(new Step.ResumeWorkload(name));}
    private Step.Witness layout(String name){return new Step.Witness(name,new StateRequest(new StateQuery.Topology(Set.of(topic),Set.of()),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private Step.Witness offset(String name){return new Step.Witness(name,new StateRequest(new StateQuery.PartitionOffsets(Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private Step.Witness log(String name){return new Step.Witness(name,StateRequest.unordered(new StateQuery.LogRead(p,8,ReadIsolation.READ_UNCOMMITTED)),Step.WitnessTiming.WHEN_REACHED);}
}
