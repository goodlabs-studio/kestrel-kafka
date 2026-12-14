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
final class DepartedCommitCatalogue {
    static final String ID="consumer.departed-offset-commit";
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    private final String topic,a,b;private final TopicPartition partition;
    private final List<Action> actions=new ArrayList<>();    private final WireExpectations wire=new WireExpectations();private final ActionAnswers answers=new ActionAnswers();private final List<Step> steps=new ArrayList<>();
    private DepartedCommitCatalogue(String topic){this.topic=topic;a=topic+"-a";b=topic+"-b";partition=new TopicPartition(topic,0);}
    static Catalogue.Entry instantiate(Map<String,String> args){return new DepartedCommitCatalogue(Fragment.binding(List.of(TOPIC),args).apply("${topic}")).build();}
    private Catalogue.Entry build(){var hold=new RuleId("held-commit");var reject=new RuleId("reject-commit");steps.add(new Step.PlaceGroupCoordinator(a,0));steps.add(new Step.PlaceGroupCoordinator(b,0));steps.add(new Step.StartWorkload());actions.add(new Open("departing"));at("route",false,witness("route",new StateQuery.Topology(Set.of(topic),Set.of(a,b))));discover("departing");at("arm",false,new Step.Inject(new FaultRule(hold,RequestSelector.ofGroup(KafkaApiKey.of(8),a,new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_SEND,RuleAction.WithholdResponse.retainingOnPeerClose(Duration.ofSeconds(60)))));
        actions.add(new OffsetRequest("departing",a,OffsetMode.START_COMMIT,OptionalLong.of(7),Optional.empty(),60000));int start=actions.size();at("held",true,new Step.AwaitHold(hold,Optional.of(Duration.ofSeconds(20))),witness("held-a",new StateQuery.CommittedOffsets(a,Set.of(partition))));actions.add(new OffsetRequest("departing",a,OffsetMode.DEPART,OptionalLong.empty(),Optional.of(ActionRef.generated(start)),20000));int departed=actions.size();at("departure",false,new Step.ReleaseHold(hold,Optional.empty(),Optional.of(Duration.ofSeconds(30))));
        actions.add(new Open("fresh"));discover("fresh");actions.add(new OffsetRequest("fresh",a,OffsetMode.FETCH,OptionalLong.empty(),Optional.empty(),20000));answers.offsetFetch(ActionRef.generated(actions.size()),0,7);int fa=actions.size();actions.add(new OffsetRequest("fresh",b,OffsetMode.FETCH,OptionalLong.empty(),Optional.empty(),20000));answers.offsetFetch(ActionRef.generated(actions.size()),0,-1);int fb=actions.size();at("arm-reject",false,new Step.Inject(new FaultRule(reject,RequestSelector.ofGroup(KafkaApiKey.of(8),b,new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_APPLY,new RuleAction.ReturnError(KafkaErrorCode.of(22)))));actions.add(new OffsetRequest("fresh",b,OffsetMode.COMMIT,OptionalLong.of(9),Optional.empty(),20000));answers.offsetCommit(ActionRef.generated(actions.size()),22);int r=actions.size();actions.add(new Close("fresh"));at("final",false,witness("final-a",new StateQuery.CommittedOffsets(a,Set.of(partition))),witness("final-b",new StateQuery.CommittedOffsets(b,Set.of(partition))));steps.add(new Step.AwaitWorkload());
        String desc="A committed offset survives a retained answer released after peer departure; a fresh connection sees only its own exact group responses.";var assertions=wire.with(new DepartedCommitOracle(hold,reject,"departing",ActionRef.generated(departed),"fresh",ActionRef.generated(fa),ActionRef.generated(fb),ActionRef.generated(r),a,b,partition,7,"held-a","final-a","final-b"));answers.oracle().ifPresent(assertions::add);var scenario=new Scenario(ID,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(4));return new Catalogue.Entry(ID,"1",desc,scenario,List.of(TOPIC),Map.of("topic",topic),topic,a,List.of(desc),Optional.of(PlanBuilder.generated(topic,List.of(Actor.classicGroupWire("departing",a),Actor.classicGroupWire("fresh",a)),actions,List.of("departure"))));}
    private void discover(String actor){actions.add(new GroupExchange(actor,GroupOperation.DISCOVER,OptionalLong.empty(),false,20000,"route"));wire.group(ActionRef.generated(actions.size()),0);}
    private void at(String name,boolean live,Step... body){actions.add(new Checkpoint(name));steps.add(new Step.AwaitWorkloadCheckpoint(name,live?Step.CheckpointMode.LIVE_CONTROL_LANE:Step.CheckpointMode.QUIESCENT));steps.addAll(List.of(body));steps.add(new Step.ResumeWorkload(name));}
    private Step.Witness witness(String name,StateQuery query){return new Step.Witness(name,new StateRequest(query,ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
}
