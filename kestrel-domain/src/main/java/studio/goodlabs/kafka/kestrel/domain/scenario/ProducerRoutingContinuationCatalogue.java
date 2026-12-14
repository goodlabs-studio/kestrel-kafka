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

/** Native producer recovery; a product can bind its own additional routing verdict. */
final class ProducerRoutingContinuationCatalogue {
    static final String SEQUENCE="produce.sequence-error-route-stability", ABSENT="metadata.absent-leader-recovery";
    static final List<String> IDS=List.of(SEQUENCE,ABSENT);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    private final String topic;
    private final TopicPartition p;
    private final List<Action> actions=new ArrayList<>();
    private final List<Step> steps=new ArrayList<>();
    private final List<Assertion> assertions=new ArrayList<>();
    private final ActionAnswers answers=new ActionAnswers();
    private final ReadExpectations reads=new ReadExpectations();
    private final List<Actor> actors=new ArrayList<>();
    private ProducerRoutingContinuationCatalogue(String topic) {this.topic=topic;p=new TopicPartition(topic,0);}
    static Catalogue.Entry instantiate(String id,Map<String,String> args) {
        return new ProducerRoutingContinuationCatalogue(Fragment.binding(List.of(TOPIC),args).apply("${topic}")).build(id);
    }
    private Catalogue.Entry build(String id) {
        steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(0))));
        steps.add(new Step.StartWorkload());
        actors.add(Actor.idempotentProducer("writer"));
        actions.add(new Open("writer"));actions.add(new Metadata("writer"));
        List<String> slots=List.of();List<String> values;String description;
        var rule=new RuleId("recovery-fault");
        if(id.equals(SEQUENCE)) {
            write("warm",30000);
            slots=List.of("routing-before","routing-after");
            at("routing-before",topology("initial-leader"),offsets("before"),new Step.Inject(new FaultRule(rule,RequestSelector.of(KafkaApiKey.of(0),topic,0,new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_APPLY,new RuleAction.ReturnError(KafkaErrorCode.of(45)))));
            write("after-ooosn",60000);
            steps.add(new Step.AwaitFaultApplied(rule,Duration.ofSeconds(20)));
            at("routing-after",offsets("recovered"),topology("recovered-leader"));
            assertions.add(new FaultAppliedAssertion(rule,1));
            assertions.add(new PartitionTrafficOracle(KafkaApiKey.of(0),p,"before","recovered",2,6,OptionalInt.of(0),true,Set.of(45,0)));
            assertions.add(new PartitionResponseWindowOracle(KafkaApiKey.of(0),p,"before","recovered",OptionalInt.of(0),45,1,1));
            assertions.add(new CountOracle(KafkaApiKey.of(3),CountOracle.Target.REQUESTS,Comparison.AT_MOST,3,"before","recovered",topic));
            assertions.add(new CountOracle(KafkaApiKey.of(10),CountOracle.Target.REQUESTS,Comparison.EXACTLY,0,"before","recovered"));
            assertions.add(new StateInvariantOracle("recovery retained leader and exactly two appends",List.of(new StateInvariant.LeaderIs("initial-leader",p,0),new StateInvariant.LeaderIs("recovered-leader",p,0),new StateInvariant.EndOffset("before",p,Comparison.EXACTLY,1),new StateInvariant.EndOffset("recovered",p,Comparison.EXACTLY,2))));
            readback(List.of("warm","after-ooosn"));
            write("continues",30000);
            values=List.of("warm","after-ooosn","continues");
            description="A single actual OUT_OF_ORDER_SEQUENCE_NUMBER refusal is recovered by the same native idempotent producer within 60 seconds and 2–6 requests on the unchanged leader. Metadata is bounded and FindCoordinator absent; external checkpoints allow an independent product routing verdict before verification clients are opened.";
        } else if(id.equals(ABSENT)) {
            write("before",30000);
            actors.add(Actor.wire("probe"));actions.add(new Open("probe"));
            metadata(OptionalInt.of(0));
            at("arm",topology("initial-leader"),offsets("before"),new Step.Inject(new FaultRule(rule,new RequestSelector(KafkaApiKey.of(3),Optional.of(topic),Optional.empty(),new Occurrence(1,OccurrenceScope.CLUSTER,4)),RequestPhase.BEFORE_SEND,new RuleAction.PatchResponse(List.of(new ResponsePatch.SetPartitionLeader(topic,0,99),new ResponsePatch.AdvanceLeaderEpoch(topic,0,5))))));
            // The native producer may refresh concurrently. Four exact probes drive the finite rule,
            // without requiring that all four were the selected requests; actual application is mandatory.
            for(int i=0;i<4;i++)metadata(OptionalInt.empty());
            steps.add(new Step.AwaitFaultApplied(rule,Duration.ofSeconds(10)));
            at("withdraw",new Step.DisarmFault(rule),topology("recovered-leader"));
            metadata(OptionalInt.of(0));actions.add(new Close("probe"));
            write("after",30000);
            values=List.of("before","after");
            assertions.add(new FaultAppliedAssertion(rule,4));
            assertions.add(new StateInvariantOracle("the advertised absent leader never changed actual leadership",List.of(new StateInvariant.LeaderIs("initial-leader",p,0),new StateInvariant.LeaderIs("recovered-leader",p,0),new StateInvariant.EndOffset("before",p,Comparison.EXACTLY,1))));
            description="Four real Metadata responses advertise an absent leader and an epoch five above the genuine epoch. Explicit withdrawal precedes a truthful Metadata response and the same idempotent producer continues with an exact durable log.";
        } else throw new IllegalArgumentException("unknown producer routing recipe");
        readback(values);actions.add(new Close("writer"));steps.add(new Step.AwaitWorkload());
        steps.add(new Step.Witness("durable",new StateRequest(new StateQuery.LogRead(p,16,ReadIsolation.READ_UNCOMMITTED),ConsistencyGuarantee.UNORDERED),Step.WitnessTiming.AFTER_WORKLOAD));
        steps.add(new Step.Witness("final-offset",new StateRequest(new StateQuery.PartitionOffsets(Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.AFTER_WORKLOAD));
        assertions.add(new LogValuesOracle("durable",p,values,Set.of()));
        assertions.add(new StateInvariantOracle("exact durable end",List.of(new StateInvariant.EndOffset("final-offset",p,Comparison.EXACTLY,values.size()))));
        reads.oracle(topic).ifPresent(assertions::add);
        answers.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(5));
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,actors,actions,slots)));
    }
    private void metadata(OptionalInt leader){actions.add(new WireMetadata("probe",topic,12,15000));answers.metadata(ActionRef.generated(actions.size()),0,List.of(new ActionAnswerOracle.MetadataPartition(0,0,leader,List.of(),List.of())),List.of(99));}
    private void write(String value,int bound){actions.add(new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(0),value)),bound));}
    private void readback(List<String> values){actions.add(new Readback(studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED,ActorWorkload.ReadExtent.of(java.util.stream.IntStream.range(0,values.size()).mapToObj(i->new Catalogue.ExpectedRecord(0,i,null,values.get(i))).toList())));reads.readback(ActionRef.generated(actions.size()),studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED,java.util.stream.IntStream.range(0,values.size()).mapToObj(i->new Catalogue.ExpectedRecord(0,i,null,values.get(i))).toList());}
    private void at(String name,Step... inside){actions.add(new Checkpoint(name));steps.add(new Step.AwaitWorkloadCheckpoint(name));steps.addAll(List.of(inside));steps.add(new Step.ResumeWorkload(name));}
    private Step.Witness offsets(String name){return new Step.Witness(name,new StateRequest(new StateQuery.PartitionOffsets(Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private Step.Witness topology(String name){return new Step.Witness(name,new StateRequest(StateQuery.Topology.ofTopics(topic),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
}
