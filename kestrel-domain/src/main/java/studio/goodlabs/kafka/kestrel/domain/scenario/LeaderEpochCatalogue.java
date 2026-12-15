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
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
final class LeaderEpochCatalogue {
    static final String ID="metadata.leader-epoch-history";
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    static Catalogue.Entry instantiate(String id,Map<String,String> args){
        String topic=Fragment.binding(List.of(TOPIC),args).apply("${topic}");var p=new TopicPartition(topic,0);var plan=new PlanBuilder();
        plan.operation(new Open("writer"));plan.operation(new Metadata("writer"));for(var a:List.of(write("a"),write("b"),write("c"),new Open("probe")))plan.operation(a);
        var first=plan.operation(new CaptureLeaderEpoch("probe",0,Optional.empty(),0,20000));plan.operation(new Checkpoint("old-epoch"));
        var second=plan.operation(new CaptureLeaderEpoch("probe",0,Optional.of(first.ref()),1,20000));
        for(var a:List.of(write("d"),write("e"),new Checkpoint("new-epoch"),new WireConnect("probe",0,20000)))plan.operation(a);
        // the end offsets the two lookups must answer, on the retained route and on the direct one: the current log end for the current epoch, the divergence point for the previous
        plan.operation(new EpochEndOffset("probe",0,second.ref(),second.ref(),20000)).expecting(Expect.epochEndOffset(5));
        plan.operation(new EpochEndOffset("probe",0,second.ref(),first.ref(),20000)).expecting(Expect.epochEndOffset(3));
        plan.operation(new Close("probe"));plan.operation(new Close("writer"));
        var move=new ClusterMutation.MoveLeader(p,new BrokerId(0));
        var steps=List.<Step>of(new Step.Mutate(move),new Step.StartWorkload(),new Step.AwaitWorkloadCheckpoint("old-epoch"),topology("old",topic,Step.WitnessTiming.WHEN_REACHED),offset("old-end",p,Step.WitnessTiming.WHEN_REACHED),new Step.Mutate(move),new Step.ResumeWorkload("old-epoch"),new Step.AwaitWorkloadCheckpoint("new-epoch"),topology("new",topic,Step.WitnessTiming.WHEN_REACHED),offset("new-end",p,Step.WitnessTiming.WHEN_REACHED),new Step.ResumeWorkload("new-epoch"),new Step.AwaitWorkload(),topology("final",topic,Step.WitnessTiming.AFTER_WORKLOAD),new Step.Witness("log",StateRequest.unordered(new StateQuery.LogRead(p,16,ReadIsolation.READ_UNCOMMITTED)),Step.WitnessTiming.AFTER_WORKLOAD));
        var assertions=List.<Assertion>of(new LeaderEpochHistoryOracle("probe",p,first.ref(),second.ref(),"old","new","final",0,4),new StateInvariantOracle("end offsets across epoch advance",List.of(new StateInvariant.EndOffset("old-end",p,Comparison.EXACTLY,3),new StateInvariant.EndOffset("new-end",p,Comparison.EXACTLY,5))),new LogValuesOracle("log",p,List.of("a","b","c","d","e"),Set.of()),plan.assertions(topic).answers().orElseThrow());
        String description="The same leader advances one epoch; exact Metadata captures its actual old and new epochs, and exact v4 OffsetForLeaderEpoch on the retained leader route and direct broker both return the current log end and previous epoch divergence point.";
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(5));return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(plan.build(topic,List.of(Actor.producer("writer",1),Actor.wire("probe")))));
    }
    private static Produce write(String v){return new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(0),v)),30000);}
    private static Step.Witness topology(String n,String t,Step.WitnessTiming timing){return new Step.Witness(n,new StateRequest(new StateQuery.Topology(Set.of(t),Set.of()),ConsistencyGuarantee.AT_LEAST_FRONTIER),timing);}
    private static Step.Witness offset(String n,TopicPartition p,Step.WitnessTiming timing){return new Step.Witness(n,new StateRequest(new StateQuery.PartitionOffsets(Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER),timing);}
}
