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
        String topic=Fragment.binding(List.of(TOPIC),args).apply("${topic}");var p=new TopicPartition(topic,0);var actions=new ArrayList<Action>();
        actions.add(new Open("writer"));actions.add(new Metadata("writer"));actions.addAll(List.of(write("a"),write("b"),write("c"),new Open("probe")));int first=actions.size()+1;actions.add(new CaptureLeaderEpoch("probe",0,Optional.empty(),0,20000));actions.add(new Checkpoint("old-epoch"));
        int second=actions.size()+1;actions.add(new CaptureLeaderEpoch("probe",0,Optional.of(ActionRef.generated(first)),1,20000));actions.addAll(List.of(write("d"),write("e"),new Checkpoint("new-epoch"),new WireConnect("probe",0,20000),new EpochEndOffset("probe",0,ActionRef.generated(second),ActionRef.generated(second),20000),new EpochEndOffset("probe",0,ActionRef.generated(second),ActionRef.generated(first),20000),new Close("probe"),new Close("writer")));
        // the end offsets the two lookups must answer, on the retained route and on the direct one: the current log end for the current epoch, the divergence point for the previous
        var answers=new ActionAnswers().epochEndOffset(ActionRef.generated(second+5),5).epochEndOffset(ActionRef.generated(second+6),3);
        var move=new ClusterMutation.MoveLeader(p,new BrokerId(0));
        var steps=List.<Step>of(new Step.Mutate(move),new Step.StartWorkload(),new Step.AwaitWorkloadCheckpoint("old-epoch"),topology("old",topic,Step.WitnessTiming.WHEN_REACHED),offset("old-end",p,Step.WitnessTiming.WHEN_REACHED),new Step.Mutate(move),new Step.ResumeWorkload("old-epoch"),new Step.AwaitWorkloadCheckpoint("new-epoch"),topology("new",topic,Step.WitnessTiming.WHEN_REACHED),offset("new-end",p,Step.WitnessTiming.WHEN_REACHED),new Step.ResumeWorkload("new-epoch"),new Step.AwaitWorkload(),topology("final",topic,Step.WitnessTiming.AFTER_WORKLOAD),new Step.Witness("log",StateRequest.unordered(new StateQuery.LogRead(p,16,ReadIsolation.READ_UNCOMMITTED)),Step.WitnessTiming.AFTER_WORKLOAD));
        var assertions=List.<Assertion>of(new LeaderEpochHistoryOracle("probe",p,ActionRef.generated(first),ActionRef.generated(second),"old","new","final",0,4),new StateInvariantOracle("end offsets across epoch advance",List.of(new StateInvariant.EndOffset("old-end",p,Comparison.EXACTLY,3),new StateInvariant.EndOffset("new-end",p,Comparison.EXACTLY,5))),new LogValuesOracle("log",p,List.of("a","b","c","d","e"),Set.of()),answers.oracle().orElseThrow());
        String description="The same leader advances one epoch; exact Metadata captures its actual old and new epochs, and exact v4 OffsetForLeaderEpoch on the retained leader route and direct broker both return the current log end and previous epoch divergence point.";
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(5));return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,List.of(Actor.producer("writer",1),Actor.wire("probe")),actions)));
    }
    private static Produce write(String v){return new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(0),v)),30000);}
    private static Step.Witness topology(String n,String t,Step.WitnessTiming timing){return new Step.Witness(n,new StateRequest(new StateQuery.Topology(Set.of(t),Set.of()),ConsistencyGuarantee.AT_LEAST_FRONTIER),timing);}
    private static Step.Witness offset(String n,TopicPartition p,Step.WitnessTiming timing){return new Step.Witness(n,new StateRequest(new StateQuery.PartitionOffsets(Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER),timing);}
}
