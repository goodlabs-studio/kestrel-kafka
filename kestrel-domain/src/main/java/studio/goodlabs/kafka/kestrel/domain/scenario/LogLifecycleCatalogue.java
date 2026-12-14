// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.identity.WitnessRef;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** Compaction preserves offsets, not the number of surviving records. */
final class LogLifecycleCatalogue {
    static final String COMPACTION="fetch.compaction-offset-gaps";
    static final List<String> IDS=List.of(COMPACTION);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    static Catalogue.Entry instantiate(String id,Map<String,String> args) {
        if(!COMPACTION.equals(id)) throw new IllegalArgumentException("unknown log lifecycle recipe");
        String topic=Fragment.binding(List.of(TOPIC),args).apply("${topic}");
        var p=new TopicPartition(topic,0);
        var answers=new ActionAnswers();var actions=new ArrayList<Action>();
        var steps=new ArrayList<Step>();
        var initial=new ArrayList<StateValue.LogRecord>();
        var keys=List.of("a","b","a","b","a");
        var values=List.of("1","1","2","2","3");
        actions.add(new Open("writer"));
        for(int i=0;i<keys.size();i++) {
            actions.add(new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(0),values.get(i),keys.get(i)))));
            initial.add(new StateValue.LogRecord(i,keys.get(i).getBytes(StandardCharsets.UTF_8),values.get(i).getBytes(StandardCharsets.UTF_8)));
        }
        actions.add(new Checkpoint("seeded"));
        actions.add(new OpenDirectConsumer("reader",List.of(new DirectPartition(0,0)),ResetPolicy.EARLIEST,0));
        actions.add(new PollRecords("reader",3,45000));answers.delivered(ActionRef.generated(actions.size()),List.of(ActionAnswers.at(0,2,"2"),ActionAnswers.at(0,3,"2"),ActionAnswers.at(0,4,"3")));
        actions.add(new NativeListOffset("reader",0,-1,15000));answers.listOffset(ActionRef.generated(actions.size()),5);
        actions.add(new Close("reader"));actions.add(new Close("writer"));
        steps.add(new Step.StartWorkload());
        steps.add(new Step.AwaitWorkloadCheckpoint("seeded"));
        steps.add(new Step.Witness("pre-compaction-log",new StateRequest(new StateQuery.LogRead(p,6,ReadIsolation.READ_UNCOMMITTED),ConsistencyGuarantee.UNORDERED),Step.WitnessTiming.WHEN_REACHED));
        steps.add(offset("pre-compaction-end",p,Step.WitnessTiming.WHEN_REACHED));
        steps.add(new Step.Mutate(new ClusterMutation.CompactLogs()));
        steps.add(offset("compacted-end",p,Step.WitnessTiming.WHEN_REACHED));
        steps.add(new Step.ResumeWorkload("seeded"));
        steps.add(new Step.AwaitWorkload());
        steps.add(offset("final-end",p,Step.WitnessTiming.AFTER_WORKLOAD));
        List<Assertion> assertions=List.of(new ExactLogOracle(WitnessRef.log("pre-compaction-log"),p,0,5,initial),new StateInvariantOracle("compaction preserves the high watermark",List.of(
                new StateInvariant.EndOffset("pre-compaction-end",p,Comparison.EXACTLY,5),new StateInvariant.EndOffset("compacted-end",p,Comparison.EXACTLY,5),new StateInvariant.EndOffset("final-end",p,Comparison.EXACTLY,5))));
        var spec=new TopicSpec(topic,1,Map.of("cleanup.policy","compact","segment.bytes","100","min.cleanable.dirty.ratio","0.01"));
        var judged=new ArrayList<>(assertions);answers.oracle().ifPresent(judged::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(spec),KafkaTarget.of(3,7)),Set.of(),steps,judged,Duration.ofMinutes(3));
        String description="Five keyed records are independently witnessed before compaction. The same native reader observes exactly the surviving offsets 2,3,4 and latest offset 5, with no poll error. Independent high watermarks are unchanged.";
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,List.of(Actor.producer("writer",1),Actor.directConsumer("reader")),actions)));
    }
    private static Step.Witness offset(String name,TopicPartition p,Step.WitnessTiming timing) {
        return new Step.Witness(name,new StateRequest(new StateQuery.PartitionOffsets(Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER),timing);
    }
}
