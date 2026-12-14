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
import static studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_COMMITTED;

final class NativeIdentityCatalogue {
    static final String ID="transaction.native-produce-identity";
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    static Catalogue.Entry instantiate(String id,Map<String,String> args){
        String topic=Fragment.binding(List.of(TOPIC),args).apply("${topic}"),txn="txn-"+topic;
        var p=new TopicPartition(topic,0);var actions=new ArrayList<Action>();var steps=new ArrayList<Step>();
        var writer=new Actor("writer",Role.TRANSACTIONAL_PRODUCER,"",false,1,txn);
        steps.add(new Step.StartWorkload());actions.add(new Open("writer"));
        at(actions,steps,"before",offset("before",p));actions.add(new BeginTransaction("writer"));
        for(var value:List.of("a","b","c"))actions.add(new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(0),value)),45000));
        actions.add(new EndTransaction("writer",true,60000,0));actions.add(new ObserveProducerIdentity("writer",20000));int ordinal=actions.size();
        at(actions,steps,"after",offset("after",p),new Step.Witness("committed-log",new StateRequest(new StateQuery.LogRead(p,32,READ_COMMITTED),ConsistencyGuarantee.UNORDERED),Step.WitnessTiming.WHEN_REACHED));
            var reads=new ReadExpectations();
        actions.add(new Close("writer"));actions.add(new ReadValuesWindow(0,READ_COMMITTED,4000));reads.window(ActionRef.generated(actions.size()),READ_COMMITTED,"",0,List.of("a","b","c"));steps.add(new Step.AwaitWorkload());
        List<Assertion> assertions=new ArrayList<>(List.of(new NativeProducerIdentityOracle(p,txn,"writer",ActionRef.generated(ordinal),"before","after",3),new LogValuesOracle("committed-log",p,List.of("a","b","c"),Set.of())));reads.oracle(topic).ifPresent(assertions::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(5));
        String description="Three synchronous transactional batches carry the native client's exact producer ID, epoch and sequences zero through two, with independently witnessed committed data.";
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,List.of(writer),actions)));
    }
    private static void at(List<Action> a,List<Step> s,String name,Step... w){a.add(new Checkpoint(name));s.add(new Step.AwaitWorkloadCheckpoint(name));s.addAll(List.of(w));s.add(new Step.ResumeWorkload(name));}
    private static Step.Witness offset(String name,TopicPartition p){return new Step.Witness(name,new StateRequest(new StateQuery.PartitionOffsets(Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
}
