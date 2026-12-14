// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.time.Duration;
import java.util.*;
import java.util.stream.IntStream;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
final class PartitionGrowthCatalogue {
    static final String ID="metadata.partition-growth-live-clients";
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    static Catalogue.Entry instantiate(String id,Map<String,String> args){
        var topic=Fragment.binding(List.of(TOPIC),args).apply("${topic}");var actors=List.of(Actor.producer("writer",1),Actor.manualGroupConsumer("reader",topic+"-group"),Actor.wire("admin"),Actor.wire("probe"));
        var a=new ArrayList<Action>();var s=new ArrayList<Step>();var checks=new ArrayList<Assertion>();var answers=new ActionAnswers();
        s.add(new Step.StartWorkload());a.add(new OpenKeyedProducer("writer",200,2000));a.add(new OpenGroupConsumer("reader",ResetPolicy.EARLIEST,200,2000));a.add(new Open("admin"));a.add(new Open("probe"));
        a.add(new ProduceKeyed("writer",records("before",20),20,2,List.of(),60000));int before=a.size();answers.keyedDestinations(ActionRef.generated(before),List.of());a.add(new PollProduced("reader","writer",ActionRef.generated(before),60000));
        mark(a,s,"before",topology(topic,"old-layout"));
        a.add(new TopicAdmin("admin",TopicAdminKind.EXPAND,List.of(new TopicAdminResource(topic,4,"","")),30000,false,AdminRoute.DIRECT_CONTROLLER,OptionalInt.of(3)));answers.topics(ActionRef.generated(a.size()),ActionAnswers.verdict(topic,0));
        var p2=new TopicPartition(topic,2);var p3=new TopicPartition(topic,3);
        mark(a,s,"expanded",topology(topic,"new-layout"),offsets("grown-offsets",p2,p3));
        a.add(new WireMetadata("probe",topic,12,10000));int metadata=a.size();answers.metadata(ActionRef.generated(metadata),0,IntStream.range(0,4).mapToObj(p->new ActionAnswerOracle.MetadataPartition(p,0,OptionalInt.empty(),List.of(),List.of())).toList(),List.of());
        a.add(new ProduceKeyed("writer",records("after",120),10,4,List.of(2,3),90000));int after=a.size();answers.keyedDestinations(ActionRef.generated(after),List.of(2,3));a.add(new PollProduced("reader","writer",ActionRef.generated(after),90000));
        mark(a,s,"delivered",offsets("end-offsets",p2,p3));
        a.add(new Close("probe"));a.add(new Close("admin"));a.add(new Close("reader"));a.add(new Close("writer"));s.add(new Step.AwaitWorkload());
        var names=IntStream.range(0,4).mapToObj(p->"log-"+p).toList();for(int p=0;p<4;p++)s.add(new Step.Witness(names.get(p),new StateRequest(new StateQuery.LogRead(new TopicPartition(topic,p),256,ReadIsolation.READ_UNCOMMITTED),ConsistencyGuarantee.UNORDERED),Step.WitnessTiming.AFTER_WORKLOAD));
        checks.add(new StateInvariantOracle("growth preserves topic identity",List.of(new StateInvariant.TopicLayout("old-layout",topic,OptionalInt.of(2)),new StateInvariant.TopicLayout("new-layout",topic,OptionalInt.of(4)),new StateInvariant.TopicIdentityUnchanged("old-layout","new-layout",topic),new StateInvariant.EndOffset("grown-offsets",p2,Comparison.EXACTLY,0),new StateInvariant.EndOffset("grown-offsets",p3,Comparison.EXACTLY,0),new StateInvariant.EndOffset("end-offsets",p2,Comparison.AT_LEAST,1),new StateInvariant.EndOffset("end-offsets",p3,Comparison.AT_LEAST,1))));
        checks.add(new MetadataTopologyOracle("probe",ActionRef.generated(metadata),topic,"new-layout"));checks.add(new KeyedLogOracle("writer",List.of(ActionRef.generated(before),ActionRef.generated(after)),topic,names));
        for(var p:List.of(p2,p3))checks.add(new PartitionTrafficOracle(KafkaApiKey.of(1),p,"grown-offsets","end-offsets",1,Integer.MAX_VALUE,OptionalInt.empty(),false,Set.of()));
        answers.oracle().ifPresent(checks::add);
        String description="An existing native keyed producer and group consumer discover partition growth without being recreated; exact Metadata, actual native key routing, exact consumed deliveries and complete independent logs agree.";
        return new Catalogue.Entry(id,"1",description,new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,2)),KafkaTarget.of(3,7)),Set.of(),s,checks,Duration.ofMinutes(8)),List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,actors,a)));
    }
    private static List<KeyedRecord> records(String prefix,int n){return IntStream.range(0,n).mapToObj(i->new KeyedRecord(prefix+"-"+i,prefix+"-"+i)).toList();}
    private static void mark(List<Action>a,List<Step>s,String name,Step... body){a.add(new Checkpoint(name));s.add(new Step.AwaitWorkloadCheckpoint(name,Step.CheckpointMode.LIVE_CONTROL_LANE));s.addAll(List.of(body));s.add(new Step.ResumeWorkload(name));}
    private static Step.Witness topology(String topic,String name){return new Step.Witness(name,new StateRequest(StateQuery.Topology.ofTopics(topic),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private static Step.Witness offsets(String name,TopicPartition... p){return new Step.Witness(name,new StateRequest(new StateQuery.PartitionOffsets(Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
}
