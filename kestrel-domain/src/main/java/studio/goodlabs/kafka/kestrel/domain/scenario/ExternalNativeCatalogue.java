// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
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
final class ExternalNativeCatalogue {
    static final String JAVA4="client.java4-broker-roll",JAVA37="client.java37-broker-roll",KCAT="client.librdkafka-broker-roll",SARAMA="client.sarama-broker-roll";
    static final List<String> IDS=List.of(JAVA4,JAVA37,KCAT,SARAMA);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    private final String topic;private final TopicPartition p;private final List<Action>a=new ArrayList<>();private final List<Step>s=new ArrayList<>();private final List<Actor>actors=new ArrayList<>();private final List<Assertion>checks=new ArrayList<>();private final ActionAnswers answers=new ActionAnswers();
    private ExternalNativeCatalogue(String topic){this.topic=topic;p=new TopicPartition(topic,0);}
    static Catalogue.Entry instantiate(String id,Map<String,String> args){return new ExternalNativeCatalogue(Fragment.binding(List.of(TOPIC),args).apply("${topic}")).build(id);}
    private Catalogue.Entry build(String id){
        if(!IDS.contains(id))throw new IllegalArgumentException("unknown native client definition");
        boolean streamingReader=id.equals(KCAT),checkVersions=streamingReader||id.equals(JAVA4);String runtime=switch(id){case JAVA4->"apache-kafka-java:4.1.2";case JAVA37->"apache-kafka-java:3.7.0";case KCAT->"librdkafka-kcat:1.7.1";case SARAMA->"sarama:3.6-profile";default->throw new IllegalArgumentException();};
        int count=id.equals(JAVA4)?24:streamingReader?18:10;int first=id.equals(JAVA4)?8:streamingReader?6:3,second=2*first;
        var values=IntStream.range(0,count).mapToObj(i->String.format(Locale.ROOT,(id.equals(SARAMA)?"s":"r")+"%02d",i)).toList();
        s.add(new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(0))));s.add(offset("start"));s.add(new Step.StartWorkload());
        int probe=0;if(checkVersions){actors.add(Actor.wire("versions"));a.add(new Open("versions"));a.add(new ProbeApiVersions("versions",List.of(0,1),20000));probe=a.size();a.add(new Close("versions"));}
        actors.add(Actor.external("reader"));if(streamingReader){a.add(new ExternalOpen("reader",runtime,ExternalRole.CONSUMER,count,120000));at("reader-ready",progress("reader-start","start",0,1,0));checks.add(fetch("start","reader-start",0));}
        if(!streamingReader){actors.add(Actor.external("writer"));a.add(new ExternalOpen("writer",runtime,ExternalRole.PRODUCER,0,120000));}
        String before=streamingReader?"reader-start":"start";
        for(int phase=0;phase<3;phase++){
            int from=phase==0?0:phase==1?first:second,to=phase==0?first:phase==1?second:count,node=phase==1?1:0;
            String writer=streamingReader?"writer-"+phase:"writer";
            if(streamingReader){actors.add(Actor.external(writer));a.add(new ExternalOpen(writer,runtime,ExternalRole.PRODUCER,0,120000));}
            a.add(new ExternalSend(writer,values.subList(from,to),120000,id.equals(SARAMA)));if(streamingReader){a.add(new ExternalFinish(writer,120000));answers.externalValues(ActionRef.generated(a.size()),List.of());}
            String done="written-"+phase;var steps=new ArrayList<Step>();steps.add(progress(done,before,to,0,node));
            if(streamingReader&&phase>0){steps.add(progress("fetch-"+phase,before,to,1,node));checks.add(fetch(before,"fetch-"+phase,node));}
            checks.add(new PartitionTrafficOracle(KafkaApiKey.of(0),p,before,done,1,Integer.MAX_VALUE,OptionalInt.of(node),true,Set.of(0),true));
            if(phase==0){steps.add(topology("initial-leader"));steps.add(offset("moved-start"));steps.add(mutate(new ClusterMutation.MoveLeader(p,new BrokerId(1))));steps.add(topology("moved-leader"));before="moved-start";}
            else if(phase==1){steps.add(connections("live-before-crash"));steps.add(mutate(new ClusterMutation.SetBrokerAvailability(new BrokerId(1),BrokerAvailability.CRASHED)));steps.add(connections("closed-by-crash"));steps.add(offset("restored-start"));steps.add(mutate(new ClusterMutation.MoveLeader(p,new BrokerId(0))));steps.add(mutate(new ClusterMutation.SetBrokerAvailability(new BrokerId(1),BrokerAvailability.AVAILABLE)));steps.add(topology("restored-leader"));before="restored-start";}
            at("phase-"+phase,steps.toArray(Step[]::new));
        }
        if(!streamingReader){a.add(new ExternalFinish("writer",id.equals(JAVA37)?90000:120000));answers.externalValues(ActionRef.generated(a.size()),List.of());a.add(new ExternalOpen("reader",runtime,ExternalRole.CONSUMER,count,120000));}
        a.add(new ExternalFinish("reader",id.equals(SARAMA)?45000:120000));answers.externalValues(ActionRef.generated(a.size()),values);a.add(new Checkpoint("completed"));s.add(new Step.AwaitWorkloadCheckpoint("completed",Step.CheckpointMode.QUIESCENT));s.add(offset("traffic-end"));s.add(new Step.ResumeWorkload("completed"));s.add(new Step.AwaitWorkload());
        s.add(new Step.Witness("durable",new StateRequest(new StateQuery.LogRead(p,count+1,ReadIsolation.READ_UNCOMMITTED),ConsistencyGuarantee.UNORDERED),Step.WitnessTiming.AFTER_WORKLOAD));
        checks.add(new LogValuesOracle("durable",p,values,Set.of()));checks.add(new StateInvariantOracle("live roll and exact log extent",List.of(new StateInvariant.LeaderIs("initial-leader",p,0),new StateInvariant.LeaderIs("moved-leader",p,1),new StateInvariant.LeaderIs("restored-leader",p,0),new StateInvariant.OpenConnections("live-before-crash",1,Comparison.AT_LEAST,1),new StateInvariant.OpenConnections("closed-by-crash",1,Comparison.EXACTLY,0),new StateInvariant.EndOffset("traffic-end",p,Comparison.EXACTLY,count))));
        if(checkVersions){checks.add(new NegotiatedVersionsOracle("versions",ActionRef.generated(probe),"start","traffic-end",0,id.equals(JAVA4)?12:0));checks.add(new NegotiatedVersionsOracle("versions",ActionRef.generated(probe),"start","traffic-end",1,id.equals(JAVA4)?17:0));}
        String description="Native "+runtime+" clients execute an ordered workload across leader movement, crash, election and restoration. The definition owns exact durable progress, route evidence and ordered readback; the external adapter owns the actual runtime. "+(streamingReader?"One live consumer, three fresh producer bursts.":"One retained producer, then a fresh consumer.");
        var target=id.equals(JAVA4)||streamingReader?KafkaTarget.of(4,1):KafkaTarget.of(3,7);
        answers.oracle().ifPresent(checks::add);
        return new Catalogue.Entry(id,"1",description,new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),target),Set.of(),s,checks,Duration.ofMinutes(id.equals(JAVA4)||streamingReader?4:2)),List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,actors,a)));
    }
    private PartitionTrafficOracle fetch(String before,String after,int node){return new PartitionTrafficOracle(KafkaApiKey.of(1),p,before,after,1,Integer.MAX_VALUE,OptionalInt.of(node),false,Set.of(),true);}
    private Step.Mutate mutate(ClusterMutation m){return new Step.Mutate(m,Step.MutationTiming.DURING_WORKLOAD);}
    private Step.Witness offset(String n){return new Step.Witness(n,PartitionProgress.request(p),Step.WitnessTiming.WHEN_REACHED);}
    private Step.Witness topology(String n){return new Step.Witness(n,new StateRequest(StateQuery.Topology.ofTopics(topic),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private Step.Witness connections(String n){return new Step.Witness(n,new StateRequest(new StateQuery.ConnectionStats(Set.of(1)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private Step.AwaitPartitionProgress progress(String n,String prior,int count,int api,int node){return new Step.AwaitPartitionProgress(n,prior,p,count,OptionalInt.of(api),OptionalInt.of(node),Duration.ofSeconds(120));}
    private void at(String n,Step...steps){a.add(new Checkpoint(n));s.add(new Step.AwaitWorkloadCheckpoint(n,Step.CheckpointMode.LIVE_CONTROL_LANE));s.addAll(List.of(steps));s.add(new Step.ResumeWorkload(n));}
}
