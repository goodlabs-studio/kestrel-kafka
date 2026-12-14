// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
import java.time.Duration;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
final class ClientRecoveryCatalogue {
    static final String ROLL="client.native-version-broker-roll",TRUNCATION="fetch.truncation-reset-policy",COLD="produce.first-init-loss-unknown-id";
    static final List<String> IDS=List.of(ROLL,TRUNCATION,COLD);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    private final String topic;private final TopicPartition p;private final List<Actor> actors=new ArrayList<>();private final List<Action> actions=new ArrayList<>();private final List<Step> steps=new ArrayList<>();private final List<Assertion> assertions=new ArrayList<>();private final List<String> values=new ArrayList<>();private final ActionAnswers answers=new ActionAnswers();
    private ClientRecoveryCatalogue(String topic){this.topic=topic;p=new TopicPartition(topic,0);}
    static Catalogue.Entry instantiate(String id,Map<String,String> args){return new ClientRecoveryCatalogue(Fragment.binding(List.of(TOPIC),args).apply("${topic}")).build(id);}
    private Catalogue.Entry build(String id){
        if(!IDS.contains(id))throw new IllegalArgumentException("unknown client recovery definition");boolean roll=id.equals(ROLL),cold=id.equals(COLD);String description;
        actors.add(roll?Actor.recoveringProducer("writer",120000,200,false):cold?Actor.recoveringProducer("writer",0,0,true):Actor.producer("writer",1));
        if(!cold)actors.add(Actor.directConsumer("reader"));
        if(!cold)steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(0))));
        if(cold){
            var held=new RuleId("initial-response");var unknown=new RuleId("unknown-producer");
            steps.add(offset("before"));steps.add(new Step.Inject(new FaultRule(held,new RequestSelector(KafkaApiKey.of(22),Optional.empty(),Optional.empty(),new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_SEND,new RuleAction.WithholdResponse(Optional.empty()))));
            steps.add(new Step.StartWorkload());actions.add(new Open("writer"));actions.add(new QueueProduce("writer",List.of(record("first"))));values.add("first");
            at("held",true,new Step.AwaitHold(held,Optional.of(Duration.ofSeconds(30))),new Step.Inject(new FaultRule(unknown,RequestSelector.of(KafkaApiKey.of(0),topic,0,new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_APPLY,new RuleAction.ReturnError(KafkaErrorCode.of(59)))),new Step.Mutate(new ClusterMutation.CloseBrokerConnections(new BrokerId(0)),Step.MutationTiming.DURING_WORKLOAD),new Step.Mutate(new ClusterMutation.CloseBrokerConnections(new BrokerId(1)),Step.MutationTiming.DURING_WORKLOAD),new Step.ReleaseHold(held));
            actions.add(new AwaitAcks("writer",90000));answers.allAcknowledged(ActionRef.generated(actions.size()));at("first-ack",false,offset("recovered"));
            write("second",45000);assertions.add(new FaultResultOracle(held,KafkaApiKey.of(22),RequestPhase.BEFORE_SEND,Optional.empty(),OptionalInt.empty()));assertions.add(new ProducerReinitializationOracle(p,unknown,"before","recovered",Integer.MAX_VALUE,true));
            description="The first InitProducerID answer is genuinely withheld after application and discarded when connections are severed. UNKNOWN_PRODUCER_ID is armed before severance, applied to the first Produce, and the same producer with first-read EOF retry acknowledges both records with exactly-once durable log.";
        }else if(roll){
            steps.add(new Step.StartWorkload());actions.add(new Open("writer"));actions.add(new OpenDirectConsumer("reader",List.of(new DirectPartition(0,0)),ResetPolicy.EARLIEST,0,200));
            for(int i=0;i<9;i++){
                if(i==3)at("move",true,topology("before-move"),new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(1)),Step.MutationTiming.DURING_WORKLOAD),topology("after-move"));
                if(i==6)at("crash",true,topology("before-crash"),new Step.Mutate(new ClusterMutation.SetBrokerAvailability(new BrokerId(1),BrokerAvailability.CRASHED),Step.MutationTiming.DURING_WORKLOAD),new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(0)),Step.MutationTiming.DURING_WORKLOAD),new Step.Mutate(new ClusterMutation.SetBrokerAvailability(new BrokerId(1),BrokerAvailability.AVAILABLE),Step.MutationTiming.DURING_WORKLOAD),topology("after-crash"));
                write(String.format(Locale.ROOT,"n%02d",i),60000);
            }
            at("finished",true,topology("finished"));actions.add(new PollRecords("reader",9,false,true,60000));answers.delivered(ActionRef.generated(actions.size()),expected(0,9),ActionAnswerOracle.PollErrors.ANY);
            assertions.add(new TopologyRecoveryOracle(p,Optional.empty(),"before-move","after-move","before-crash"));assertions.add(new TopologyRecoveryOracle(p,Optional.empty(),"before-crash","after-crash","finished"));
            description="Uncapped native client negotiation across a leader move and subsequent crash, election and restoration; same producer and direct reader, all nine acknowledged and ordered, exact independent log.";
        }else{
            steps.add(new Step.StartWorkload());actions.add(new Open("writer"));for(int i=0;i<5;i++)write("r"+i,45000);actions.add(new OpenDirectConsumer("reader",List.of(new DirectPartition(0,3)),ResetPolicy.EARLIEST,0));actions.add(new PollRecords("reader",2,30000));answers.delivered(ActionRef.generated(actions.size()),expected(3,5));
            var rule=new RuleId("truncating-answer");var selector=new RequestSelector(KafkaApiKey.of(1),Optional.empty(),Optional.empty(),new Occurrence(1,OccurrenceScope.CLUSTER)).onBroker(0);
            at("arm",true,offset("seeded"),new Step.Inject(new FaultRule(rule,selector,RequestPhase.BEFORE_SEND,new RuleAction.PatchResponse(List.of(new ResponsePatch.SetPartitionError(topic,0,KafkaErrorCode.of(1)),new ResponsePatch.SetHighWatermark(topic,0,1),new ResponsePatch.SetLastStableOffset(topic,0,1),new ResponsePatch.SetLogStartOffset(topic,0,0),new ResponsePatch.StripRecords(topic,0))))),new Step.AwaitFaultMatched(rule,Duration.ofSeconds(30)));
            write("r5",45000);at("applied",true,new Step.AwaitFaultApplied(rule,Duration.ofSeconds(30)));actions.add(new PollRecords("reader",6,false,true,60000));answers.delivered(ActionRef.generated(actions.size()),expected(0,6),ActionAnswerOracle.PollErrors.DATA_LOSS_ONLY);
            assertions.add(new FaultResultOracle(rule,KafkaApiKey.of(1),RequestPhase.BEFORE_SEND,Optional.of(p),OptionalInt.of(1)));assertions.add(new StateInvariantOracle("original log extent retained before patch",List.of(new StateInvariant.EndOffset("seeded",p,Comparison.EXACTLY,5))));
            description="A native direct consumer reads offsets 3 and 4; next actual matched Fetch is patched at before-send with OFFSET_OUT_OF_RANGE, HWM/LSO 1, start 0 and no records. Produce r5 after match, wait actual application, then the same client resets to earliest and reads exact offsets 0..5, tolerating only its own data-loss notice. The actual log was not truncated.";
        }
        if(!cold)actions.add(new Close("reader"));actions.add(new Close("writer"));steps.add(new Step.AwaitWorkload());steps.add(new Step.Witness("log",new StateRequest(new StateQuery.LogRead(p,values.size()+1,ReadIsolation.READ_UNCOMMITTED),ConsistencyGuarantee.UNORDERED),Step.WitnessTiming.AFTER_WORKLOAD));steps.add(new Step.Witness("end",new StateRequest(new StateQuery.PartitionOffsets(Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.AFTER_WORKLOAD));assertions.add(new LogValuesOracle("log",p,values,Set.of()));assertions.add(new StateInvariantOracle("exact end offset",List.of(new StateInvariant.EndOffset("end",p,Comparison.EXACTLY,values.size()))));
        answers.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(8));return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,actors,actions)));
    }
    private ActorWorkload.Record record(String v){return new ActorWorkload.Record(new Fixed(0),v);}
    private void write(String v,int timeout){values.add(v);actions.add(new Produce("writer",List.of(record(v)),timeout));}
    private List<ActionAnswerOracle.DeliveredRecord> expected(int from,int through){return java.util.stream.IntStream.range(from,through).mapToObj(i->ActionAnswers.at(0,i,values.get(i))).toList();}
    private void at(String name,boolean live,Step... body){actions.add(new Checkpoint(name));steps.add(new Step.AwaitWorkloadCheckpoint(name,live?Step.CheckpointMode.LIVE_CONTROL_LANE:Step.CheckpointMode.QUIESCENT));steps.addAll(List.of(body));steps.add(new Step.ResumeWorkload(name));}
    private Step.Witness topology(String name){return new Step.Witness(name,new StateRequest(StateQuery.Topology.ofTopics(topic),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private Step.Witness offset(String name){return new Step.Witness(name,new StateRequest(new StateQuery.PartitionOffsets(Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
}
