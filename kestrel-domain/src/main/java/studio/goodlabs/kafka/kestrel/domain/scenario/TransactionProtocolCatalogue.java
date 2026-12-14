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
import static studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.*;

/** Shared native transaction protocol tests; Kafka 4.1 negotiates implicit enrolment. */
final class TransactionProtocolCatalogue {
    static final String CLASSIC="transaction.classic-protocol-order", IMPLICIT="transaction.implicit-protocol-order", EOS="transaction.implicit-offset-atomicity", CLASSIC_EOS="transaction.classic-offset-atomicity";
    static final List<String> IDS=List.of(CLASSIC,IMPLICIT,EOS,CLASSIC_EOS);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    static Catalogue.Entry instantiate(String id,Map<String,String> args) {
        String topic=Fragment.binding(List.of(TOPIC),args).apply("${topic}");
        String txn="txn-"+topic, input=topic+"-input", group="group-"+topic;
        boolean classicEos=id.equals(CLASSIC_EOS), implicit=!id.equals(CLASSIC) && !classicEos, eos=id.equals(EOS) || classicEos;
        var p=new TopicPartition(topic,0);var in=new TopicPartition(input,0);
        var topics=eos?List.of(new TopicSpec(topic,1),new TopicSpec(input,1)):List.of(new TopicSpec(topic,1));
        var actors=List.of(eos?Actor.groupTransaction("writer",group,txn,input):Actor.transactionalProducer("writer",txn));
        var actions=new ArrayList<Action>();var steps=new ArrayList<Step>();var assertions=new ArrayList<Assertion>();var reads=new ReadExpectations();var answers=new ActionAnswers();
        if(classicEos) {
            steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(in,new BrokerId(1))));
            steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(0))));
        }
        steps.add(new Step.StartWorkload());
        if(implicit) {actions.add(new FinalizedFeature("transaction.version",20000));answers.featureLevel(ActionRef.generated(actions.size()),2);}
        if(eos) actions.add(new SeedRecord(input,0,"in-1",45000));
        if(classicEos) {
            at(actions,steps,"start",new Step.Witness("initial-routes",new StateRequest(new StateQuery.Topology(Set.of(topic,input),Set.of(group),Set.of(txn)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED),offset("start",p),offset("input-start",in));
            actions.add(new Open("writer"));
        } else { actions.add(new Open("writer")); at(actions,steps,"start",offset("start",p)); }
        actions.add(new BeginTransaction("writer"));
        if(eos) {actions.add(new ProcessOne("writer","out-in-1",45000));answers.processedInput(ActionRef.generated(actions.size()),"in-1");}
        else actions.add(new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(0),implicit?"committed":"kept")),45000));
        actions.add(new EndTransaction("writer",true,60000,0));
        at(actions,steps,"committed",offset("committed",p),log("first-log",p));
        assertions.add(new TransactionProtocolOracle(txn,p,eos?group:"","start","committed",implicit,true,true,eos));
        if(classicEos) {
            at(actions,steps,"input-end",offset("input-end",in));
            assertions.add(new CoordinatorRouteOracle(txn,true,"initial-routes","start","committed",Set.of(24,25,26)));
            assertions.add(new CoordinatorRouteOracle(group,false,"initial-routes","start","committed",Set.of(11,14,28)));
            assertions.add(new PartitionTrafficOracle(KafkaApiKey.of(0),p,"start","committed",1,Integer.MAX_VALUE,OptionalInt.of(0),true,Set.of()));
            assertions.add(new PartitionTrafficOracle(KafkaApiKey.of(1),in,"input-start","input-end",1,Integer.MAX_VALUE,OptionalInt.of(1),false,Set.of()));
        }
        String kept=eos?"out-in-1":implicit?"committed":"kept";
        assertions.add(new LogValuesOracle("first-log",p,List.of(kept),Set.of()));
        if(eos) {
            at(actions,steps,"committed-offset",committed("first-offset",group,in));
            assertions.add(offsetEquals("first-offset",in,1));
        }
        actions.add(new Readback(READ_COMMITTED,ActorWorkload.ReadExtent.of(List.of(new Catalogue.ExpectedRecord(0,0,null,kept)))));reads.readback(ActionRef.generated(actions.size()),READ_COMMITTED,List.of(new Catalogue.ExpectedRecord(0,0,null,kept)));
        if(!classicEos) {
        if(eos) actions.add(new SeedRecord(input,0,"in-2",45000));
        at(actions,steps,"before-abort",offset("before-abort",p));
        actions.add(new BeginTransaction("writer"));
        if(eos) {actions.add(new ProcessOne("writer","out-in-2",45000));answers.processedInput(ActionRef.generated(actions.size()),"in-2");}
        else actions.add(new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(0),implicit?"aborted":"dropped")),45000));
        actions.add(new EndTransaction("writer",false,60000,0));
        at(actions,steps,"aborted",offset("aborted",p),log("last-log",p));
        assertions.add(new TransactionProtocolOracle(txn,p,eos?group:"","before-abort","aborted",implicit,false,false,false));
        assertions.add(new LogValuesOracle("last-log",p,List.of(kept),Set.of()));
        if(eos) {at(actions,steps,"aborted-offset",committed("last-offset",group,in)); assertions.add(offsetEquals("last-offset",in,1));}
        }
        actions.add(new Close("writer"));actions.add(new ReadValuesWindow(0,READ_COMMITTED,4000));reads.window(ActionRef.generated(actions.size()),READ_COMMITTED,"",0,List.of(kept)); steps.add(new Step.AwaitWorkload());
        String description=classicEos?"Classic consume-process-produce routes group, transaction and partition requests to their respective brokers; output and consumed offset commit together.":eos?"KIP-890 native consume-process-produce commits output and input offset atomically; abort changes neither.":"Native transaction commit and abort follow the declared protocol order and only committed records are visible.";
        reads.oracle(topic).ifPresent(assertions::add);
        answers.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,topics,implicit?KafkaTarget.of(4,1):KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(6));
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,actors,actions)));
    }
    private static void at(List<Action> actions,List<Step> steps,String name,Step... witnesses) { actions.add(new Checkpoint(name)); steps.add(new Step.AwaitWorkloadCheckpoint(name)); steps.addAll(List.of(witnesses));steps.add(new Step.ResumeWorkload(name)); }
    private static Step.Witness offset(String name,TopicPartition p) { return new Step.Witness(name,new StateRequest(new StateQuery.PartitionOffsets(Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED); }
    private static Step.Witness log(String name,TopicPartition p) { return new Step.Witness(name,new StateRequest(new StateQuery.LogRead(p,32,READ_COMMITTED),ConsistencyGuarantee.UNORDERED),Step.WitnessTiming.WHEN_REACHED); }
    private static Step.Witness committed(String name,String group,TopicPartition p) { return new Step.Witness(name,new StateRequest(new StateQuery.CommittedOffsets(group,Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED); }
    private static Assertion offsetEquals(String name,TopicPartition p,long value) { return new StateInvariantOracle("committed offset at "+name,List.of(new StateInvariant.CommittedOffset(name,p,Comparison.EXACTLY,value))); }
}
