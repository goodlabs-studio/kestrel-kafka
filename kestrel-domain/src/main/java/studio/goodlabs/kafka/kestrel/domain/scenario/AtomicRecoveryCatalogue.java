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
import static studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_COMMITTED;
/** Native transactions under actual leader/coordinator disruption. All allowed outcomes have complete independent verdicts. */
final class AtomicRecoveryCatalogue {
    static final String LEADER="transaction.leader-crash-atomicity", COORD="transaction.coordinator-restart-atomicity", ABORT="transaction.coordinator-restart-abort", UPID="transaction.unknown-producer-recovery", GROUP="transaction.group-coordinator-move-atomicity";
    static final List<String> IDS=List.of(LEADER,COORD,ABORT,UPID,GROUP);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    private final String topic,txn,group,input;private final TopicPartition p0,p1;private final List<Actor> actors=new ArrayList<>();private final List<Action> actions=new ArrayList<>();private final List<Step> steps=new ArrayList<>();private final List<Assertion> assertions=new ArrayList<>();private final ReadExpectations reads=new ReadExpectations();private final ActionAnswers answers=new ActionAnswers();
    private AtomicRecoveryCatalogue(String t){topic=t;txn="txn-"+t;group="group-"+t;input=t+"-input";p0=new TopicPartition(t,0);p1=new TopicPartition(t,1);}
    static Catalogue.Entry instantiate(String id,Map<String,String> args){return new AtomicRecoveryCatalogue(Fragment.binding(List.of(TOPIC),args).apply("${topic}")).build(id);}
    private Catalogue.Entry build(String id){
        int partitions=id.equals(LEADER)?2:1;String description;
        if(id.equals(GROUP)){
            actors.add(Actor.groupTransaction("writer",group,txn,input));actors.add(Actor.groupTransaction("replacement",group,txn,input));
            steps.add(new Step.PlaceGroupCoordinator(group,0));steps.add(new Step.StartWorkload());actions.add(new SeedRecord(input,0,"to-process",45000));begin("writer");actions.add(new ProcessOne("writer","processed-to-process",45000));answers.processedInput(ActionRef.generated(actions.size()),"to-process");
            var rule=new RuleId("move-on-offset-commit");var api=KafkaApiKey.of(28);
            at("arm",true,groupTopology("before"),new Step.Inject(new FaultRule(rule,RequestSelector.ofGroup(api,group,new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_APPLY,new RuleAction.ApplyMutation(ClusterMutation.MoveGroupCoordinator.of(group)))));
            int ordinal=resolve(Optional.empty(),0,0,60000,false,0,false);steps.add(new Step.AwaitFaultApplied(rule,Duration.ofSeconds(30)));
            at("decision",false,groupTopology("moved"),commit("first-offset"));var first=read("first-output",p0,List.of("processed-to-process"),List.of(),6000);actions.add(new Close("writer"));at("decision-log",false,log(first));
            assertions.add(new GroupMoveTriggerOracle(group,28,"before","moved",rule));assertions.add(new TransactionResolutionOracle("writer",ActionRef.generated(ordinal),List.of(first),Optional.of(new TransactionResolutionOracle.Offset("first-offset",group,new TopicPartition(input,0),1))));
            actions.add(new RecoverTransaction("replacement","writer",ActionRef.generated(ordinal),Optional.empty(),"processed-to-process",90000));answers.processedInput(ActionRef.generated(actions.size()),"to-process");
            var finalLog=read("final-output",p0,List.of("processed-to-process"),List.of("processed-to-process"),6000);at("final",false,log(finalLog),commit("final-offset"));
            assertions.add(new TransactionResolutionOracle("writer",ActionRef.generated(ordinal),List.of(finalLog),Optional.empty()));assertions.add(new StateInvariantOracle("input offset commits exactly once",List.of(new StateInvariant.CommittedOffset("final-offset",new TopicPartition(input,0),Comparison.EXACTLY,1))));
            description="TxnOffsetCommit for the native group session itself triggers coordinator movement; client commit outcome agrees with independent read_committed output and input offset. A refused original is reprocessed by a fresh same-identity session; a successful original is never replayed.";
        } else {
            actors.add(Actor.transactionalProducer("writer",txn));if(!id.equals(LEADER))actors.add(Actor.transactionalProducer("replacement",txn));
            if(id.equals(LEADER)){steps.add(new Step.PlaceTransactionCoordinator(txn,0));move(p0,1);move(p1,0);}else if(id.equals(COORD)||id.equals(ABORT)){steps.add(new Step.PlaceTransactionCoordinator(txn,1));move(p0,0);}
            steps.add(new Step.StartWorkload());begin("writer");
            if(id.equals(LEADER)){
                produce("writer",0,"p0a");produce("writer",1,"p1a");at("crash",false,txnTopology("before"),offsets("open",Set.of(p0,p1)),availability(1,BrokerAvailability.CRASHED),new Step.Mutate(new ClusterMutation.MoveLeader(p0,new BrokerId(0))),txnTopology("moved"));
                for(int p=0;p<2;p++){actions.add(new QueueProduce("writer",List.of(record(p,"p"+p+"b"))));actions.add(new AwaitAcks("writer",15000));answers.allAcknowledged(ActionRef.generated(actions.size()));}
                // Keep the coordinator isolated from the crashed leader, as in the original.
                int ordinal=resolve(Optional.empty(),0,0,60000,true,45000,true);
                at("restore",false,availability(1,BrokerAvailability.AVAILABLE),txnTopology("restored"));actions.add(new SettleTransaction("writer",ActionRef.generated(ordinal)));actions.add(new Close("writer"));
                var a=read("p0-final",p0,List.of("p0a","p0b"),List.of(),20000);var b=read("p1-final",p1,List.of("p1a","p1b"),List.of(),20000);
                at("final",false,log(a),log(b),offsets("closed",Set.of(p0,p1)));assertions.add(new TransactionResolutionOracle("writer",ActionRef.generated(ordinal),List.of(a,b),Optional.empty()));assertions.add(new TransactionVisibilityOracle("open","closed",p0));assertions.add(new TransactionVisibilityOracle("open","closed",p1));
                assertions.add(StateFacts.transactionPlacement(txn,0,"before","restored"));assertions.add(new StateInvariantOracle("only data leader changes",List.of(new StateInvariant.LeaderIs("before",p0,1),new StateInvariant.LeaderIs("before",p1,0),new StateInvariant.LeaderIs("moved",p0,0),new StateInvariant.LeaderIs("moved",p1,0),new StateInvariant.TopicIdentityUnchanged("before","restored",topic))));
                description="Crash the non-coordinator leader during a two-partition native transaction and elect its successor. Every post-move Produce callback completes within 15 seconds; one commit or abort outcome determines both independently witnessed read_committed logs and both native reads.";
            } else if(id.equals(COORD)||id.equals(ABORT)){
                boolean abort=id.equals(ABORT);produce("writer",0,abort?"doomed":"p1");at("restart",false,txnTopology("before"),offsets("open",Set.of(p0)),availability(1,BrokerAvailability.CRASHED),availability(1,BrokerAvailability.AVAILABLE),txnTopology("restored"));
                assertions.add(StateFacts.transactionPlacement(txn,1,"before","restored"));
                if(abort){actions.add(new EndTransaction("writer",false,20000,90000));actions.add(new Close("writer"));actions.add(new ReadValuesWindow(0,READ_COMMITTED,4000));reads.window(ActionRef.generated(actions.size()),READ_COMMITTED,"",0,List.of());at("closed",false,log("aborted",p0),offsets("ended",Set.of(p0)),new Step.Witness("txn-closed",StateRequest.unordered(new StateQuery.TransactionState(txn)),Step.WitnessTiming.WHEN_REACHED));assertions.add(new LogValuesOracle("aborted",p0,List.of(),Set.of()));assertions.add(new TransactionVisibilityOracle("open","ended",p0));assertions.add(StateFacts.abortedTransactionClosed("txn-closed",txn));begin("replacement");produce("replacement",0,"after-abort");actions.add(new EndTransaction("replacement",true,60000,0));actions.add(new Close("replacement"));actions.add(new ReadValuesWindow(0,READ_COMMITTED,20000));reads.window(ActionRef.generated(actions.size()),READ_COMMITTED,"",0,List.of("after-abort"));at("final",false,log("final-log",p0));assertions.add(new LogValuesOracle("final-log",p0,List.of("after-abort"),Set.of()));description="Explicit abort through the restarted transaction coordinator closes the transaction, releases last stable offset and leaves no committed record; a fresh producer under the same ID commits.";}
                else {int ordinal=resolve(Optional.of(record(0,"p2")),20000,90000,60000,true,45000,false);finishWithRecovery(ordinal,List.of("p1","p2"),List.of(),"fresh");description="Restart the transaction coordinator while a native transaction is open. The second Produce and commit either succeed with both records visible, or the original fails with neither visible and a fresh same-ID producer commits.";}
            } else if(id.equals(UPID)){
                produce("writer",0,"prime");actions.add(new EndTransaction("writer",true,60000,0));actions.add(new BeginTransaction("writer"));var rule=new RuleId("unknown-producer");at("arm",false,new Step.Inject(new FaultRule(rule,RequestSelector.of(KafkaApiKey.of(0),topic,0,new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_APPLY,new RuleAction.ReturnError(KafkaErrorCode.of(59)))));
                int ordinal=resolve(Optional.of(record(0,"upid")),20000,0,15000,false,15000,false);steps.add(new Step.AwaitFaultApplied(rule,Duration.ofSeconds(30)));assertions.add(new FaultResultOracle(rule,KafkaApiKey.of(0),RequestPhase.BEFORE_APPLY,Optional.of(p0),OptionalInt.of(59)));finishWithRecovery(ordinal,List.of("prime","upid"),List.of("prime"),"replacement");
                description="An established native transactional producer receives an actual correlated UNKNOWN_PRODUCER_ID. Its Produce and transaction completion return before the operation deadlines; either commit is independently visible, or abort and replacement under the same transactional ID recover without exposing the failed transaction.";
            } else throw new IllegalArgumentException("unknown atomic recovery definition");
        }
        steps.add(new Step.AwaitWorkload());var topics=new ArrayList<TopicSpec>();topics.add(new TopicSpec(topic,partitions));if(id.equals(GROUP))topics.add(new TopicSpec(input,1));
        reads.oracle(topic).ifPresent(assertions::add);
        answers.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,topics,KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(9));
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,id.equals(GROUP)?group:"",List.of(description),Optional.of(PlanBuilder.generated(topic,actors,actions)));
    }
    private void finishWithRecovery(int ordinal,List<String> committed,List<String> uncommitted,String replacement){actions.add(new SettleTransaction("writer",ActionRef.generated(ordinal)));actions.add(new Close("writer"));var first=read("first-log",p0,committed,uncommitted,20000);at("decision",false,log(first));assertions.add(new TransactionResolutionOracle("writer",ActionRef.generated(ordinal),List.of(first),Optional.empty()));actions.add(new RecoverTransaction("replacement","writer",ActionRef.generated(ordinal),Optional.of(record(0,replacement)),"",replacement.equals("replacement")?20000:90000));var after=new ArrayList<>(uncommitted);after.add(replacement);var end=read("final-log",p0,committed,after,20000);at("final",false,log(end));assertions.add(new TransactionResolutionOracle("writer",ActionRef.generated(ordinal),List.of(end),Optional.empty()));}
    private int resolve(Optional<ActorWorkload.Record> record,int pm,int pr,int cm,boolean retry,int am,boolean required){actions.add(new ResolveTransaction("writer",record,pm,pr,cm,retry,am));if(required)answers.resolutionAbortClean(ActionRef.generated(actions.size()));else answers.resolutionAbortObserved(ActionRef.generated(actions.size()));return actions.size();}
    private TransactionResolutionOracle.Log read(String witness,TopicPartition p,List<String> yes,List<String> no,int millis){var required=yes.stream().filter(no::contains).toList();var optional=new HashSet<>(yes);optional.addAll(no);optional.removeAll(required);actions.add(new ReadValuesWindow(p.partition(),READ_COMMITTED,millis,witness));var window=ActionRef.generated(actions.size());reads.agreesWithLog(window,READ_COMMITTED,"",p.partition(),witness);return new TransactionResolutionOracle.Log(witness,window,p,yes,no);}
    private void begin(String actor){actions.add(new Open(actor));actions.add(new BeginTransaction(actor));}
    private ActorWorkload.Record record(int p,String v){return new ActorWorkload.Record(new Fixed(p),v);}
    private void produce(String actor,int p,String v){actions.add(new Produce(actor,List.of(record(p,v)),45000));}
    private void move(TopicPartition p,int broker){steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(broker))));}
    private Step availability(int broker,BrokerAvailability availability){return new Step.Mutate(new ClusterMutation.SetBrokerAvailability(new BrokerId(broker),availability));}
    private Step.Witness txnTopology(String n){return new Step.Witness(n,new StateRequest(new StateQuery.Topology(Set.of(topic),Set.of(),Set.of(txn)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private Step.Witness groupTopology(String n){return new Step.Witness(n,new StateRequest(new StateQuery.Topology(Set.of(topic,input),Set.of(group)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private Step.Witness commit(String n){return new Step.Witness(n,StateRequest.unordered(new StateQuery.CommittedOffsets(group,Set.of(new TopicPartition(input,0)))),Step.WitnessTiming.WHEN_REACHED);}
    private Step.Witness offsets(String n,Set<TopicPartition> p){return new Step.Witness(n,new StateRequest(new StateQuery.PartitionOffsets(p),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private Step.Witness log(TransactionResolutionOracle.Log l){return log(l.witness(),l.partition());}
    private Step.Witness log(String n,TopicPartition p){return new Step.Witness(n,StateRequest.unordered(new StateQuery.LogRead(p,32,READ_COMMITTED)),Step.WitnessTiming.WHEN_REACHED);}
    private void at(String n,boolean live,Step... body){actions.add(new Checkpoint(n));steps.add(new Step.AwaitWorkloadCheckpoint(n,live?Step.CheckpointMode.LIVE_CONTROL_LANE:Step.CheckpointMode.QUIESCENT));steps.addAll(List.of(body));steps.add(new Step.ResumeWorkload(n));}
}
