// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.time.Duration;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.nio.charset.StandardCharsets;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
import static studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle.AttemptOutcome.*;
import static studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.*;

/** Producer failures and multi-partition atomicity; variant families share one operation contract. */
final class OutcomeCatalogue {
    static final String FENCING="transaction.competing-producer-fencing", PLAIN_EPOCH="produce.invalid-epoch-recovery", MOVE="transaction.multi-partition-leader-move";
    private static final Map<String,Integer> ERRORS=Map.of("invalid-epoch",47,"producer-fenced",90,"invalid-state",48);
    static final List<String> IDS;
    static {
        var ids=new ArrayList<String>();
        for(String error:ERRORS.keySet().stream().sorted().toList()) for(String api:List.of("end","enrol")) ids.add("transaction."+error+"-"+api);
        ids.addAll(List.of(FENCING,PLAIN_EPOCH,MOVE)); IDS=List.copyOf(ids);
    }
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    private final String topic,txn;
    private final TopicPartition p0,p1;
    private final List<Actor> actors=new ArrayList<>();
    private final List<Action> actions=new ArrayList<>();
    private final List<Step> steps=new ArrayList<>();
    private final List<Assertion> assertions=new ArrayList<>();
    private final ActionAnswers answers=new ActionAnswers();
    private final ReadExpectations reads=new ReadExpectations();
    private OutcomeCatalogue(String topic) { this.topic=topic;txn="txn-"+topic; p0=new TopicPartition(topic,0);p1=new TopicPartition(topic,1); }
    static Catalogue.Entry instantiate(String id,Map<String,String> arguments) {
        var topic=Fragment.binding(List.of(TOPIC),arguments).apply("${topic}"); return new OutcomeCatalogue(topic).build(id);
    }
    private Catalogue.Entry build(String id) {
        int partitions=2; String description;
        if(id.equals(MOVE)) {
            actors.add(Actor.transactionalProducer("writer",txn));
            steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p0,new BrokerId(0)))); steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p1,new BrokerId(1)))); steps.add(new Step.StartWorkload());
            begin("writer"); write("writer",0,"p0a"); write("writer",1,"p1a");
            actions.add(new NoCommittedRecords(0, 4000));reads.nothingCommitted(ActionRef.generated(actions.size()),studio.goodlabs.kafka.kestrel.domain.identity.TopicRef.primary(),0); actions.add(new NoCommittedRecords(1, 4000));reads.nothingCommitted(ActionRef.generated(actions.size()),studio.goodlabs.kafka.kestrel.domain.identity.TopicRef.primary(),1);
            at("move",log("before-p0",p0,READ_COMMITTED),log("before-p1",p1,READ_COMMITTED),new Step.Mutate(new ClusterMutation.MoveLeader(p1,new BrokerId(0))));
            write("writer",0,"p0b");write("writer",1,"p1b"); actions.add(new EndTransaction("writer",true,60000,0)); actions.add(new Close("writer"));
            actions.add(new ReadValuesWindow(0,READ_COMMITTED,4000));reads.window(ActionRef.generated(actions.size()),READ_COMMITTED,"",0,List.of("p0a","p0b"));actions.add(new ReadValuesWindow(1,READ_COMMITTED,4000));reads.window(ActionRef.generated(actions.size()),READ_COMMITTED,"",1,List.of("p1a","p1b"));
            at("final",log("final-p0",p0,READ_COMMITTED),log("final-p1",p1,READ_COMMITTED));
            contents("before-p0",p0);contents("before-p1",p1);contents("final-p0",p0,"p0a","p0b");contents("final-p1",p1,"p1a","p1b");
            description="Two partitions with different leaders are enrolled in one transaction; neither is visible before a leader move and successful commit, both complete afterwards.";
        } else if(id.equals(FENCING)) {
            partitions=1;actors.add(Actor.transactionalProducer("first",txn));actors.add(Actor.transactionalProducer("second",txn));steps.add(new Step.StartWorkload());
            begin("first");write("first",0,"fenced-open");begin("second");write("second",0,"survivor");
            at("taken-over",offsets("taken-over",p0));
            attempt("first",0,"fenced-next",ERROR_CODES,Set.of(47,90),30000,0); actions.add(new CommitAttempt("first",60000));answers.commitRefused(ActionRef.generated(actions.size()));
            at("rejected",offsets("rejected",p0)); actions.add(new AbandonTransaction("first",false,20000));
            actions.add(new EndTransaction("second",true,60000,0)); actions.add(new Close("second"));
            actions.add(new ReadValuesWindow(0,READ_COMMITTED,4000));reads.window(ActionRef.generated(actions.size()),READ_COMMITTED,"",0,List.of("survivor"));at("final",log("visible",p0,READ_COMMITTED));
            assertions.add(new CountOracle(KafkaApiKey.of(0),CountOracle.Target.REQUESTS,Comparison.AT_MOST,3,"taken-over","rejected").onPartition(p0)); contents("visible",p0,"survivor");
            description="A second producer takes over the same transactional ID; the older producer is fenced, cannot commit, does not loop, and only the new producer is visible.";
        } else if(id.equals(PLAIN_EPOCH)) {
            partitions=1;actors.add(Actor.idempotentProducer("writer"));steps.add(new Step.StartWorkload());actions.add(new Open("writer"));actions.add(new Metadata("writer"));write("writer",0,"before");
            var rule=new RuleId("invalid-epoch"); at("before",offsets("before",p0),new Step.Inject(new FaultRule(rule,RequestSelector.of(KafkaApiKey.of(0),topic,0,new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_APPLY,new RuleAction.ReturnError(KafkaErrorCode.of(47)))));
            attempt("writer",0,"hit-by-fault",EITHER,Set.of(),45000,0);at("rejected",offsets("rejected",p0));
            attempt("writer",0,"after",SUCCESS,Set.of(),15000,60000); actions.add(new Close("writer"));
            at("final",log("visible",p0,READ_UNCOMMITTED));
            actions.add(new ReadValuesWindow(0,READ_UNCOMMITTED,10000,"visible"));reads.agreesWithLog(ActionRef.generated(actions.size()),READ_UNCOMMITTED,"",0,"visible");
            assertions.add(new FaultAppliedAssertion(rule,1));assertions.add(CountOracle.between(KafkaApiKey.of(0),CountOracle.Target.REQUESTS,1,4,"before","rejected").onPartition(p0));
            assertions.add(new LogValuesOracle("visible",p0,List.of("before","after"),Set.of("hit-by-fault")));
            description="An idempotent producer hits INVALID_PRODUCER_EPOCH; the original operation may succeed or fail, but attempts are bounded, later writes succeed and no stored record is duplicated.";
        } else {
            boolean end=id.endsWith("-end"); String error=id.substring("transaction.".length(),id.lastIndexOf('-')); int code=ERRORS.get(error); int api=end?26:24;
            actors.add(Actor.transactionalProducer("writer",txn)); actors.add(Actor.transactionalProducer("replacement",txn));steps.add(new Step.StartWorkload());
            begin("writer");write("writer",0,"before-fault");
            var rule=new RuleId("coordinator-refusal");
            at("before",offsets("before",p0),new Step.Inject(new FaultRule(rule,new RequestSelector(KafkaApiKey.of(api),Optional.empty(),Optional.empty(),new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_APPLY,new RuleAction.ReturnError(KafkaErrorCode.of(code)))));
            if(end) { actions.add(new CommitAttempt("writer",60000));answers.commitRefused(ActionRef.generated(actions.size())); } else attempt("writer",1,"new-partition",EITHER,Set.of(),30000,0);
            at("rejected",offsets("rejected",p0));
            assertions.add(new TransactionRequestOracle(KafkaApiKey.of(api),txn,end?Optional.of(true):Optional.empty(),"before",1,end?4:Integer.MAX_VALUE,Optional.of(rule),1,"rejected"));
            actions.add(new AbandonTransaction("writer",true,60000));
            actions.add(new NoCommittedRecords(0, 4000));reads.nothingCommitted(ActionRef.generated(actions.size()),studio.goodlabs.kafka.kestrel.domain.identity.TopicRef.primary(),0);actions.add(new NoCommittedRecords(1, 4000));reads.nothingCommitted(ActionRef.generated(actions.size()),studio.goodlabs.kafka.kestrel.domain.identity.TopicRef.primary(),1);
            at("not-visible",log("empty-p0",p0,READ_COMMITTED),log("empty-p1",p1,READ_COMMITTED));contents("empty-p0",p0);contents("empty-p1",p1);
            begin("replacement");attempt("replacement",0,"recovered",SUCCESS,Set.of(),15000,60000); actions.add(new EndTransaction("replacement",true,60000,0));actions.add(new Close("replacement"));
            actions.add(new ReadValuesWindow(0,READ_COMMITTED,4000));reads.window(ActionRef.generated(actions.size()),READ_COMMITTED,"",0,List.of("recovered"));actions.add(new NoCommittedRecords(1, 4000));reads.nothingCommitted(ActionRef.generated(actions.size()),studio.goodlabs.kafka.kestrel.domain.identity.TopicRef.primary(),1);
            at("final",log("recovered-p0",p0,READ_COMMITTED),log("recovered-p1",p1,READ_COMMITTED));contents("recovered-p0",p0,"recovered");contents("recovered-p1",p1);
            description="Coordinator returns "+error+" on "+(end?"EndTxn: commit fails within a bounded request count":"AddPartitionsToTxn for a new partition: outcome observed without assuming client internals")+". Failed transaction is never visible; the same transactional ID is reusable.";
        }
        steps.add(new Step.AwaitWorkload());
        reads.oracle(topic).ifPresent(assertions::add);
        answers.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,partitions)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(5));
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,actors,actions)));
    }
    private void begin(String actor) { actions.add(new Open(actor));actions.add(new BeginTransaction(actor)); }
    private void write(String actor,int p,String value) { actions.add(new Produce(actor,List.of(new ActorWorkload.Record(new Fixed(p),value)),60000)); }
    private void attempt(String actor,int p,String value,ActionAnswerOracle.AttemptOutcome outcome,Set<Integer> codes,int timeout,int retry) {actions.add(new ProduceAttempt(actor,new ActorWorkload.Record(new Fixed(p),value),timeout,retry));answers.outcome(ActionRef.generated(actions.size()),outcome,codes);}
    private void at(String name,Step... inside) { actions.add(new Checkpoint(name));steps.add(new Step.AwaitWorkloadCheckpoint(name));steps.addAll(List.of(inside));steps.add(new Step.ResumeWorkload(name)); }
    private Step.Witness offsets(String name,TopicPartition p) {return new Step.Witness(name,new StateRequest(new StateQuery.PartitionOffsets(Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private Step.Witness log(String name,TopicPartition p,ReadIsolation isolation) {return new Step.Witness(name,new StateRequest(new StateQuery.LogRead(p,32,isolation),ConsistencyGuarantee.UNORDERED),Step.WitnessTiming.WHEN_REACHED);}
    private void contents(String name,TopicPartition p,String... values) {assertions.add(new LogValuesOracle(name,p,List.of(values),Set.of()));}
}
