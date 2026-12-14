// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.WitnessRef;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** Catalogue definitions expressed against the reusable actor vocabulary. */
final class ActorCatalogue {
    static final String COOPERATIVE="consumer.cooperative-member-churn";
    static final String LEAVE="consumer.explicit-member-leave";
    static final String PIPELINE="produce.held-head-pipeline";
    static final String ABORT_FINALITY="transaction.acknowledged-abort-finality";
    static final String LOST_COMMIT="transaction.end-commit-response-loss";
    static final String LOST_ABORT="transaction.end-abort-response-loss";
    static final String LOST_ENROL="transaction.enrol-response-loss", LOST_INIT="transaction.init-response-loss";
    static final String CONCURRENT="transaction.concurrent-transactions-retry";
    static final String UNAPPLIED_IDEMPOTENT="produce.before-apply-disconnect-idempotent";
    static final String UNAPPLIED_PLAIN="produce.before-apply-disconnect-plain";
    static final String SHORTFALL="produce.after-append-replica-shortfall";
    static final String DUPLICATE="produce.duplicate-sequence-relay";
    private static final Set<String> PRODUCE_RECOVERY=Set.of(UNAPPLIED_IDEMPOTENT,UNAPPLIED_PLAIN,SHORTFALL,DUPLICATE);
    private static final Set<String> TRANSACTIONS=Set.of(ABORT_FINALITY,LOST_COMMIT,LOST_ABORT,CONCURRENT,LOST_ENROL,LOST_INIT);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    private static final Fragment.Parameter GROUP=Fragment.Parameter.string("group","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders-group"));
    private ActorCatalogue() {}
    static boolean contains(String id,String revision) { return "1".equals(revision) && (Set.of(COOPERATIVE,LEAVE,PIPELINE).contains(id) || TRANSACTIONS.contains(id) || PRODUCE_RECOVERY.contains(id)); }
    static Catalogue.Entry instantiate(String id,Map<String,String> arguments) {
        if(id.equals(DUPLICATE)) return duplicateSequence(List.of(TOPIC),bind(List.of(TOPIC),arguments));
        if(PRODUCE_RECOVERY.contains(id)) return produceRecovery(id,List.of(TOPIC),bind(List.of(TOPIC),arguments));
        if(id.equals(LOST_ENROL) || id.equals(LOST_INIT)) return coordinatorLoss(id,List.of(TOPIC),bind(List.of(TOPIC),arguments));
        if(TRANSACTIONS.contains(id)) return transaction(id,List.of(TOPIC),bind(List.of(TOPIC),arguments));
        var parameters=id.equals(PIPELINE)?List.of(TOPIC):List.of(TOPIC,GROUP);
        // Use the same typed parameter binder as the preceding catalogue revisions.
        var bound=bind(parameters,arguments);
        return id.equals(PIPELINE)?pipeline(parameters,bound):group(id,parameters,bound);
    }
    private static Map<String,String> bind(List<Fragment.Parameter> parameters, Map<String,String> arguments) {
        Map<String,String> bound=new LinkedHashMap<>();
        for(var p:parameters) {
            String v=arguments.getOrDefault(p.name(),p.defaultValue().orElseThrow());
            if(!p.pattern().orElseThrow().matcher(v).matches()) throw new IllegalArgumentException("invalid parameter " + p.name());
            bound.put(p.name(),v);
        }
        if(!bound.keySet().containsAll(arguments.keySet())) throw new IllegalArgumentException("unknown actor recipe parameter");
        return Map.copyOf(bound);
    }
    private static Catalogue.Entry group(String id,List<Fragment.Parameter> parameters,Map<String,String> args) {
        String topic=args.get("topic"), group=args.get("group"); boolean coop=id.equals(COOPERATIVE);
        var actors=List.of(Actor.producer("writer",1),Actor.consumer("first",group,coop),Actor.consumer("second",group,coop));
        List<Action> actions=new ArrayList<>(); List<Step> steps=new ArrayList<>(); List<Assertion> assertions=new ArrayList<>(); var answers=new ActionAnswers();
        steps.add(new Step.StartWorkload()); actions.add(new Open("writer")); actions.add(new Metadata("writer")); actions.add(new Open("first"));
        if(coop) {
            assigned(actions,answers,"first",2); actions.add(send(new Fixed(0),"pre-0",new Fixed(1),"pre-1"));
            values(actions,answers,"first","pre-0","pre-1"); actions.add(new CheckRevocations("first")); answers.revocations(ActionRef.generated(actions.size()),List.of());
            at(actions,steps,"before-join",List.of(topology("routing-start",group)));
        }
        actions.add(new Open("second"));
        actions.add(new AwaitAssignment(List.of("first","second"),2,45000)); answers.assignment(ActionRef.generated(actions.size()),List.of(ActionAnswers.share("first",1),ActionAnswers.share("second",1)),List.of(0,1));
        // Capture the split before further traffic, so the no-rediscovery window starts at the split as in the source test.
        var split=new ArrayList<Step>(); if(!coop) split.add(topology("routing-start",group)); split.add(groupState("split",group));
        at(actions,steps,"split",split);
        if(coop) {
            actions.add(new BindPartition("second","moved")); actions.add(new BindPartition("first","kept"));
            actions.add(new CheckRevocations("first")); answers.revocations(ActionRef.generated(actions.size()),List.of(List.of(ActionAnswers.bound("moved"))));
            actions.add(send(new Bound("moved"),"post-moved",new Bound("kept"),"post-kept"));
            values(actions,answers,"second","post-moved"); values(actions,answers,"first","post-kept");
        }
        actions.add(new Close("second")); assigned(actions,answers,"first",2);
        if(coop) {
            actions.add(new CheckRevocations("first")); answers.revocations(ActionRef.generated(actions.size()),List.of(List.of(ActionAnswers.bound("moved"))));
            actions.add(send(new Bound("moved"),"post-leave-moved",new Bound("kept"),"post-leave-kept"));
            values(actions,answers,"first","post-leave-moved","post-leave-kept");
        } else {
            actions.add(send(new Fixed(0),"after-leave-0",new Fixed(1),"after-leave-1"));
            values(actions,answers,"first","after-leave-0","after-leave-1");
        }
        at(actions,steps,"recovered",List.of(groupState("after",group),topology("routing-end",group)));
        actions.add(new Close("first")); actions.add(new Close("writer")); steps.add(new Step.AwaitWorkload());
        assertions.add(new GroupChurnOracle(group,topic,2,"routing-start","split","after","routing-end",!coop));
        answers.oracle().ifPresent(assertions::add);
        String description=coop?"Cooperative member add/remove retains the unrevoked partition and the coordinator.":"Explicit LeaveGroup removes one member and the surviving member rejoins and consumes every partition on the same coordinator.";
        return entry(id,description,parameters,args,topic,group,2,steps,assertions,PlanBuilder.generated(topic,actors,actions));
    }
    private static Catalogue.Entry pipeline(List<Fragment.Parameter> parameters,Map<String,String> args) {
        String topic=args.get("topic"); var partition=new TopicPartition(topic,0); var hold=new RuleId("held-head");
        List<Step> steps=new ArrayList<>(); List<Action> actions=new ArrayList<>(); List<Assertion> assertions=new ArrayList<>(); var reads=new ReadExpectations(); var answers=new ActionAnswers();
        steps.add(new Step.StartWorkload()); actions.add(new Open("writer"));
        actions.add(new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(0),"warm"))));
        at(actions,steps,"warm",List.of(offsets("warm",partition),new Step.Inject(new FaultRule(hold,
                RequestSelector.of(KafkaApiKey.of(0),topic,0,new Occurrence(1,OccurrenceScope.CLUSTER)),
                RequestPhase.BEFORE_SEND,new RuleAction.WithholdResponse()))));
        actions.add(new QueueProduce("writer",List.of(new ActorWorkload.Record(new Fixed(0),"b0"))));
        steps.add(new Step.AwaitHold(hold)); at(actions,steps,"head",List.of());
        List<ActorWorkload.Record> tail=new ArrayList<>(); for(int i=1;i<5;i++) tail.add(new ActorWorkload.Record(new Fixed(0),"b"+i));
        actions.add(new QueueProduce("writer",tail)); actions.add(new NoAcks("writer",2000));answers.noCompletion(ActionRef.generated(actions.size()));
        at(actions,steps,"queued",List.of(offsets("held",partition))); steps.add(new Step.ReleaseHold(hold));
        actions.add(new AwaitAcks("writer",30000));answers.allAcknowledged(ActionRef.generated(actions.size()));
        List<Catalogue.ExpectedRecord> readback=new ArrayList<>(); readback.add(new Catalogue.ExpectedRecord(0,0,null,"warm"));
        for(int i=0;i<5;i++) readback.add(new Catalogue.ExpectedRecord(0,i+1,null,"b"+i));
        actions.add(new Readback(studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED,ActorWorkload.ReadExtent.of(readback)));reads.readback(ActionRef.generated(actions.size()),studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED,readback);
        at(actions,steps,"acked",List.of(offsets("final",partition))); actions.add(new Close("writer")); steps.add(new Step.AwaitWorkload());
        steps.add(new Step.Witness("records",new StateRequest(new StateQuery.LogRead(partition,32,ReadIsolation.READ_UNCOMMITTED),ConsistencyGuarantee.UNORDERED),Step.WitnessTiming.AFTER_WORKLOAD));
        assertions.add(new FaultAppliedAssertion(hold,1));
        assertions.add(new StateInvariantOracle("only head applied while held, six durable records at end",List.of(
                new StateInvariant.EndOffset("warm",partition,Comparison.EXACTLY,1),new StateInvariant.EndOffset("held",partition,Comparison.EXACTLY,2),
                new StateInvariant.EndOffset("final",partition,Comparison.EXACTLY,6))));
        assertions.add(CountOracle.between(KafkaApiKey.of(0),CountOracle.Target.REQUESTS,1,5,"warm","final").onPartition(partition));
        List<StateValue.LogRecord> records=new ArrayList<>(); records.add(new StateValue.LogRecord(0,null,"warm".getBytes(StandardCharsets.UTF_8)));
        for(int i=0;i<5;i++) records.add(new StateValue.LogRecord(i+1,null,("b"+i).getBytes(StandardCharsets.UTF_8)));
        assertions.add(new ExactLogOracle(WitnessRef.log("records"),partition,0,6,records));
        reads.oracle(topic).ifPresent(assertions::add); answers.oracle().ifPresent(assertions::add);
        return entry(PIPELINE,"A non-idempotent producer pipelines five records behind an applied held response, receives no early callback, then completes in send order.",parameters,args,topic,"",1,steps,assertions,
                PlanBuilder.generated(topic,List.of(Actor.producer("writer",5)),actions));
    }
    private static Catalogue.Entry produceRecovery(String id,List<Fragment.Parameter> parameters,Map<String,String> args) {
        String topic=args.get("topic"); var p=new TopicPartition(topic,0);
        boolean shortfall=id.equals(SHORTFALL), plain=id.equals(UNAPPLIED_PLAIN);
        var retry=new RuleId("retry-fault"); var raw=new RuleId("raw-fault");
        List<Actor> actors=new ArrayList<>(List.of(plain?Actor.producer("writer",1):Actor.idempotentProducer("writer")));
        List<Action> actions=new ArrayList<>(); List<Step> steps=new ArrayList<>(); List<Assertion> assertions=new ArrayList<>(); var reads=new ReadExpectations();
        steps.add(new Step.StartWorkload()); actions.add(new Open("writer"));
        actions.add(one("writer","before"));
        at(actions,steps,"baseline",List.of(offsets("before",p),new Step.Inject(new FaultRule(retry,
                RequestSelector.of(KafkaApiKey.of(0),topic,0,new Occurrence(1,OccurrenceScope.CLUSTER)),
                shortfall?RequestPhase.AFTER_APPLY_BEFORE_RESPONSE:RequestPhase.BEFORE_APPLY,
                shortfall?new RuleAction.ReturnError(KafkaErrorCode.of(20)):new RuleAction.DisconnectConnection()))));
        String second=shortfall?"shortfall":"retried";
        actions.add(one("writer",second));
        at(actions,steps,"retried",List.of(offsets("retry",p)));
        assertions.add(new RetryIdentityOracle(retry,p,"retry",shortfall?OptionalInt.of(20):OptionalInt.empty(),!shortfall,plain));
        assertions.add(new StateInvariantOracle("one append per acknowledged operation",List.of(
                new StateInvariant.EndOffset("before",p,Comparison.EXACTLY,1),new StateInvariant.EndOffset("retry",p,Comparison.EXACTLY,2))));
        List<Catalogue.ExpectedRecord> expected=new ArrayList<>(List.of(expected(0,"before"),expected(1,second)));
        if(shortfall) {
            actions.add(one("writer","next")); expected.add(expected(2,"next"));
        }
        actions.add(new Readback(studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED,ActorWorkload.ReadExtent.of(expected)));reads.readback(ActionRef.generated(actions.size()),studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED,expected); actions.add(new Close("writer"));
        if(shortfall) {
            actors.add(Actor.wire("raw")); actions.add(new Open("raw")); actions.add(new WireConnect("raw",0,20000));
            at(actions,steps,"raw-ready",List.of(offsets("before-raw",p),new Step.Inject(new FaultRule(raw,
                    RequestSelector.of(KafkaApiKey.of(0),topic,0,new Occurrence(1,OccurrenceScope.CLUSTER)),
                    RequestPhase.AFTER_APPLY_BEFORE_RESPONSE,new RuleAction.ReturnError(KafkaErrorCode.of(20))))));
            actions.add(new WireProduce("raw",0,7,"raw-ambiguous",20000)); assertions.add(WireExpectations.produceAt(actions.size(),20)); actions.add(new Close("raw"));
            at(actions,steps,"raw-done",List.of(offsets("after-raw",p)));
            assertions.add(new FaultAppliedAssertion(raw,1));
            assertions.add(new CountOracle(KafkaApiKey.of(0),CountOracle.Target.REQUESTS,Comparison.EXACTLY,1,"before-raw","after-raw").onPartition(p));
            assertions.add(new StateInvariantOracle("raw error accompanies a durable append",List.of(
                    new StateInvariant.EndOffset("before-raw",p,Comparison.EXACTLY,3),new StateInvariant.EndOffset("after-raw",p,Comparison.EXACTLY,4))));
            expected.add(expected(3,"raw-ambiguous"));
        }
        steps.add(new Step.AwaitWorkload()); steps.add(txLog("records",p,ReadIsolation.READ_UNCOMMITTED,Step.WitnessTiming.AFTER_WORKLOAD));
        assertions.add(new ExactLogOracle(WitnessRef.log("records"),p,0,expected.size(),logRecords(expected)));
        String description=shortfall?"Applied replica shortfall: identical retry and continued native producer, followed by one exact Produce v7 receiving the actual error despite a durable append.":"Before-apply disconnect with native retry and one durable copy, using the declared producer profile.";
        reads.oracle(topic).ifPresent(assertions::add);
        return entry(id,description,parameters,args,topic,"",1,steps,assertions,PlanBuilder.generated(topic,actors,actions));
    }
    private static Catalogue.Entry duplicateSequence(List<Fragment.Parameter> parameters, Map<String,String> args) {
        String topic=args.get("topic"); var p=new TopicPartition(topic,0);
        var raw=new RuleId("raw-duplicate"); var nativeRule=new RuleId("native-duplicate");
        var actors=List.of(Actor.idempotentProducer("seed"),Actor.wire("raw"),Actor.idempotentProducer("writer"));
        List<Action> actions=new ArrayList<>(); List<Step> steps=new ArrayList<>(); List<Assertion> assertions=new ArrayList<>();
        steps.add(new Step.StartWorkload()); actions.add(new Open("seed")); actions.add(new Metadata("seed"));
        actions.add(one("seed","seed")); actions.add(new Close("seed"));
        actions.add(new Open("raw")); actions.add(new WireConnect("raw",0,20000));
        at(actions,steps,"raw-ready",List.of(offsets("before-raw",p),new Step.Inject(duplicateRule(raw,p))));
        actions.add(new WireProduce("raw",0,7,"dup",20000)); assertions.add(WireExpectations.produceAt(actions.size(),46)); actions.add(new Close("raw"));
        at(actions,steps,"raw-done",List.of(offsets("after-raw",p),new Step.Inject(duplicateRule(nativeRule,p))));
        actions.add(new Open("writer")); actions.add(one("writer","kgo-dup")); actions.add(new Close("writer"));
        at(actions,steps,"native-done",List.of(offsets("after-native",p)));
        steps.add(new Step.AwaitWorkload()); steps.add(txLog("records",p,ReadIsolation.READ_UNCOMMITTED,Step.WitnessTiming.AFTER_WORKLOAD));
        assertions.add(new FaultAppliedAssertion(raw,1)); assertions.add(new FaultAppliedAssertion(nativeRule,1));
        assertions.add(new CountOracle(KafkaApiKey.of(0),CountOracle.Target.REQUESTS,Comparison.EXACTLY,1,"before-raw","after-raw").onPartition(p));
        assertions.add(new CountOracle(KafkaApiKey.of(0),CountOracle.Target.REQUESTS,Comparison.EXACTLY,1,"after-raw","after-native").onPartition(p));
        // These are synthetic before-apply errors: the native client's success is not evidence of a durable append.
        assertions.add(new ExactLogOracle(WitnessRef.log("records"),p,0,1,logRecords(List.of(expected(0,"seed")))));
        return entry(DUPLICATE,"Exact Produce v7 relays DUPLICATE_SEQUENCE_NUMBER once; a fresh native idempotent client completes on that error without resending.",parameters,args,topic,"",1,steps,assertions,PlanBuilder.generated(topic,actors,actions));
    }
    private static FaultRule duplicateRule(RuleId rule,TopicPartition p) {
        return new FaultRule(rule,RequestSelector.of(KafkaApiKey.of(0),p.topic(),p.partition(),new Occurrence(1,OccurrenceScope.CLUSTER)),
                RequestPhase.BEFORE_APPLY,new RuleAction.ReturnError(KafkaErrorCode.of(46)));
    }
    private static Produce one(String actor,String value) { return new Produce(actor,List.of(new ActorWorkload.Record(new Fixed(0),value))); }
    /** A coordinator-side response loss includes broker-wide severance, not only the held socket. */
    private static Catalogue.Entry coordinatorLoss(String id,List<Fragment.Parameter> parameters,Map<String,String> args) {
        String topic=args.get("topic"), txn=topic+"-txn", value=id.equals(LOST_INIT)?"identified":"once";
        var answers=new ActionAnswers(); var partition=new TopicPartition(topic,0); var rule=new RuleId("lost-coordinator-response");
        var api=KafkaApiKey.of(id.equals(LOST_INIT)?22:24);
        var hold=new Step.Inject(new FaultRule(rule,new RequestSelector(api,Optional.empty(),Optional.empty(),new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_SEND,new RuleAction.WithholdResponse()));
        List<Action> actions=new ArrayList<>(); List<Step> steps=new ArrayList<>();
        if(id.equals(LOST_INIT)) steps.add(hold); // arm before client creation
        steps.add(new Step.StartWorkload()); actions.add(new Open("writer")); actions.add(new BeginTransaction("writer"));
        if(id.equals(LOST_ENROL)) at(actions,steps,"begun",List.of(hold));
        actions.add(new QueueProduce("writer",List.of(new ActorWorkload.Record(new Fixed(0),value))));
        actions.add(new Checkpoint("queued")); steps.add(new Step.AwaitWorkloadCheckpoint("queued",Step.CheckpointMode.LIVE_CONTROL_LANE));
        steps.add(new Step.AwaitFaultApplied(rule,Duration.ofSeconds(30)));
        steps.add(topology("coordinator",txn));
        steps.add(new Step.ReleaseHold(rule,Optional.of("coordinator")));
        steps.add(new Step.ResumeWorkload("queued"));
        actions.add(new AwaitAcks("writer",60000));answers.allAcknowledged(ActionRef.generated(actions.size())); actions.add(new EndTransaction("writer",true,60000,0)); actions.add(new Close("writer"));
        var reads=new ReadExpectations(); var expected=List.of(expected(0,value)); actions.add(new Readback(ReadIsolation.READ_COMMITTED,ActorWorkload.ReadExtent.of(expected)));reads.readback(ActionRef.generated(actions.size()),ReadIsolation.READ_COMMITTED,expected); steps.add(new Step.AwaitWorkload());
        steps.add(txLog("visible",partition,ReadIsolation.READ_COMMITTED,Step.WitnessTiming.AFTER_WORKLOAD));
        List<Assertion> assertions=new ArrayList<>(List.of(new FaultAppliedAssertion(rule,1),new ExactLogOracle(WitnessRef.log("visible"),partition,0,2,logRecords(expected)))); reads.oracle(topic).ifPresent(assertions::add); answers.oracle().ifPresent(assertions::add);
        String description="The coordinator applies the request, all its admitted sockets are severed while the response is held, and the hold is independently proven discarded with the lost connection. Native Produce succeeds, commit succeeds, and the committed record appears exactly once.";
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(4));
        return new Catalogue.Entry(id,"1",description,scenario,parameters,args,topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,List.of(Actor.transactionalProducer("writer",txn)),actions)));
    }
    private static Catalogue.Entry transaction(String id,List<Fragment.Parameter> parameters,Map<String,String> args) {
        String topic=args.get("topic"), txn=topic+"-txn";
        var partition=new TopicPartition(topic,0);
        List<Actor> actors=new ArrayList<>(List.of(Actor.transactionalProducer("writer",txn)));
        List<Action> actions=new ArrayList<>(); List<Step> steps=new ArrayList<>(); List<Assertion> assertions=new ArrayList<>(); var reads=new ReadExpectations();
        steps.add(new Step.StartWorkload()); actions.add(new Open("writer")); actions.add(new Metadata("writer"));
        List<Catalogue.ExpectedRecord> physical=new ArrayList<>(), visible=new ArrayList<>();
        String description;
        if(id.equals(ABORT_FINALITY)) {
            txWrite(actions,"writer","aborted"); actions.add(new EndTransaction("writer",false,60000,0)); actions.add(new Close("writer"));
            actors.add(Actor.transactionalProducer("committer",topic+"-commit")); actions.add(new Open("committer"));
            txWrite(actions,"committer","committed"); actions.add(new EndTransaction("committer",true,60000,0)); actions.add(new Close("committer"));
            physical.add(expected(0,"aborted")); physical.add(expected(2,"committed")); visible.add(expected(2,"committed"));
            assertions.add(new TransactionRequestOracle(KafkaApiKey.of(26),txn,Optional.of(true),"",0,0,Optional.empty(),0));
            description="Acknowledged abort releases the last stable offset; aborted data exists physically, a later independent committed record is visible, and no commit was sent for the aborting ID.";
        } else if(id.equals(CONCURRENT)) {
            txWrite(actions,"writer","warm"); actions.add(new EndTransaction("writer",true,60000,0));
            var rule=new RuleId("concurrent-transactions");
            at(actions,steps,"warm",List.of(offsets("warm",partition),new Step.Inject(new FaultRule(rule,
                    new RequestSelector(KafkaApiKey.of(24),Optional.empty(),Optional.empty(),new Occurrence(1,OccurrenceScope.CLUSTER,3)),
                    RequestPhase.BEFORE_APPLY,new RuleAction.ReturnError(KafkaErrorCode.of(51))))));
            txWrite(actions,"writer","after"); actions.add(new EndTransaction("writer",true,60000,0)); actions.add(new Close("writer"));
            assertions.add(new TransactionRequestOracle(KafkaApiKey.of(24),txn,Optional.empty(),"warm",3,10,Optional.of(rule),3));
            physical.add(expected(0,"warm")); physical.add(expected(2,"after")); visible.addAll(physical);
            description="Three CONCURRENT_TRANSACTIONS errors on AddPartitionsToTxn are attributed to the active transaction ID; at most ten attempts and exactly one committed record per transaction.";
        } else {
            boolean commit=id.equals(LOST_COMMIT); String first=commit?"committed-once":"doomed";
            txWrite(actions,"writer",first);
            var rule=new RuleId("lost-end-txn");
            at(actions,steps,"written",List.of(offsets("written",partition),new Step.Inject(new FaultRule(rule,
                    new RequestSelector(KafkaApiKey.of(26),Optional.empty(),Optional.empty(),new Occurrence(1,OccurrenceScope.CLUSTER)),
                    RequestPhase.AFTER_APPLY_BEFORE_RESPONSE,new RuleAction.DisconnectConnection()))));
            actions.add(new EndTransaction("writer",commit,60000,60000));
            assertions.add(new TransactionRequestOracle(KafkaApiKey.of(26),txn,Optional.of(commit),"written",1,Integer.MAX_VALUE,Optional.of(rule),1));
            physical.add(expected(0,first));
            if(commit) {
                visible.add(expected(0,first));
                assertions.add(new TransactionRequestOracle(KafkaApiKey.of(26),txn,Optional.of(false),"written",0,0,Optional.empty(),0));
                description="Applied commit response lost; only retriable errors may be returned before successful commit, with one visible record and no abort.";
            } else {
                actions.add(new NoCommittedRecords(0, 4000));reads.nothingCommitted(ActionRef.generated(actions.size()),studio.goodlabs.kafka.kestrel.domain.identity.TopicRef.primary(),0);
                at(actions,steps,"aborted",List.of(txLog("aborted",partition,ReadIsolation.READ_COMMITTED,Step.WitnessTiming.WHEN_REACHED)));
                assertions.add(new ExactLogOracle(WitnessRef.log("aborted"),partition,0,2,List.of()));
                txWrite(actions,"writer","kept"); actions.add(new EndTransaction("writer",true,60000,0));
                physical.add(expected(2,"kept")); visible.add(expected(2,"kept"));
                description="Applied abort response lost; abort completes, nothing is read_committed before the same producer's next transaction, then only the new committed record is visible.";
            }
            actions.add(new Close("writer"));
        }
        actions.add(new Readback(ReadIsolation.READ_UNCOMMITTED,ActorWorkload.ReadExtent.of(physical)));reads.readback(ActionRef.generated(actions.size()),ReadIsolation.READ_UNCOMMITTED,physical);
        actions.add(new Readback(ReadIsolation.READ_COMMITTED,ActorWorkload.ReadExtent.of(visible)));reads.readback(ActionRef.generated(actions.size()),ReadIsolation.READ_COMMITTED,visible);
        steps.add(new Step.AwaitWorkload());
        steps.add(txLog("physical",partition,ReadIsolation.READ_UNCOMMITTED,Step.WitnessTiming.AFTER_WORKLOAD));
        steps.add(txLog("visible",partition,ReadIsolation.READ_COMMITTED,Step.WitnessTiming.AFTER_WORKLOAD));
        long end=physical.size()*2L;
        assertions.add(new ExactLogOracle(WitnessRef.log("physical"),partition,0,end,logRecords(physical)));
        assertions.add(new ExactLogOracle(WitnessRef.log("visible"),partition,0,end,logRecords(visible)));
        reads.oracle(topic).ifPresent(assertions::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(4));
        return new Catalogue.Entry(id,"1",description,scenario,parameters,args,topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,actors,actions)));
    }
    private static void txWrite(List<Action> actions,String actor,String value) {
        actions.add(new BeginTransaction(actor)); actions.add(new Produce(actor,List.of(new ActorWorkload.Record(new Fixed(0),value)),60000));
    }
    private static Catalogue.ExpectedRecord expected(long offset,String value) { return new Catalogue.ExpectedRecord(0,offset,null,value); }
    private static List<StateValue.LogRecord> logRecords(List<Catalogue.ExpectedRecord> records) {
        return records.stream().map(r->new StateValue.LogRecord(r.offset(),null,r.value().getBytes(StandardCharsets.UTF_8))).toList();
    }
    private static Step.Witness txLog(String name,TopicPartition p,ReadIsolation isolation,Step.WitnessTiming timing) {
        return new Step.Witness(name,new StateRequest(new StateQuery.LogRead(p,32,isolation),ConsistencyGuarantee.UNORDERED),timing);
    }
    private static Catalogue.Entry entry(String id,String description,List<Fragment.Parameter> parameters,Map<String,String> args,String topic,String group,int partitions,
            List<Step> steps,List<Assertion> assertions,ActorWorkload workload) {
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,partitions)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(3));
        return new Catalogue.Entry(id,"1",description,scenario,parameters,args,topic,group,List.of(description),Optional.of(workload));
    }
    private static void at(List<Action> actions,List<Step> steps,String name,List<Step> inside) {
        actions.add(new Checkpoint(name)); steps.add(new Step.AwaitWorkloadCheckpoint(name)); steps.addAll(inside); steps.add(new Step.ResumeWorkload(name));
    }
    /** One member waits for the whole topic (two partitions) and is judged to hold all of it. */
    private static void assigned(List<Action> actions,ActionAnswers answers,String actor,int count) {
        actions.add(new AwaitAssignment(List.of(actor),count,45000)); answers.assignment(ActionRef.generated(actions.size()),List.of(ActionAnswers.share(actor,count)),List.of(0,1));
    }
    /** The member waits for these values and is judged to have received them. */
    private static void values(List<Action> actions,ActionAnswers answers,String actor,String... values) {
        actions.add(new AwaitValues(actor,List.of(values),30000)); answers.valuesIncluding(ActionRef.generated(actions.size()),List.of(values));
    }
    private static Produce send(Partition first,String firstValue,Partition second,String secondValue) {
        return new Produce("writer",List.of(new ActorWorkload.Record(first,firstValue),new ActorWorkload.Record(second,secondValue)));
    }
    private static Step.Witness topology(String name,String group) { return witness(name,new StateQuery.Topology(Set.of(),Set.of(group))); }
    private static Step.Witness groupState(String name,String group) { return witness(name,new StateQuery.GroupState(group)); }
    private static Step.Witness offsets(String name,TopicPartition partition) { return witness(name,new StateQuery.PartitionOffsets(Set.of(partition))); }
    private static Step.Witness witness(String name,StateQuery query) { return new Step.Witness(name,new StateRequest(query,ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED); }
}
