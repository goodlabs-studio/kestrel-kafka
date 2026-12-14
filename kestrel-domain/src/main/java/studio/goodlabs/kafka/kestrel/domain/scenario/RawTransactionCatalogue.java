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
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.TransactionOperation.*;
import static studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle.Match.*;
import static studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.*;

/** Classic transaction protocol negative controls and recovery, with explicit identity adoption. */
final class RawTransactionCatalogue {
    static final String NORMAL="transaction.wire-commit-abort-continuity", REABORT="transaction.wire-repeated-abort", FENCE="transaction.wire-competing-sockets",
            REINIT="transaction.wire-unknown-producer-reinit", EPOCH="transaction.wire-wrong-epoch-recovery", REFUSED="transaction.wire-fenced-end-relay";
    static final List<String> IDS=List.of(NORMAL,REABORT,FENCE,REINIT,EPOCH,REFUSED);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    private final String topic,txn;
    private final TopicPartition partition;
    private final List<Actor> actors=new ArrayList<>();
    private final List<Action> actions=new ArrayList<>();
    private final List<Step> steps=new ArrayList<>();
    private final List<Assertion> assertions=new ArrayList<>();
    private final WireExpectations wire=new WireExpectations();
    private final ReadExpectations reads=new ReadExpectations();
    private RawTransactionCatalogue(String topic) { this.topic=topic; txn="txn-"+topic; partition=new TopicPartition(topic,0); }
    static Catalogue.Entry instantiate(String id,Map<String,String> args) { return new RawTransactionCatalogue(Fragment.binding(List.of(TOPIC),args).apply("${topic}")).build(id); }
    private Catalogue.Entry build(String id) {
        String description;
        steps.add(new Step.StartWorkload());
        open("first"); init("first"); enrol("first");
        if(id.equals(NORMAL)) {
            at("start"); produce("first","commit-me",0); end("first",true,EXACT,0,0); at("committed");
            enrol("first"); produce("first","abort-me",0); end("first",false,EXACT,0,0); at("aborted");
            count(26,true,"start","committed",1,1); count(26,false,"committed","aborted",1,1); count(22,null,"start","aborted",0,0);
            description="Classic commit and abort reuse the same producer identity and continue the per-partition sequence without another InitProducerID.";
            visible("commit-me");
        } else if(id.equals(FENCE)) {
            produce("first","older-open",0); open("second"); init("second"); enrol("second"); produce("second","newer-owner",0); end("second",true,EXACT,0,0);
            at("newer-committed"); end("first",true,NONZERO,0,0); at("older-refused"); count(26,true,"newer-committed","older-refused",1,1); actions.add(new Close("second"));
            description="Two independently connected clients share one transactional ID; the older socket cannot commit after the newer one commits.";
            visible("newer-owner");
        } else {
            produce("first","healthy",0); end("first",true,EXACT,0,0); enrol("first");
            if(id.equals(REABORT)) {
                produce("first","once",0); end("first",false,EXACT,0,0); at("first-abort");
                end("first",false,ANY,0,0); at("repeat-abort"); count(26,false,"first-abort","repeat-abort",1,1);
                enrol("first"); produce("first","again",0); end("first",true,EXACT,0,0); visible("healthy","again");
                description="A repeated abort gets a protocol response (any code), and the same producer tuple remains usable for a subsequent committed transaction.";
            } else {
                produce("first",id.equals(REFUSED)?"to-fence":"pre-fault",0);
                var rule=new RuleId("refusal"); int api=id.equals(REFUSED)?26:0; int error=id.equals(REFUSED)?90:id.equals(REINIT)?59:47;
                var selector=api==0?RequestSelector.of(KafkaApiKey.of(0),topic,0,new Occurrence(1,OccurrenceScope.CLUSTER)):
                        new RequestSelector(KafkaApiKey.of(26),Optional.empty(),Optional.empty(),new Occurrence(1,OccurrenceScope.CLUSTER));
                at("before-fault",new Step.Inject(new FaultRule(rule,selector,RequestPhase.BEFORE_APPLY,new RuleAction.ReturnError(KafkaErrorCode.of(error)))));
                if(id.equals(REFUSED)) {
                    end("first",true,EXACT,error,0); at("refused");
                    assertions.add(new TransactionRequestOracle(KafkaApiKey.of(26),txn,Optional.of(true),"before-fault",1,1,Optional.of(rule),1,"refused"));
                    description="A broker PRODUCER_FENCED on EndTxn must be relayed as exactly that error, not synthetic success.";
                    visible("healthy");
                } else {
                    produce("first",id.equals(REINIT)?"fault":"fenced",error);
                    if(id.equals(REINIT)) end("first",false,ANY,0,0); else end("first",true,NONZERO,0,10);
                    at("before-reinit"); if(id.equals(REINIT)) initDistinct("first"); else init("first"); enrol("first"); at("reinitialized");
                    count(22,null,"before-reinit","reinitialized",1,1); produce("first",id.equals(REINIT)?"recovered":"after-reinit",0); end("first",true,EXACT,0,0);
                    assertions.add(new FaultAppliedAssertion(rule,1));
                    description=id.equals(REINIT)?"UNKNOWN_PRODUCER_ID is relayed; explicit InitProducerID obtains a different identity and a subsequent transaction commits.":"INVALID_PRODUCER_EPOCH is relayed; a deliberately invalid epoch cannot commit, then legitimate reinitialization recovers.";
                    visible("healthy",id.equals(REINIT)?"recovered":"after-reinit");
                }
            }
        }
        actions.add(new Close("first")); steps.add(new Step.AwaitWorkload());
        reads.oracle(topic).ifPresent(assertions::add);
        wire.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(4));
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,actors,actions)));
    }
    private void open(String a) { actors.add(Actor.classicTransactionWire(a,txn)); actions.add(new Open(a)); exchange(a,DISCOVER,EXACT,0,"",Optional.empty(),0); }
    private final java.util.Map<String,ActionRef> inits=new java.util.HashMap<>();
    private void init(String a) { exchange(a,INIT,EXACT,0,"",Optional.empty(),0); inits.put(a,ActionRef.generated(actions.size())); }
    /** An InitProducerId that must issue an identity other than the one this actor held. */
    private void initDistinct(String a) { var earlier=inits.get(a); init(a); wire.distinctIdentity(inits.get(a),earlier); }
    private void enrol(String a) { exchange(a,ENROL,EXACT,0,"",Optional.empty(),0); }
    private void produce(String a,String value,int code) { exchange(a,PRODUCE,EXACT,code,value,Optional.empty(),0); }
    private void end(String a,boolean commit,studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle.Match outcome,int code,int delta) { exchange(a,END,outcome,code,"",Optional.of(commit),delta); }
    private void exchange(String actor,TransactionOperation op,studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle.Match outcome,int code,String value,Optional<Boolean> commit,int delta) {
        actions.add(new TransactionExchange(actor,op,value,commit,delta,20000)); var ref=ActionRef.generated(actions.size());
        switch(outcome) { case EXACT -> wire.transaction(ref,code); case NONZERO -> wire.transactionRefused(ref); case ANY -> wire.transactionObserved(ref); }
    }
    private void at(String name,Step... extra) { actions.add(new Checkpoint(name)); steps.add(new Step.AwaitWorkloadCheckpoint(name)); steps.add(new Step.Witness(name,new StateRequest(new StateQuery.PartitionOffsets(Set.of(partition)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED)); steps.addAll(List.of(extra));steps.add(new Step.ResumeWorkload(name)); }
    private void count(int api,Boolean commit,String from,String to,int min,int max) { assertions.add(new TransactionRequestOracle(KafkaApiKey.of(api),txn,Optional.ofNullable(commit),from,min,max,Optional.empty(),0,to)); }
    private void visible(String... values) {
        actions.add(new ReadValuesWindow(0,READ_COMMITTED,4000));reads.window(ActionRef.generated(actions.size()),READ_COMMITTED,"",0,List.of(values));
        actions.add(new Checkpoint("visible"));steps.add(new Step.AwaitWorkloadCheckpoint("visible"));
        steps.add(new Step.Witness("visible-log",new StateRequest(new StateQuery.LogRead(partition,32,READ_COMMITTED),ConsistencyGuarantee.UNORDERED),Step.WitnessTiming.WHEN_REACHED));steps.add(new Step.ResumeWorkload("visible"));
        assertions.add(new LogValuesOracle("visible-log",partition,List.of(values),Set.of()));
    }
}
