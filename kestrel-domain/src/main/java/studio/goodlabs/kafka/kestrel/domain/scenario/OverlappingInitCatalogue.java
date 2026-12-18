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
final class OverlappingInitCatalogue {
    static final String ID="transaction.overlapping-init-fencing";
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    private final String topic,txn;private final TopicPartition p;private final PlanBuilder plan=new PlanBuilder();private final List<Step> steps=new ArrayList<>();
    private OverlappingInitCatalogue(String topic){this.topic=topic;txn="txn-"+topic;p=new TopicPartition(topic,0);}
    static Catalogue.Entry instantiate(Map<String,String> args){return new OverlappingInitCatalogue(Fragment.binding(List.of(TOPIC),args).apply("${topic}")).build();}
    private Catalogue.Entry build(){var rule=new RuleId("older-init");steps.add(new Step.StartWorkload());open("old");open("newer");
        at("armed",false,new Step.Inject(new FaultRule(rule,new RequestSelector(KafkaApiKey.of(22),Optional.empty(),Optional.empty(),new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_SEND,new RuleAction.WithholdResponse())));
        var oldStart=plan.operation(new StartTransactionInit("old",90000));atAfter("held",true,new Step.AwaitHold(rule,Optional.of(Duration.ofSeconds(20))),state("old-state"));
        var newStart=plan.operation(new StartTransactionInit("newer",20000));var newAwait=plan.operation(new AwaitTransactionInit("newer",newStart.ref()));at("new-init",true,state("new-state"));
        write("newer-owner");at("first-commit",true,log("first-log"));at("release",true,new Step.ReleaseHold(rule));var oldAwait=plan.operation(new AwaitTransactionInit("old",oldStart.ref()));at("late",false);
        var probe=plan.operation(new ProbeSupersededTransaction("old","newer","stale-init-must-not-produce",10000));at("probed",false);write("newer-still-owner");plan.operation(new Close("old"));plan.operation(new Close("newer"));plan.operation(new ReadValuesWindow(0,ReadIsolation.READ_COMMITTED,4000)).expecting(Expect.window(ReadIsolation.READ_COMMITTED,"",0,List.of("newer-owner","newer-still-owner")));at("final",false,log("final-log"));steps.add(new Step.AwaitWorkload());
        String desc="A genuinely held initial producer identity is delivered only after a separate connection acquires the same transaction ID and commits. An older success cannot authorize the newer tuple or admit a write or commit; the newer actor remains usable.";
        var compiled=plan.assertions(topic);var assertions=new ArrayList<Assertion>(List.of(new OverlappingInitOracle(rule,txn,p,"old",oldAwait.ref(),"newer",newAwait.ref(),probe.ref(),"held","new-init","first-commit","late","probed","final","old-state","new-state"),new LogValuesOracle("first-log",p,List.of("newer-owner"),Set.of()),new LogValuesOracle("final-log",p,List.of("newer-owner","newer-still-owner"),Set.of())));
        compiled.wire().ifPresent(assertions::add);compiled.reads().ifPresent(assertions::add);
        var scenario=new Scenario(ID,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(4));return new Catalogue.Entry(ID,"1",desc,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(desc),Optional.of(plan.build(topic,List.of(Actor.classicTransactionWire("old",txn),Actor.classicTransactionWire("newer",txn)))));}
    private void open(String actor){plan.operation(new Open(actor));plan.operation(new TransactionExchange(actor,DISCOVER,"",Optional.empty(),0,20000)).expecting(ok());}
    private static Statement ok(){return Expect.wireError(ActorWireReport.Kind.TRANSACTION,0);}
    private void write(String value){plan.operation(new TransactionExchange("newer",ENROL,"",Optional.empty(),0,20000)).expecting(ok());plan.operation(new TransactionExchange("newer",PRODUCE,value,Optional.empty(),0,20000)).expecting(ok());plan.operation(new TransactionExchange("newer",END,"",Optional.of(true),0,20000)).expecting(ok());}
    private Step.Witness state(String name){return new Step.Witness(name,StateRequest.unordered(new StateQuery.TransactionState(txn)),Step.WitnessTiming.WHEN_REACHED);}
    private Step.Witness log(String name){return new Step.Witness(name,StateRequest.unordered(new StateQuery.LogRead(p,32,ReadIsolation.READ_COMMITTED)),Step.WitnessTiming.WHEN_REACHED);}
    /** A checkpoint whose frontier witness is taken only after {@code awaited} has been observed, so the frontier cannot precede the event it claims to include. */
    private void atAfter(String name,boolean live,Step awaited,Step... extra){plan.operation(new Checkpoint(name));steps.add(new Step.AwaitWorkloadCheckpoint(name,live?Step.CheckpointMode.LIVE_CONTROL_LANE:Step.CheckpointMode.QUIESCENT));steps.add(awaited);steps.add(new Step.Witness(name,new StateRequest(new StateQuery.PartitionOffsets(Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED));steps.addAll(List.of(extra));steps.add(new Step.ResumeWorkload(name));}
    private void at(String name,boolean live,Step... extra){plan.operation(new Checkpoint(name));steps.add(new Step.AwaitWorkloadCheckpoint(name,live?Step.CheckpointMode.LIVE_CONTROL_LANE:Step.CheckpointMode.QUIESCENT));steps.add(new Step.Witness(name,new StateRequest(new StateQuery.PartitionOffsets(Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED));steps.addAll(List.of(extra));steps.add(new Step.ResumeWorkload(name));}
}
