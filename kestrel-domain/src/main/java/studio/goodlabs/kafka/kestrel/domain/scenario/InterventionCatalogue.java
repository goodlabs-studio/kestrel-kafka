// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.scenario;

import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
import java.time.Duration;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** Portable Kafka obligations with an explicit optional external experiment slot.
 * Product bindings are outside the engine; the direct control exercises the same Kafka obligations. */
final class InterventionCatalogue {
    static final String LEADER="produce.leader-recovery-intervention", STATIC="consumer.static-member-intervention", EXISTING="produce.existing-client-leader-move", REJECTED="transaction.rejected-end-reuse";
    static final Set<String> IDS=Set.of(LEADER,STATIC,EXISTING,REJECTED);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    private static final Fragment.Parameter GROUP=Fragment.Parameter.string("group","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders-group"));
    private final List<Action> actions=new ArrayList<>();
    private final List<Step> steps=new ArrayList<>();
    private final List<Assertion> assertions=new ArrayList<>();
    private final ActionAnswers answers=new ActionAnswers();
    private final ReadExpectations reads=new ReadExpectations();
    private final List<Actor> actors=new ArrayList<>();
    private final String topic,group; private final TopicPartition p;
    private InterventionCatalogue(String topic,String group) {this.topic=topic;this.group=group;p=new TopicPartition(topic,0);}
    static Catalogue.Entry instantiate(String id,Map<String,String> args) {
        var params=id.equals(STATIC)?List.of(TOPIC,GROUP):List.of(TOPIC);
        var b=Fragment.binding(params,args); var bound=new TreeMap<String,String>(); params.forEach(x->bound.put(x.name(),b.apply("${"+x.name()+"}")));
        return new InterventionCatalogue(bound.get("topic"),bound.getOrDefault("group","")).build(id,params,bound);
    }
    private Catalogue.Entry build(String id,List<Fragment.Parameter> params,Map<String,String> args) {
        String description; List<String> slots=List.of();
        if(id.equals(LEADER)||id.equals(EXISTING)) {
            boolean trigger=id.equals(LEADER);
            steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(0))));
            steps.add(new Step.StartWorkload()); actors.add(Actor.producer("writer",1));actions.add(new Open("writer"));actions.add(new Metadata("writer"));
            write("writer","prime");
            var move=new RuleId("native-leader-move");
            if(trigger) {
                at("baseline",topology("old"),offsets("before-trigger"),new Step.Inject(new FaultRule(move,RequestSelector.of(KafkaApiKey.of(0),topic,0,new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_APPLY,new RuleAction.ApplyMutation(new ClusterMutation.MoveLeader(p,new BrokerId(1))))));
                write("writer","triggering");
                at("moved",topology("new"),offsets("after-trigger"));
                assertions.add(new FaultAppliedAssertion(move,1));
                assertions.add(new PartitionTrafficOracle(KafkaApiKey.of(0),p,"before-trigger","before-external",1,Integer.MAX_VALUE,OptionalInt.of(0),true,Set.of(6),true));
            } else {
                at("moved",topology("old"),new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(1))),topology("new"));
                actors.add(Actor.producer("probe",1)); actions.add(new Open("probe"));actions.add(new Metadata("probe"));actions.add(new Close("probe"));
            }
            write("writer","after-move");
            var seen=trigger?List.of("prime","triggering","after-move"):List.of("prime","after-move");
            actions.add(new Readback(studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED,ActorWorkload.ReadExtent.of(java.util.stream.IntStream.range(0,seen.size()).mapToObj(i->new Catalogue.ExpectedRecord(0,i,null,seen.get(i))).toList())));reads.readback(ActionRef.generated(actions.size()),studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED,java.util.stream.IntStream.range(0,seen.size()).mapToObj(i->new Catalogue.ExpectedRecord(0,i,null,seen.get(i))).toList());
            at("recovered",offsets("before-external"));
            if(trigger) assertions.add(new PartitionTrafficOracle(KafkaApiKey.of(0),p,"after-trigger","before-external",1,Integer.MAX_VALUE,OptionalInt.of(1),true,Set.of(0),true));
            if(trigger) { slots=List.of("external"); at("external"); write("writer","after-proxy-replacement"); }
            at("final-route",offsets("after-external"));
            if(trigger) assertions.add(new PartitionTrafficOracle(KafkaApiKey.of(0),p,"before-external","after-external",1,Integer.MAX_VALUE,OptionalInt.of(1),true,Set.of(0)));
            actions.add(new Close("writer"));steps.add(new Step.AwaitWorkload());steps.add(finalTopology());
            assertions.add(new TopologyRecoveryOracle(p,Optional.empty(),"old","new","terminal"));
            log("physical",ReadIsolation.READ_UNCOMMITTED,trigger?List.of("prime","triggering","after-move","after-proxy-replacement"):List.of("prime","after-move"));
            description=trigger?"Native request-triggered leader movement and recovery; an external action after recovery must preserve routing to the new leader.":"An existing producer reaches the moved leader after independent metadata refresh.";
        } else if(id.equals(STATIC)) {
            actors.add(Actor.producer("writer",1)); actors.add(Actor.staticConsumer("member",group,group+"-instance",15000,1500));
            steps.add(new Step.StartWorkload()); actions.add(new Open("writer"));actions.add(new Metadata("writer")); actions.add(new Open("member"));
            write("writer","before");actions.add(new AwaitValues("member",List.of("before"),45000));answers.valuesIncluding(ActionRef.generated(actions.size()),List.of("before"));
            at("before-external",groupState("membership-before")); slots=List.of("external");at("external");
            write("writer","after");actions.add(new AwaitValues("member",List.of("after"),60000));answers.valuesIncluding(ActionRef.generated(actions.size()),List.of("after"));
            at("recovered",groupState("membership-after"));actions.add(new Close("member"));actions.add(new Close("writer"));steps.add(new Step.AwaitWorkload());
            assertions.add(StateFacts.members(group,"membership-before",1,"",StateInvariant.MembershipRelation.ANY,""));
            // Do not require identity reuse: replays and a replacement member ID are legal.
            log("physical",ReadIsolation.READ_UNCOMMITTED,List.of("before","after"));
            description="The same continuously polling static client consumes before and after an external intervention, within a bounded recovery interval; identity reuse is not required.";
        } else {
            var txn=topic+"-txn"; actors.add(Actor.transactionalProducer("old",txn));actors.add(Actor.transactionalProducer("fresh",txn));
            steps.add(new Step.StartWorkload());actions.add(new Open("old"));actions.add(new Metadata("old"));actions.add(new BeginTransaction("old"));write("old","open");
            var rule=new RuleId("reject-end");
            at("written",offsets("written"),new Step.Inject(new FaultRule(rule,new RequestSelector(KafkaApiKey.of(26),Optional.empty(),Optional.empty(),new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_APPLY,new RuleAction.ReturnError(KafkaErrorCode.of(48)))));
            actions.add(new CommitAttempt("old",60000));answers.commitRefused(ActionRef.generated(actions.size()));actions.add(new AbandonTransaction("old",false,1000));
            at("rejected",offsets("rejected"));assertions.add(new TransactionRequestOracle(KafkaApiKey.of(26),txn,Optional.of(true),"written",1,Integer.MAX_VALUE,Optional.of(rule),1,"rejected"));
            actions.add(new Open("fresh"));actions.add(new BeginTransaction("fresh"));write("fresh","retry");actions.add(new EndTransaction("fresh",false,60000,0));actions.add(new Close("fresh"));actions.add(new NoCommittedRecords(0, 4000));reads.nothingCommitted(ActionRef.generated(actions.size()),studio.goodlabs.kafka.kestrel.domain.identity.TopicRef.primary(),0);steps.add(new Step.AwaitWorkload());
            log("visible",ReadIsolation.READ_COMMITTED,List.of());
            description="Rejected EndTxn must not commit; a fresh producer with the same transactional ID can produce and abort, with no visible committed record.";
        }
        reads.oracle(topic).ifPresent(assertions::add);
        answers.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(6));
        return new Catalogue.Entry(id,"1",description,scenario,params,args,topic,group,List.of(description),Optional.of(PlanBuilder.generated(topic,actors,actions,slots)));
    }
    private void write(String actor,String value) {actions.add(new Produce(actor,List.of(new ActorWorkload.Record(new Fixed(0),value))));}
    private void at(String name,Step... inside) {actions.add(new Checkpoint(name));steps.add(new Step.AwaitWorkloadCheckpoint(name));steps.addAll(List.of(inside));steps.add(new Step.ResumeWorkload(name));}
    private Step.Witness offsets(String name) {return new Step.Witness(name,new StateRequest(new StateQuery.PartitionOffsets(Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private Step.Witness topology(String name) {return new Step.Witness(name,new StateRequest(StateQuery.Topology.ofTopics(topic),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private Step.Witness finalTopology() {return new Step.Witness("terminal",new StateRequest(StateQuery.Topology.ofTopics(topic),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.AFTER_WORKLOAD);}
    private Step.Witness groupState(String name) {return new Step.Witness(name,new StateRequest(new StateQuery.GroupState(group),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private void log(String name,ReadIsolation isolation,List<String> values) {steps.add(new Step.Witness(name,new StateRequest(new StateQuery.LogRead(p,32,isolation),ConsistencyGuarantee.UNORDERED),Step.WitnessTiming.AFTER_WORKLOAD));assertions.add(new LogValuesOracle(name,p,values,Set.of()));}
}
