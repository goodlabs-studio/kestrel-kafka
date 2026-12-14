// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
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
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.GroupOperation.*;
import static studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariant.MembershipRelation.*;

/** The classic group protocol family. Each recipe owns the exact protocol choreography and
 * independent state/trace expectations; the binding only knows typed wire operations. */
final class GroupWireCatalogue {
    static final String JOIN_MOVE="consumer.coordinator-move-join", SYNC_MOVE="consumer.coordinator-move-sync",
            COMMIT_MOVE="consumer.coordinator-move-commit", FETCH_MOVE="consumer.coordinator-move-fetch",
            LEAVE_MOVE="consumer.coordinator-move-leave", LIFECYCLE="consumer.classic-wire-lifecycle",
            LOADING="consumer.coordinator-loading-retained", UNAVAILABLE="consumer.coordinator-unavailable-rediscovery",
            AUTHORIZATION="consumer.group-authorization-retained", TIMEOUT="consumer.applied-commit-timeout-retained";
    static final List<String> IDS=List.of(JOIN_MOVE,SYNC_MOVE,COMMIT_MOVE,FETCH_MOVE,LEAVE_MOVE,LIFECYCLE,LOADING,UNAVAILABLE,AUTHORIZATION,TIMEOUT);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    private static final Fragment.Parameter GROUP=Fragment.Parameter.string("group","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders-group"));
    private final String topic,group;
    private final TopicPartition partition;
    private final List<Action> actions=new ArrayList<>();
    private final List<Step> steps=new ArrayList<>();
    private final List<Assertion> assertions=new ArrayList<>();
    private final ActionAnswers answers=new ActionAnswers();
    private final WireExpectations wire=new WireExpectations();
    private final List<Actor> actors=new ArrayList<>();
    private GroupWireCatalogue(String topic,String group) { this.topic=topic; this.group=group; partition=new TopicPartition(topic,0); }
    static Catalogue.Entry instantiate(String id,Map<String,String> arguments) {
        var parameters=List.of(TOPIC,GROUP); var binding=Fragment.binding(parameters,arguments);
        Map<String,String> bound=new LinkedHashMap<>(); parameters.forEach(p->bound.put(p.name(),binding.apply("${"+p.name()+"}")));
        var builder=new GroupWireCatalogue(bound.get("topic"),bound.get("group"));
        return builder.build(id,parameters,bound);
    }
    private Catalogue.Entry build(String id,List<Fragment.Parameter> parameters,Map<String,String> bound) {
        actors.add(Actor.producer("seed",1)); actors.add(Actor.classicGroupWire("member",group));
        steps.add(new Step.StartWorkload()); actions.add(new Open("seed")); actions.add(new Metadata("seed"));
        for(int i=0;i<10;i++) actions.add(new Produce("seed",List.of(new ActorWorkload.Record(new Fixed(0),"r"+i))));
        actions.add(new Close("seed")); actions.add(new Open("member"));
        checkpoint("start",topology("start"));
        discover("start");
        String description;
        if(id.equals(LIFECYCLE)) {
            join(); op(SYNC,0); op(HEARTBEAT,0); op(HEARTBEAT,0); op(HEARTBEAT,0);
            commit(5,false,0); fetch(5); commit(8,false,0); fetch(8);
            checkpoint("done",topology("done"),committed("final"),membership("stable"));
            traffic("start","done",false,List.of(10,11,11,14,12,12,12,8,9,8,9),
                    e(10,1,"",0),e(11,2,"start",0,79),e(14,1,"start",0),e(12,3,"start",0),e(8,2,"start",0),e(9,2,"start",0));
            offset("final",8); stable("stable","start");
            description="Classic group lifecycle: exactly one discovery, two JoinGroup phases, sync, three heartbeats, two commit/fetch pairs on the retained coordinator and the final durable offset.";
        } else if(id.equals(LOADING) || id.equals(UNAVAILABLE)) {
            boolean loading=id.equals(LOADING); int error=loading?14:15; long target=loading?5:4;
            join(); op(SYNC,0);
            var rule=new RuleId("commit-refusal");
            checkpoint("before",topology("before"),new Step.Inject(new FaultRule(rule,
                    new RequestSelector(KafkaApiKey.of(8),Optional.empty(),Optional.empty(),Optional.of(group),new Occurrence(1,OccurrenceScope.CLUSTER)),
                    RequestPhase.BEFORE_APPLY,new RuleAction.ReturnError(KafkaErrorCode.of(error)))));
            commit(target,false,error); checkpoint("rejected",topology("rejected"),committed("unapplied"));
            if(!loading) discover("before");
            commit(target,false,0); if(loading) op(HEARTBEAT,0);
            checkpoint("done",topology("done"),committed("final"));
            traffic("before","rejected",false,List.of(8),e(8,1,"before",error));
            if(loading) traffic("rejected","done",false,List.of(8,12),e(8,1,"before",0),e(12,1,"before",0),e(10,0,""));
            else traffic("rejected","done",false,List.of(10,8),e(10,1,"",0),e(8,1,"before",0));
            assertions.add(new FaultAppliedAssertion(rule,1));
            assertions.add(new StateInvariantOracle("refused commit was not applied",List.of(new StateInvariant.CommittedAbsent("unapplied",partition))));
            offset("final",target);
            description=loading?"A loading coordinator returns error 14; retry on the same wire connection succeeds without rediscovery and the member remains live.":"A coordinator-unavailable commit is refused without state change; discovery reaches the backend, names the same coordinator, and retry succeeds.";
        } else if(id.equals(AUTHORIZATION)) {
            var deniedJoin=new RuleId("denied-join");
            checkpoint("before-join",topology("before-join"),fault(deniedJoin,11,30,RequestPhase.BEFORE_APPLY));
            op(JOIN,30); checkpoint("join-denied",topology("join-denied"));
            traffic("before-join","join-denied",false,List.of(11),e(11,1,"start",30),e(10,0,""));
            join(); op(SYNC,0);
            var deniedCommit=new RuleId("denied-commit");
            checkpoint("before-commit",topology("before-commit"),fault(deniedCommit,8,30,RequestPhase.BEFORE_APPLY));
            traffic("join-denied","before-commit",false,List.of(11,11,14),e(11,2,"start",0,79),e(14,1,"start",0),e(10,0,""));
            commit(3,false,30);
            var deniedFetch=new RuleId("denied-fetch");
            checkpoint("commit-denied",topology("commit-denied"),committed("unapplied"),fault(deniedFetch,9,30,RequestPhase.BEFORE_APPLY));
            traffic("before-commit","commit-denied",false,List.of(8),e(8,1,"start",30),e(10,0,""));
            assertions.add(new StateInvariantOracle("denied commit does not apply",List.of(new StateInvariant.CommittedAbsent("unapplied",partition))));
            op(FETCH,30); checkpoint("fetch-denied",topology("fetch-denied"));
            traffic("commit-denied","fetch-denied",false,List.of(9),e(9,1,"start",30),e(10,0,""));
            commit(3,false,0); op(HEARTBEAT,0); checkpoint("done",topology("done"),committed("final"),membership("stable"));
            traffic("fetch-denied","done",false,List.of(8,12),e(8,1,"start",0),e(12,1,"start",0),e(10,0,""));
            for(var rule:List.of(deniedJoin,deniedCommit,deniedFetch)) assertions.add(new FaultAppliedAssertion(rule,1));
            offset("final",3); stable("stable","fetch-denied");
            description="Group authorization errors on JoinGroup, OffsetCommit and OffsetFetch are relayed on one retained wire connection; the denied commit is absent and normal membership and commit recover without rediscovery.";
        } else if(id.equals(TIMEOUT)) {
            join(); op(SYNC,0);
            var timedOut=new RuleId("applied-commit-timeout");
            checkpoint("before",topology("before"),committed("initial"),fault(timedOut,8,7,RequestPhase.AFTER_APPLY_BEFORE_RESPONSE));
            commit(5,false,7);
            checkpoint("ambiguous",topology("ambiguous"),committed("applied"));
            traffic("before","ambiguous",false,List.of(8),e(8,1,"start",7),e(10,0,""));
            fetch(5); commit(5,false,0); fetch(5); op(HEARTBEAT,0);
            checkpoint("done",topology("done"),committed("final"),membership("stable"));
            traffic("ambiguous","done",false,List.of(9,8,9,12),e(9,2,"start",0),e(8,1,"start",0),e(12,1,"start",0),e(10,0,""));
            assertions.add(new FaultAppliedAssertion(timedOut,1));
            assertions.add(new StateInvariantOracle("no offset before ambiguous commit",List.of(new StateInvariant.CommittedAbsent("initial",partition))));
            offset("applied",5); offset("final",5); stable("stable","ambiguous");
            description="Applied OffsetCommit response is replaced by REQUEST_TIMED_OUT; OffsetFetch reveals the durable outcome on the retained connection, retry is idempotent, and the member remains live without rediscovery.";
        } else {
            int staleApi;
            if(id.equals(JOIN_MOVE)) { op(JOIN_PHASE_ONE,79); staleApi=11; }
            else if(id.equals(SYNC_MOVE)) { join(); staleApi=14; }
            else if(id.equals(FETCH_MOVE)) { commit(7,true,0); fetch(7); staleApi=9; }
            else { join(); op(SYNC,0); staleApi=id.equals(COMMIT_MOVE)?8:13; if(staleApi==8) commit(3,false,0); }
            var before=new ArrayList<Step>(); before.add(topology("old"));
            if(staleApi==8) before.add(committed("baseline"));
            if(staleApi==13) before.add(membership("before-leave"));
            // Only the named group's coordinator is relevant to these experiments. This replaces
            // the old retry-until-global-rehash fixture with the native targeted mutation.
            before.add(new Step.Mutate(ClusterMutation.MoveGroupCoordinator.of(group)));
            before.add(topology("new")); checkpoint("move",before.toArray(Step[]::new));
            switch(staleApi) {
                case 11 -> op(JOIN,16);
                case 14 -> op(SYNC,16);
                case 8 -> commit(5,false,16);
                case 9 -> op(FETCH,16);
                case 13 -> op(LEAVE,16);
                default -> throw new IllegalStateException("unexpected stale API");
            }
            var rejected=new ArrayList<Step>(); rejected.add(topology("rejected"));
            if(staleApi==8) rejected.add(committed("rejected-offset"));
            if(staleApi==13) rejected.add(membership("rejected-members"));
            checkpoint("rejected",rejected.toArray(Step[]::new));
            traffic("old","rejected",true,List.of(staleApi),e(staleApi,1,"old",16));
            discover("new");
            checkpoint("rediscovered",topology("rediscovered"));
            traffic("rejected","rediscovered",false,List.of(10),e(10,1,"",0));
            switch(staleApi) {
                case 11 -> { op(JOIN_STABLE,0); op(SYNC,0); op(HEARTBEAT,0); checkpoint("done",topology("done"),membership("stable"));
                    traffic("rediscovered","done",false,List.of(),range(11,1,5,"new",0,79,25,27),e(14,1,"new",0),e(12,1,"new",0)); stable("stable","rediscovered"); }
                case 14 -> { op(SYNC_OR_REJOIN,0); op(HEARTBEAT,0); checkpoint("done",topology("done"),membership("stable"));
                    traffic("rediscovered","done",false,List.of(),range(14,1,2,"new",0,22,25,27),range(11,0,5,"new",0,79,25,27),e(12,1,"new",0)); stable("stable","rediscovered"); }
                case 8 -> { commit(5,false,0); commit(5,false,0); fetch(5); checkpoint("done",topology("done"),committed("final"));
                    traffic("rediscovered","done",false,List.of(8,8,9),e(8,2,"new",0),e(9,1,"new",0)); offset("baseline",3); offset("rejected-offset",3); offset("final",5); }
                case 9 -> { fetch(7); checkpoint("done",topology("done"),committed("final"));
                    traffic("rediscovered","done",false,List.of(9),e(9,1,"new",0)); offset("final",7);
                    actors.add(Actor.consumer("reader",group,false)); actions.add(new Open("reader")); actions.add(new AwaitValues("reader",List.of("r7","r8","r9"),45000));answers.valuesExactly(ActionRef.generated(actions.size()),List.of("r7","r8","r9")); actions.add(new Close("reader")); }
                case 13 -> { op(LEAVE,0); checkpoint("departed",topology("departed"),membership("empty"));
                    traffic("rediscovered","departed",false,List.of(13),e(13,1,"new",0));
                    join(); op(SYNC,0); op(HEARTBEAT,0); checkpoint("done",topology("done"),membership("stable"));
                    traffic("departed","done",false,List.of(11,11,14,12),e(11,2,"new",0,79),e(14,1,"new",0),e(12,1,"new",0));
                    assertions.add(StateFacts.members(group,"before-leave",1,"",ANY,"start"));
                    assertions.add(StateFacts.members(group,"rejected-members",1,"before-leave",SAME,""));
                    assertions.add(StateFacts.members(group,"empty",0,"",ANY,""));
                    assertions.add(StateFacts.members(group,"stable",1,"before-leave",DISJOINT,"departed")); }
                default -> throw new IllegalStateException("unexpected recovery API");
            }
            description="Coordinator moves before classic API "+staleApi+": stale request rejected by old broker, discovery reaches backend, operation recovers on new coordinator with independent group/offset evidence.";
        }
        actions.add(new Close("member")); steps.add(new Step.AwaitWorkload());
        wire.oracle().ifPresent(assertions::add);
        answers.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(4));
        return new Catalogue.Entry(id,"1",description,scenario,parameters,bound,topic,group,List.of(description),Optional.of(PlanBuilder.generated(topic,actors,actions)));
    }
    private Step.Inject fault(RuleId id,int api,int error,RequestPhase phase) {
        return new Step.Inject(new FaultRule(id,RequestSelector.ofGroup(KafkaApiKey.of(api),group,new Occurrence(1,OccurrenceScope.CLUSTER)),phase,new RuleAction.ReturnError(KafkaErrorCode.of(error))));
    }
    private void discover(String witness) { actions.add(new GroupExchange("member",DISCOVER,OptionalLong.empty(),false,20000,witness)); wire.group(ActionRef.generated(actions.size()),0); }
    private void join() { op(JOIN_PHASE_ONE,79); op(JOIN,0); }
    private void op(GroupOperation op,int error) { actions.add(new GroupExchange("member",op,OptionalLong.empty(),false,op==JOIN_STABLE||op==SYNC_OR_REJOIN?100000:20000,"")); wire.group(ActionRef.generated(actions.size()),error); }
    private void commit(long offset,boolean memberless,int error) { actions.add(new GroupExchange("member",COMMIT,OptionalLong.of(offset),memberless,20000,"")); wire.group(ActionRef.generated(actions.size()),error); }
    private void fetch(long offset) { actions.add(new GroupExchange("member",FETCH,OptionalLong.empty(),false,20000,"")); wire.groupOffset(ActionRef.generated(actions.size()),offset); }
    private void checkpoint(String name,Step... inside) { actions.add(new Checkpoint(name)); steps.add(new Step.AwaitWorkloadCheckpoint(name)); steps.addAll(List.of(inside)); steps.add(new Step.ResumeWorkload(name)); }
    private Step.Witness witness(String name,StateQuery q) { return new Step.Witness(name,new StateRequest(q,ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED); }
    private Step.Witness topology(String name) { return witness(name,new StateQuery.Topology(Set.of(topic),Set.of(group))); }
    private Step.Witness membership(String name) { return witness(name,new StateQuery.GroupState(group)); }
    private Step.Witness committed(String name) { return witness(name,new StateQuery.CommittedOffsets(group,Set.of(partition))); }
    private void offset(String name,long value) { assertions.add(new StateInvariantOracle("committed offset at "+name,List.of(new StateInvariant.CommittedOffset(name,partition,Comparison.EXACTLY,value)))); }
    private void stable(String name,String since) { assertions.add(StateFacts.members(group,name,1,"",ANY,since)); }
    private GroupTrafficOracle.Expected e(int api,int count,String route,Integer... errors) { return range(api,count,count,route,errors); }
    private GroupTrafficOracle.Expected range(int api,int min,int max,String route,Integer... errors) { return new GroupTrafficOracle.Expected(api,min,max,route,Set.of(errors)); }
    private void traffic(String from,String to,boolean moved,List<Integer> order,GroupTrafficOracle.Expected... expected) { assertions.add(new GroupTrafficOracle(group,from,to,List.of(expected),order,moved)); }
}
