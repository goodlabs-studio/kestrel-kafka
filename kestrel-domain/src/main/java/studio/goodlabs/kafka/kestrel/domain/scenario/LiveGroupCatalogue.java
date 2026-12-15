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
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** Membership-state faults on a genuinely live background consumer. */
final class LiveGroupCatalogue {
    static final String REBALANCE="consumer.live-rebalance-in-progress", GENERATION="consumer.live-illegal-generation", MEMBER="consumer.live-unknown-member";
    static final List<String> IDS=List.of(REBALANCE,GENERATION,MEMBER);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    private static final Fragment.Parameter GROUP=Fragment.Parameter.string("group","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders-group"));
    /**
     * Revision 2 of the unknown-member recipe: its member states a 10 s session timeout and 3 s heartbeat instead of the client's 45 s default.
     * Revision 1 is retired (see the catalogue revision lifecycle in remote-catalogue.md); the other recipes here stay at revision 1.
     */
    static final String MEMBER_REVISION="2";
    static final int MEMBER_SESSION_MILLIS=10_000, MEMBER_HEARTBEAT_MILLIS=3_000;
    static Catalogue.Entry instantiate(String id,String revision,Map<String,String> arguments) {
        boolean timed=id.equals(MEMBER);
        var params=List.of(TOPIC,GROUP); var binding=Fragment.binding(params,arguments);
        var bound=new TreeMap<String,String>(); params.forEach(p->bound.put(p.name(),binding.apply("${"+p.name()+"}")));
        String topic=bound.get("topic"), group=bound.get("group");
        int error=switch(id) {case REBALANCE->27; case GENERATION->22; case MEMBER->25; default->throw new IllegalArgumentException("unknown membership recipe");};
        var rule=new RuleId("membership-error");
        var fault=new FaultRule(rule, new RequestSelector(KafkaApiKey.of(12),Optional.empty(),Optional.empty(),Optional.of(group),new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_APPLY,new RuleAction.ReturnError(KafkaErrorCode.of(error)));
        var plan=new PlanBuilder();
        plan.operation(new Open("writer"));plan.operation(new Metadata("writer"));plan.operation(new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(0),"before"))));plan.operation(new Open("member"));
        plan.operation(new AwaitValues("member",List.of("before"),45000)).expecting(Expect.valuesExactly(List.of("before")));plan.operation(new Checkpoint("armed"));
        plan.operation(new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(0),"after"))));plan.operation(new AwaitValues("member",List.of("after"),60000)).expecting(Expect.valuesIncluding(List.of("after")));
        plan.operation(new Checkpoint("recovered"));plan.operation(new Close("member"));plan.operation(new Close("writer"));
        var steps=List.<Step>of(new Step.StartWorkload(),new Step.AwaitWorkloadCheckpoint("armed",Step.CheckpointMode.LIVE_CONTROL_LANE),topology(topic,group,"before"),new Step.Inject(fault),new Step.AwaitFaultApplied(rule,Duration.ofSeconds(30)),new Step.ResumeWorkload("armed"),new Step.AwaitWorkloadCheckpoint("recovered",Step.CheckpointMode.LIVE_CONTROL_LANE),topology(topic,group,"after"),new Step.ResumeWorkload("recovered"),new Step.AwaitWorkload());
        var expectations=new ArrayList<GroupTrafficOracle.Expected>();
        for(int api:List.of(8,9,10,11,12,13,14)) expectations.add(new GroupTrafficOracle.Expected(api,api==12?1:0,api==10?0:Integer.MAX_VALUE,Set.of(8,11,12,14).contains(api)?"before":"",Set.of()));
        // the member consumes the first value exactly, and the second among others
        var assertions=List.<Assertion>of(new FaultAppliedAssertion(rule,1),new GroupTrafficOracle(group,"before","after",expectations,List.of(),false),
                plan.assertions(topic).answers().orElseThrow());
        String description="An established native consumer receives one scoped Heartbeat membership error "+error+", then consumes the next record within 60 seconds without group coordinator rediscovery or rerouting; replays are permitted."
                +(timed?" Revision 2 states the member's session timeout (10 s) and heartbeat interval (3 s) so that the rejoin after the error does not wait for the client's 45 s default session timeout; the injected error, the recovery and every traffic bound of revision 1 are unchanged.":"");
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(4));
        return new Catalogue.Entry(id,revision,description,scenario,params,bound,topic,group,List.of(description),Optional.of(plan.build(topic,List.of(Actor.producer("writer",1),timed?Actor.timedConsumer("member",group,MEMBER_SESSION_MILLIS,MEMBER_HEARTBEAT_MILLIS):Actor.consumer("member",group,false)))));
    }
    private static Step.Witness topology(String topic,String group,String name) {return new Step.Witness(name,new StateRequest(new StateQuery.Topology(Set.of(topic),Set.of(group)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
}
