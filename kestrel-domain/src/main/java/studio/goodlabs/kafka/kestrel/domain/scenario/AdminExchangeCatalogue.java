// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.time.Duration;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** Administrative requests retain resource identity, explicit versions, validation-only mode and request-window evidence. */
final class AdminExchangeCatalogue {
    static final String VALIDATE="admin.validate-only", RETRY="admin.not-controller-recovery";
    static final List<String> IDS=List.of(VALIDATE,RETRY);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    private final String topic;
    private final TopicPartition anchor;
    private final List<TopicSpec> topics=new ArrayList<>();
    private final List<Actor> actors=new ArrayList<>();
    private final List<Action> actions=new ArrayList<>();
    private final List<Step> steps=new ArrayList<>();
    private final List<Assertion> assertions=new ArrayList<>();
    private final ActionAnswers answers=new ActionAnswers();
    private final List<StateInvariant> states=new ArrayList<>();
    private AdminExchangeCatalogue(String topic){this.topic=topic;anchor=new TopicPartition(topic,0);}
    static Catalogue.Entry instantiate(String id,Map<String,String> args){return new AdminExchangeCatalogue(Fragment.binding(List.of(TOPIC),args).apply("${topic}")).build(id);}
    private Catalogue.Entry build(String id){
        String description;
        steps.add(new Step.StartWorkload());
        actors.add(Actor.wire("admin"));actions.add(new Open("admin"));
        if(id.equals(VALIDATE)){
            String fresh=topic+"-fresh",bad=topic+"-invalid",multi=topic+"-multi";
            // A known baseline gives the DescribeConfigs expectations concrete values, without a client-side assumption about defaults.
            topics.add(new TopicSpec(topic,1,Map.of("retention.ms","60000")));topics.add(new TopicSpec(multi,3));
            actors.add(Actor.wire("direct"));actions.add(new Open("direct"));
            mark("before-create",offsets("before-create"),layout("initial",topic,fresh,bad,multi));
            state("initial",fresh,0);state("initial",bad,0);state("initial",topic,1);state("initial",multi,3);
            exact("admin",TopicAdminKind.CREATE,true,7,AdminRoute.CONTROLLER,resource(fresh,1,0),resource(topic,1,36));
            exact("admin",TopicAdminKind.CREATE,true,7,AdminRoute.CONTROLLER,resource(bad,0,37));
            exact("direct",TopicAdminKind.CREATE,true,7,AdminRoute.DIRECT_CONTROLLER,resource(bad,0,37));actions.add(new Close("direct"));
            mark("validated-create",offsets("validated-create"),layout("validated-create-layout",fresh,bad));
            state("validated-create-layout",fresh,0);state("validated-create-layout",bad,0);
            assertions.add(new CountOracle(KafkaApiKey.of(19),CountOracle.Target.REQUESTS,Comparison.EXACTLY,3,"before-create","validated-create"));
            exact("admin",TopicAdminKind.CREATE,false,7,AdminRoute.CONTROLLER,resource(fresh,1,0));
            mark("real-create",layout("real-create",fresh));state("real-create",fresh,1);
            exact("admin",TopicAdminKind.EXPAND,true,3,AdminRoute.CONTROLLER,resource(topic,3,0));
            mark("validated-expand",layout("validated-expand",topic));state("validated-expand",topic,1);
            exact("admin",TopicAdminKind.EXPAND,false,3,AdminRoute.CONTROLLER,resource(topic,3,0));
            mark("real-expand",layout("real-expand",topic));state("real-expand",topic,3);
            exact("admin",TopicAdminKind.EXPAND,true,3,AdminRoute.CONTROLLER,resource(multi,1,37));
            mark("invalid-expand",layout("invalid-expand",multi));state("invalid-expand",multi,3);
            exact("admin",TopicAdminKind.DESCRIBE_CONFIG,false,4,AdminRoute.CONTROLLER,described("60000"));
            exact("admin",TopicAdminKind.SET_CONFIG,true,1,AdminRoute.CONTROLLER,config("424242"));
            exact("admin",TopicAdminKind.DESCRIBE_CONFIG,false,4,AdminRoute.CONTROLLER,described("60000"));
            exact("admin",TopicAdminKind.SET_CONFIG,false,1,AdminRoute.CONTROLLER,config("424242"));
            exact("admin",TopicAdminKind.DESCRIBE_CONFIG,false,4,AdminRoute.CONTROLLER,described("424242"));
            description="Validate-only CreateTopics v7, CreatePartitions v3 and IncrementalAlterConfigs v1 on one retained controller socket preserve per-resource verdicts and leave state unchanged; real controls mutate it. DescribeConfigs v4 verifies the configured retention value. The invalid creation is also executed directly on a separate controller socket; exactly three validation requests reach the backend.";
        }else if(id.equals(RETRY)){
            topics.add(new TopicSpec(topic,1));
            actors.add(Actor.producer("writer",1));actions.add(new Open("writer"));actions.add(new Metadata("writer"));actions.add(new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(0),"warm"))));actions.add(new Close("writer"));
            scoped(TopicAdminKind.EXPAND,37,topic+"-grow",2,true);
            scoped(TopicAdminKind.CREATE,19,topic+"-fresh",1,false);
            scoped(TopicAdminKind.DELETE,20,topic+"-delete",0,true);
            description="One native administration client recovers from exactly two topic-scoped NOT_CONTROLLER applications for each of CreatePartitions, CreateTopics and DeleteTopics. A same-API decoy succeeds while the fault is armed and consumes none. Complete request-window evidence and the eight-request ceiling accompany independent state witnesses for both resources.";
        }else throw new IllegalArgumentException("unknown admin exchange definition");
        actions.add(new Close("admin"));steps.add(new Step.AwaitWorkload());
        assertions.add(new StateInvariantOracle("independent topic layouts",states));
        answers.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,topics,KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(5));
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,actors,actions)));
    }
    private void scoped(TopicAdminKind kind,int apiNumber,String target,int count,boolean initiallyExists){
        String decoy=target+"-decoy",prefix=kind.name().toLowerCase(Locale.ROOT),before=prefix+"-before",middle=prefix+"-decoy",after=prefix+"-after";
        if(initiallyExists){topics.add(new TopicSpec(target,1));topics.add(new TopicSpec(decoy,1));}
        var rule=new RuleId(prefix+"-not-controller");var api=KafkaApiKey.of(apiNumber);
        mark(before,offsets(before),layout(before+"-layout",target,decoy),new Step.Inject(new FaultRule(rule,new RequestSelector(api,Optional.of(target),Optional.empty(),new Occurrence(1,OccurrenceScope.CLUSTER,2)),RequestPhase.BEFORE_APPLY,new RuleAction.ReturnError(KafkaErrorCode.of(41)))));
        state(before+"-layout",target,initiallyExists?1:0);state(before+"-layout",decoy,initiallyExists?1:0);
        nativeAdmin(kind,resource(decoy,count,0));
        mark(middle,offsets(middle),layout(middle+"-layout",target,decoy));
        state(middle+"-layout",target,initiallyExists?1:0);state(middle+"-layout",decoy,count);
        nativeAdmin(kind,resource(target,count,0));
        steps.add(new Step.AwaitFaultApplied(rule,Duration.ofSeconds(5)));
        mark(after,offsets(after),layout(after+"-layout",target,decoy));
        state(after+"-layout",target,count);state(after+"-layout",decoy,count);
        assertions.add(new FaultAppliedAssertion(rule,2));
        assertions.add(new FaultApplicationWindowOracle(rule,api,0,before,middle));
        assertions.add(new FaultApplicationWindowOracle(rule,api,2,middle,after));
        assertions.add(new CountOracle(api,CountOracle.Target.REQUESTS,Comparison.AT_LEAST,1,before,middle));
        assertions.add(new CountOracle(api,CountOracle.Target.REQUESTS,Comparison.AT_LEAST,3,middle,after));
        assertions.add(new CountOracle(api,CountOracle.Target.REQUESTS,Comparison.AT_MOST,8,before,after));
    }
    /** A resource of an administration request together with the verdict the definition requires for it: the request and the answer are separate statements. */
    private record Res(TopicAdminResource request,ActionAnswerOracle.TopicVerdict verdict){}
    private Res config(String value){return new Res(new TopicAdminResource(topic,0,"retention.ms",value),ActionAnswers.verdict(topic,0));}
    private Res described(String value){return new Res(new TopicAdminResource(topic,0,"retention.ms",""),ActionAnswers.described(topic,value));}
    private static Res resource(String topic,int partitions,int error){return new Res(new TopicAdminResource(topic,partitions,"",""),ActionAnswers.verdict(topic,error));}
    private void exact(String actor,TopicAdminKind kind,boolean validate,int version,AdminRoute route,Res... resources){actions.add(new TopicAdmin(actor,kind,Arrays.stream(resources).map(Res::request).toList(),60000,validate,route,OptionalInt.of(version)));states(resources);}
    private void nativeAdmin(TopicAdminKind kind,Res... resources){actions.add(new TopicAdmin("admin",kind,Arrays.stream(resources).map(Res::request).toList(),60000));states(resources);}
    private void states(Res... resources){answers.topics(ActionRef.generated(actions.size()),Arrays.stream(resources).map(Res::verdict).toArray(ActionAnswerOracle.TopicVerdict[]::new));}
    private void state(String witness,String name,int count){states.add(new StateInvariant.TopicLayout(witness,name,count==0?OptionalInt.empty():OptionalInt.of(count)));}
    private Step.Witness offsets(String name){return new Step.Witness(name,new StateRequest(new StateQuery.PartitionOffsets(Set.of(anchor)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private static Step.Witness layout(String name,String... topics){return new Step.Witness(name,new StateRequest(StateQuery.Topology.ofTopics(topics),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private void mark(String name,Step... inside){actions.add(new Checkpoint(name));steps.add(new Step.AwaitWorkloadCheckpoint(name));steps.addAll(List.of(inside));steps.add(new Step.ResumeWorkload(name));}
}
