// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.time.Duration;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** Native admin calls retain per-resource verdicts; never split a multi-resource request. */
final class AdminCatalogue {
    static final String CREATE="admin.multi-resource-create-topics";
    static final String DELETE="admin.multi-resource-delete-topics", EXPAND="admin.expand-alter-topic";
    static final List<String> IDS=List.of(CREATE,DELETE,EXPAND);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    static Catalogue.Entry instantiate(String id,Map<String,String> args) {
        String topic=Fragment.binding(List.of(TOPIC),args).apply("${topic}");
        var plan=new PlanBuilder(); List<Step> steps=new ArrayList<>(); List<Assertion> assertions=new ArrayList<>(); String description;
        steps.add(new Step.StartWorkload());
        if(id.equals(CREATE)) {
            plan.operation(new Open("admin"));
            plan.operation(new CreateTopics("admin",List.of(new TopicCreation(topic,1),new TopicCreation(topic+"-fresh",1)),false,60000)).expecting(Expect.topics(ActionAnswers.verdict(topic,36),ActionAnswers.verdict(topic+"-fresh",0)));
            plan.operation(new Close("admin"));
            description="One native CreateTopics call returns TOPIC_ALREADY_EXISTS for an existing topic and success for a fresh topic, with distinct per-resource verdicts.";
            assertions.add(new RequestObservedAssertion(Optional.of(KafkaApiKey.of(19)),1));
        } else if(id.equals(DELETE)) {
            plan.operation(new Open("admin"));
            plan.operation(new TopicAdmin("admin",TopicAdminKind.DELETE,List.of(new TopicAdminResource(topic,0,"",""),new TopicAdminResource(topic+"-missing",0,"","")),20000)).expecting(Expect.topics(ActionAnswers.verdict(topic,0),ActionAnswers.verdict(topic+"-missing",3)));
            plan.operation(new Close("admin"));
            description="One native DeleteTopics call returns distinct success and UNKNOWN_TOPIC_OR_PARTITION outcomes; the independent backend confirms deletion.";
            steps.add(new Step.AwaitWorkload()); steps.add(layout("deleted",topic));
            assertions.add(new StateInvariantOracle("topic deleted",List.of(new StateInvariant.TopicLayout("deleted",topic,OptionalInt.empty()))));
            assertions.add(new RequestObservedAssertion(Optional.of(KafkaApiKey.of(20)),1));
        } else if(id.equals(EXPAND)) {
            plan.operation(new Open("admin"));
            plan.operation(new TopicAdmin("admin",TopicAdminKind.EXPAND,List.of(new TopicAdminResource(topic,3,"","")),60000)).expecting(Expect.topics(ActionAnswers.verdict(topic,0)));
            plan.operation(new Checkpoint("expanded"));
            plan.operation(new TopicAdmin("admin",TopicAdminKind.SET_CONFIG,List.of(new TopicAdminResource(topic,0,"retention.ms","123456")),60000)).expecting(Expect.topics(ActionAnswers.verdict(topic,0)));
            plan.operation(new Close("admin"));
            description="CreatePartitions expands to three partitions, independently witnessed before IncrementalAlterConfigs succeeds on the same native client.";
            steps.add(new Step.AwaitWorkloadCheckpoint("expanded")); steps.add(layout("expanded",topic)); steps.add(new Step.ResumeWorkload("expanded"));
            assertions.add(new StateInvariantOracle("expanded before alter",List.of(new StateInvariant.TopicLayout("expanded",topic,OptionalInt.of(3)))));
            assertions.add(new RequestObservedAssertion(Optional.of(KafkaApiKey.of(37)),1)); assertions.add(new RequestObservedAssertion(Optional.of(KafkaApiKey.of(44)),1));
        } else throw new IllegalArgumentException("unknown admin recipe");
        if(!id.equals(DELETE)) steps.add(new Step.AwaitWorkload());
        plan.assertions(topic).answers().ifPresent(assertions::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(3));
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(plan.build(topic,List.of(Actor.wire("admin")))));
    }
    private static Step.Witness layout(String name,String topic) { return new Step.Witness(name,new StateRequest(new StateQuery.Topology(Set.of(topic),Set.of()),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED); }
}
