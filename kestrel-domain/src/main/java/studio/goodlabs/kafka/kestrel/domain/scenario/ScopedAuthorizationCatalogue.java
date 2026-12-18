// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.WitnessRef;
import java.time.Duration;
import java.nio.charset.StandardCharsets;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
final class ScopedAuthorizationCatalogue {
    static final String ID="authorization.scoped-topic-batch";
    private static final List<Fragment.Parameter> PARAMS=List.of(Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("allowed")),Fragment.Parameter.string("denied","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("denied")));
    static Catalogue.Entry instantiate(Map<String,String> args){var b=Fragment.binding(PARAMS,args);String allowed=b.apply("${topic}"),denied=b.apply("${denied}");if(allowed.equals(denied))throw new IllegalArgumentException("topics must differ");
        var p=new TopicPartition(allowed,0);var q=new TopicPartition(denied,0);
        var plan=new PlanBuilder();plan.operation(new Checkpoint("limited-principal"));plan.operation(new Open("writer"));var exchange=plan.operation(new ScopedTopicExchange("writer",Map.of(allowed,"ok",denied,"denied"),60000,120000));plan.operation(new Close("writer"));
        var steps=List.<Step>of(new Step.StartWorkload(),new Step.AwaitWorkloadCheckpoint("limited-principal"),new Step.Mutate(new ClusterMutation.CloseBrokerConnections(new BrokerId(0))),new Step.ResumeWorkload("limited-principal"),new Step.AwaitWorkload(),log("allowed-log",p),log("denied-log",q));
        var assertions=List.<Assertion>of(new ScopedTopicOracle("writer",exchange.ref(),Map.of(allowed,0,denied,29)),new ExactLogOracle(WitnessRef.log("allowed-log"),p,0,1,List.of(new StateValue.LogRecord(0,null,"ok".getBytes(StandardCharsets.UTF_8)))),new ExactLogOracle(WitnessRef.log("denied-log"),q,0,0,List.of()));
        String desc="Under a genuine limited authenticated principal, one multi-topic Metadata request and one native ProduceSync batch yield per-topic authorization verdicts and exactly one allowed record, independently witnessed. Credentials and ACLs are supplied by the execution target; a product may rotate credentials at the checkpoint.";
        var scenario=new Scenario(ID,new ClusterSpecification(1,List.of(new TopicSpec(allowed,1),new TopicSpec(denied,1)),KafkaTarget.of(3,7)),Set.of(new CapabilityRequirement(CoreCapabilities.CLUSTER_AUTHORISATION)),steps,assertions,Duration.ofMinutes(4));
        return new Catalogue.Entry(ID,"1",desc,scenario,PARAMS,Map.of("topic",allowed,"denied",denied),allowed,"",List.of(desc),Optional.of(plan.build(allowed,List.of(Actor.producer("writer",1)),List.of("limited-principal"))));}
    private static Step.Witness log(String name,TopicPartition p){return new Step.Witness(name,StateRequest.unordered(new StateQuery.LogRead(p,8,ReadIsolation.READ_UNCOMMITTED)),Step.WitnessTiming.AFTER_WORKLOAD);}
}
