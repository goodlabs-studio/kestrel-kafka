// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;

import java.time.Duration;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** Exact non-transactional identity acquisition; no group or transaction routing key. */
final class WireIdentityCatalogue {
    static final String INIT="produce.non-transactional-init";
    static final List<String> IDS=List.of(INIT);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    static Catalogue.Entry instantiate(String id,Map<String,String> args) {
        String topic=Fragment.binding(List.of(TOPIC),args).apply("${topic}");
        var actors=List.of(Actor.producer("metadata",1),Actor.wire("wire"));
        var plan=new PlanBuilder();
        plan.operation(new Open("metadata"));plan.operation(new Metadata("metadata"));plan.operation(new Close("metadata"));plan.operation(new Open("wire"));
        plan.operation(new EstablishRouting("wire",topic+"-group",topic+"-txn",60000)).expecting(Expect.wireRouting(0,0));
        plan.operation(new Checkpoint("fixture"));plan.operation(new WireInitProducerId("wire",5,20000));plan.operation(new Close("wire"));
        var stated=new ArrayList<Assertion>();stated.add(new CountOracle(KafkaApiKey.of(22),CountOracle.Target.REQUESTS,Comparison.AT_LEAST,1,"fixture"));stated.addAll(plan.assertions(topic).wire().stream().toList());
        var description="After Metadata and real group/transaction routing setup, a Kafka 4.1 bootstrap connection sends InitProducerId v5 without transactional ID, topic or group; it receives a usable producer ID and the backend sees the request.";
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(4,1)),Set.of(),List.of(new Step.StartWorkload(),new Step.AwaitWorkloadCheckpoint("fixture"),new Step.Witness("fixture",new StateRequest(new StateQuery.PartitionOffsets(Set.of(new TopicPartition(topic,0))),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED),new Step.ResumeWorkload("fixture"),new Step.AwaitWorkload()),stated,Duration.ofMinutes(3));
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(plan.build(topic,actors)));
    }
}
