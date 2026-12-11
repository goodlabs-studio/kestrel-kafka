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
import studio.goodlabs.kafka.kestrel.domain.kafka.ShareCoordinatorKey;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
final class ShareCoordinatorCatalogue {
    static final String ID="coordinator.share-partition-isolation";
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    static Catalogue.Entry instantiate(Map<String,String> args){String topic=Fragment.binding(List.of(TOPIC),args).apply("${topic}");var key=new ShareCoordinatorKey("group-"+topic,topic,0);var ask=SharePlacement.request(key,ConsistencyGuarantee.AT_LEAST_FRONTIER);
        var steps=List.<Step>of(new Step.PlaceGroupAwayFromShare(key),new Step.StartWorkload(),new Step.AwaitWorkloadCheckpoint("before"),new Step.Witness("before",ask,Step.WitnessTiming.WHEN_REACHED),new Step.ResumeWorkload("before"),new Step.AwaitWorkloadCheckpoint("after"),new Step.Witness("after",ask,Step.WitnessTiming.WHEN_REACHED),new Step.ResumeWorkload("after"),new Step.AwaitWorkload());
        var actions=List.<Action>of(new Open("probe"),new Checkpoint("before"),new ShareCoordinatorLookup("probe",key,20000),new Checkpoint("after"),new Close("probe"));
        var scenario=new Scenario(ID,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(4,1)),Set.of(),steps,List.of(new ShareCoordinatorOracle("probe",ActionRef.legacy(3),key,"before","after")),Duration.ofMinutes(3));String desc="Use an actual client-observed topic UUID in the v6 share key and an independent native placement witness. The subsequent v4 group lookup on the same connection resolves the distinct group coordinator; both advertised endpoints must be valid.";
        return new Catalogue.Entry(ID,"1",desc,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(),List.of(desc),false,Optional.empty(),Optional.of(PlanBuilder.legacy(topic,List.of(Actor.wire("probe")),actions)));}
}
