// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import java.util.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.RequestApiAllowlistOracle;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
class TopicLifecycleTest {
    @Test void declaredFutureTopicIsNotAnInitialTopic() {
        var a=Actor.producer("writer",1);
        var actions=List.<Action>of(new OpenDiscovery("writer",false,OptionalInt.of(-1),90000,200,2000),new QueueProduce("writer",List.of(new ActorWorkload.Record(new Fixed(0),"x"))),new AwaitDiscovery("writer",true,30000),new AwaitAcks("writer",90000),new Close("writer"));
        var w=new PlanBuilder().operations(actions).build("future",List.of(a),List.of(),1);
        assertEquals(1,w.partitionCount(List.of()));
        assertDoesNotThrow(()->w.validateTopics(List.of()));
        assertThrows(IllegalArgumentException.class,()->w.validateTopics(List.of(new TopicSpec("future",1))));
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(actions).build("future",List.of(a)).validateTopics(List.of()));
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(List.of(new Open("writer"),new AwaitDiscovery("writer",false,1000),new Close("writer"))).build("future",List.of(a)));
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(List.of(new OpenDiscovery("writer",false,OptionalInt.of(-1),90000,200,2000),new AwaitDiscovery("writer",true,1000),new Close("writer"))).build("future",List.of(a)));
        assertThrows(IllegalArgumentException.class,()->new OpenDiscovery("writer",false,OptionalInt.of(-2),1000,200,2000));
    }
    @Test void unorderedPollRequiresDistinctValuesAndContiguousOffsetsOnOnePartition(){
        assertDoesNotThrow(()->new studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle.UnorderedValues(List.of(Expect.at(0,0,"b"),Expect.at(0,1,"a"))));
        assertThrows(IllegalArgumentException.class,()->new studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle.UnorderedValues(List.of(Expect.at(0,0,"b"),Expect.at(0,2,"a"))));
        assertThrows(IllegalArgumentException.class,()->new studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle.UnorderedValues(List.of(Expect.at(0,0,"a"),Expect.at(0,1,"a"))));
    }
    @Test void theMissingTopicQuietWindowAllowsClusterDiscoveryAndNothingElse(){
        var oracles=Catalogue.instantiate(TopicLifecycleCatalogue.MISSING,"2",Map.of()).definition().scenario().assertions().stream().filter(RequestApiAllowlistOracle.class::isInstance).map(RequestApiAllowlistOracle.class::cast).toList();
        assertEquals(1,oracles.size());
        // Metadata, ApiVersions and DescribeCluster: no data, group or resource-mutating API may appear in the window.
        assertEquals(List.of(3,18,60),oracles.get(0).allowed().stream().map(k->(int)k.value()).toList());
    }
}
