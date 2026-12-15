// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import java.util.*;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
import static org.junit.jupiter.api.Assertions.*;
class MultiTopicSubscriptionTest {
    @Test void explicitSubscriptionBindsEveryRecordToItsTopicAndPartition(){
        var reader=Actor.subscribedConsumer("reader");var open=new OpenSubscription("reader",List.of("a","b"),200,2000,500);
        var poll=new PollTopicRecords("reader",2,true,1000);
        var plan=new PlanBuilder().operations(List.of(open,poll,new Close("reader"))).build("a",List.of(reader));
        assertDoesNotThrow(()->plan.validateTopics(List.of(new TopicSpec("a",1),new TopicSpec("b",1))));
        assertThrows(IllegalArgumentException.class,()->plan.validateTopics(List.of(new TopicSpec("a",1))));
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(List.of(new Open("reader"),poll,new Close("reader"))).build("a",List.of(reader)));
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(List.of(open,new PollRecords("reader",1,1000),new Close("reader"))).build("a",List.of(reader)));
        assertThrows(IllegalArgumentException.class,()->new studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle.TopicDelivery(studio.goodlabs.kafka.kestrel.domain.identity.ActionRef.generated(2),List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle.TopicDelivered("a",0,0,"a0"),new studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle.TopicDelivered("a",0,0,"a1")),true),"offsets increase per topic partition");
        assertThrows(IllegalArgumentException.class,()->new PollTopicRecords("reader",0,true,1000));
    }
}
