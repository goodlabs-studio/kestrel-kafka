// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import java.util.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
class TopicLifecycleTest {
    @Test void declaredFutureTopicIsNotAnInitialTopic() {
        var a=Actor.producer("writer",1);
        var actions=List.<Action>of(new OpenDiscovery("writer",false,OptionalInt.of(-1),90000,200,2000),new QueueProduce("writer",List.of(new ActorWorkload.Record(new Fixed(0),"x"))),new AwaitDiscovery("writer",true,30000),new AwaitAcks("writer",90000),new Close("writer"));
        var w=new ActorWorkload("future",List.of(a),actions,List.of(),1);
        assertEquals(1,w.partitionCount(List.of()));
        assertDoesNotThrow(()->w.validateTopics(List.of()));
        assertThrows(IllegalArgumentException.class,()->w.validateTopics(List.of(new TopicSpec("future",1))));
        assertThrows(IllegalArgumentException.class,()->new ActorWorkload("future",List.of(a),actions).validateTopics(List.of()));
        assertThrows(IllegalArgumentException.class,()->new ActorWorkload("future",List.of(a),List.of(new Open("writer"),new AwaitDiscovery("writer",false,1000),new Close("writer"))));
        assertThrows(IllegalArgumentException.class,()->new ActorWorkload("future",List.of(a),List.of(new OpenDiscovery("writer",false,OptionalInt.of(-1),90000,200,2000),new AwaitDiscovery("writer",true,1000),new Close("writer"))));
        assertThrows(IllegalArgumentException.class,()->new OpenDiscovery("writer",false,OptionalInt.of(-2),1000,200,2000));
    }
    @Test void unorderedPollRequiresDistinctValuesAndContiguousOffsetsOnOnePartition(){
        assertDoesNotThrow(()->new PollRecords("reader",List.of(new OffsetValue(0,0,"b"),new OffsetValue(0,1,"a")),0,1000,false,true));
        assertThrows(IllegalArgumentException.class,()->new PollRecords("reader",List.of(new OffsetValue(0,0,"b"),new OffsetValue(0,2,"a")),0,1000,false,true));
        assertThrows(IllegalArgumentException.class,()->new PollRecords("reader",List.of(new OffsetValue(0,0,"a"),new OffsetValue(0,1,"a")),0,1000,false,true));
    }
}
