// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.scenario;

import org.junit.jupiter.api.Test;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

class ActorWorkloadTest {
    private static final Actor WRITER=Actor.producer("writer",5);
    private static final Actor MEMBER=Actor.consumer("member","group",true);
    private static final QueueProduce QUEUE=new QueueProduce("writer",List.of(new ActorWorkload.Record(new Fixed(0),"v")));
    @Test void allCatalogueActorPlansValidateAgainstTheirScenario() {
        var entries=Catalogue.list().stream().filter(e->e.actorWorkload().isPresent()).toList();
        assertEquals(7,entries.size());
        for(var e:entries) {
            assertTrue(e.phases().isEmpty());
            e.actorWorkload().orElseThrow().validateAgainst(e.scenario().steps(),e.scenario().cluster().topics().get(0).partitions());
        }
    }
    @Test void transactionalActorLifecycleIsChecked() {
        var writer=Actor.transactionalProducer("writer","id");
        var record=new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(0),"v")));
        assertThrows(IllegalArgumentException.class,()->new ActorWorkload("t",List.of(writer),List.of(new Open("writer"),record,new Close("writer"))));
        assertThrows(IllegalArgumentException.class,()->new ActorWorkload("t",List.of(writer),List.of(new Open("writer"),new BeginTransaction("writer"),new Close("writer"))));
        assertThrows(IllegalArgumentException.class,()->new ActorWorkload("t",List.of(writer),List.of(new Open("writer"),new EndTransaction("writer",true,1000,0),new Close("writer"))));
        assertThrows(IllegalArgumentException.class,()->new ActorWorkload("t",List.of(writer),List.of(new Open("writer"),new BeginTransaction("writer"),new BeginTransaction("writer"),new Close("writer"))));
    }
    @Test void outstandingProducerCannotCloseOrBeForgotten() {
        assertThrows(IllegalArgumentException.class,()->new ActorWorkload("t",List.of(WRITER),List.of(new Open("writer"),QUEUE,new Close("writer"))));
        assertThrows(IllegalArgumentException.class,()->new ActorWorkload("t",List.of(WRITER),List.of(new Open("writer"),new AwaitAcks("writer",1000),new Close("writer"))));
    }
    @Test void actorKindsAndBoundPartitionsAreChecked() {
        assertThrows(IllegalArgumentException.class,()->new ActorWorkload("t",List.of(MEMBER),List.of(new Open("member"),new Metadata("member"),new Close("member"))));
        assertThrows(IllegalArgumentException.class,()->new ActorWorkload("t",List.of(WRITER),List.of(new Open("writer"),new Produce("writer",List.of(new ActorWorkload.Record(new Bound("missing"),"v"))),new Close("writer"))));
        assertThrows(IllegalArgumentException.class,()->new AwaitAssignment(List.of(new Assignment("member",1)),List.of(0,1),1000));
    }
    @Test void checkpointDoesNotTurnAnActiveConsumerIntoAQuiescentWorkload() {
        var plan=new ActorWorkload("t",List.of(MEMBER),List.of(new Open("member"),new Checkpoint("ready"),new Close("member")));
        var mutation=new Step.Mutate(new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.MoveLeader(new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition("t",0),new studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId(1)));
        assertThrows(IllegalArgumentException.class,()->plan.validateAgainst(List.of(new Step.StartWorkload(),new Step.AwaitWorkloadCheckpoint("ready"),mutation,new Step.ResumeWorkload("ready"),new Step.AwaitWorkload()),1));
    }
}
