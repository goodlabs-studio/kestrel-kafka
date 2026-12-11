// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import static org.junit.jupiter.api.Assertions.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
import java.util.*;
import org.junit.jupiter.api.Test;
class ExternalNativeWorkloadTest {
    @Test void externalActorHasExplicitLifetimeAndExactConsumerOutput(){
        var a=Actor.external("x");
        var open=new ExternalOpen("x","native:1",ExternalRole.PRODUCER,0,1000);
        var send=new ExternalSend("x",List.of("a"),1000);
        var finish=new ExternalFinish("x",List.of(),1000);
        assertDoesNotThrow(()->PlanBuilder.legacy("t",List.of(a),List.of(open,send,finish)));
        assertThrows(IllegalArgumentException.class,()->PlanBuilder.legacy("t",List.of(a),List.of(open,finish)));
        assertThrows(IllegalArgumentException.class,()->PlanBuilder.legacy("t",List.of(a),List.of(open,send,new Close("x"))));
        assertThrows(IllegalArgumentException.class,()->PlanBuilder.legacy("t",List.of(a),List.of(open,send,finish,send)));
        var reader=new ExternalOpen("x","native:1",ExternalRole.CONSUMER,2,1000);
        assertThrows(IllegalArgumentException.class,()->PlanBuilder.legacy("t",List.of(a),List.of(reader,send,finish)));
        assertThrows(IllegalArgumentException.class,()->PlanBuilder.legacy("t",List.of(a),List.of(reader,new ExternalFinish("x",List.of("a"),1000))));
        assertDoesNotThrow(()->PlanBuilder.legacy("t",List.of(a),List.of(reader,new ExternalFinish("x",List.of("a","b"),1000))));
    }
    @Test void allAlternateClientsRetainTheirDeclaredRuntimeAndRollPlan(){
        for(var id:ExternalNativeCatalogue.IDS){var e=Catalogue.instantiate(id,"1",Map.of());var w=e.actorWorkload().orElseThrow();assertTrue(w.operations().stream().anyMatch(ExternalOpen.class::isInstance));assertTrue(w.operations().stream().anyMatch(ExternalFinish.class::isInstance));w.validateTopics(e.scenario().cluster().topics());}
    }
}
