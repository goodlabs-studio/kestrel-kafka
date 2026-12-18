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
        var finish=new ExternalFinish("x",1000);
        assertDoesNotThrow(()->new PlanBuilder().operations(List.of(open,send,finish)).build("t",List.of(a)));
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(List.of(open,finish)).build("t",List.of(a)));
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(List.of(open,send,new Close("x"))).build("t",List.of(a)));
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(List.of(open,send,finish,send)).build("t",List.of(a)));
        var reader=new ExternalOpen("x","native:1",ExternalRole.CONSUMER,2,1000);
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(List.of(reader,send,finish)).build("t",List.of(a)));
        assertDoesNotThrow(()->new PlanBuilder().operations(List.of(reader,new ExternalFinish("x",1000))).build("t",List.of(a)));
        // the values a consumer reads are the definition's statement, and its count is the one the open declared
        var two=new PlanBuilder().operations(List.of(reader,new ExternalFinish("x",1000))).build("t",List.of(a)).actions();
        var judged=new java.util.ArrayList<studio.goodlabs.kafka.kestrel.domain.assertion.Assertion>();
        assertThrows(IllegalArgumentException.class,()->OperationJudgment.require(two,List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle(List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle.ExternalValues(studio.goodlabs.kafka.kestrel.domain.identity.ActionRef.generated(2),List.of("a")))))),"a consumer opened to read two values is stated to read two");
        assertDoesNotThrow(()->OperationJudgment.require(two,List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle(List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle.ExternalValues(studio.goodlabs.kafka.kestrel.domain.identity.ActionRef.generated(2),List.of("a","b")))))));
        var writer=new PlanBuilder().operations(List.of(open,send,finish)).build("t",List.of(a)).actions();
        assertThrows(IllegalArgumentException.class,()->OperationJudgment.require(writer,List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle(List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle.ExternalValues(studio.goodlabs.kafka.kestrel.domain.identity.ActionRef.generated(3),List.of("a")))))),"a producer reads nothing");
    }
    @Test void allAlternateClientsRetainTheirDeclaredRuntimeAndRollPlan(){
        for(var id:ExternalNativeCatalogue.IDS){var e=Catalogue.instantiate(id,"2",Map.of());var w=e.actorWorkload().orElseThrow();assertTrue(w.operations().stream().anyMatch(ExternalOpen.class::isInstance));assertTrue(w.operations().stream().anyMatch(ExternalFinish.class::isInstance));w.validateTopics(e.scenario().cluster().topics());}
    }
}
