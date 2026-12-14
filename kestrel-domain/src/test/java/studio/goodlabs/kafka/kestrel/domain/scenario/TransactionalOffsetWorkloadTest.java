// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import java.util.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.TransactionOperation.*;
class TransactionalOffsetWorkloadTest {
    @Test void stageRequiresTheActualInitializedAndJoinedActors(){
        var plan=Catalogue.instantiate("consumer.transactional-offset-stability","4",Map.of()).actorWorkload().orElseThrow();
        assertTrue(plan.operations().stream().anyMatch(StageTransactionalOffset.class::isInstance));
        var withoutInit=plan.operations().stream().filter(a->!(a instanceof TransactionExchange t && t.operation()==INIT)).toList();
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(withoutInit).build(plan.topic(),plan.actors()));
        var withoutJoin=plan.operations().stream().filter(a->!(a instanceof GroupExchange g && g.operation()==GroupOperation.JOIN)).toList();
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(withoutJoin).build(plan.topic(),plan.actors()));
        assertThrows(IllegalArgumentException.class,()->new StageTransactionalOffset("txn","txn",6,1000));
        // the shape of the answer a fetch must give is the statement of its definition
        assertThrows(IllegalArgumentException.class,()->new studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle.StableOffset(studio.goodlabs.kafka.kestrel.domain.identity.ActionRef.generated(1),88,OptionalLong.of(6)));
        assertThrows(IllegalArgumentException.class,()->new studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle.StableOffset(studio.goodlabs.kafka.kestrel.domain.identity.ActionRef.generated(1),0,OptionalLong.empty()));
        assertThrows(IllegalArgumentException.class,()->ActionAnswerAdmission.shape(studio.goodlabs.kafka.kestrel.domain.identity.ActionId.generated(1),new StableOffsetFetch("group",1000,true),new studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle.StableOffset(studio.goodlabs.kafka.kestrel.domain.identity.ActionRef.generated(1),88,OptionalLong.empty()),java.util.Map.of(),java.util.List.of()));
        assertThrows(IllegalArgumentException.class,()->new TransactionExchange("txn",PRODUCE,"a",Optional.empty(),0,1000,OptionalInt.of(1)));
        assertThrows(IllegalArgumentException.class,()->new TransactionExchange("txn",INIT,"",Optional.empty(),0,1000,OptionalInt.of(2)));
    }
}
