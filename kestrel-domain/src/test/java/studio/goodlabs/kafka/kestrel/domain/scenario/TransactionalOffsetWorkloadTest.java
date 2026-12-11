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
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.WireOutcome.*;
class TransactionalOffsetWorkloadTest {
    @Test void stageRequiresTheActualInitializedAndJoinedActors(){
        var plan=Catalogue.instantiate("consumer.transactional-offset-stability","2",Map.of()).actorWorkload().orElseThrow();
        assertTrue(plan.operations().stream().anyMatch(StageTransactionalOffset.class::isInstance));
        var withoutInit=plan.operations().stream().filter(a->!(a instanceof TransactionExchange t && t.operation()==INIT)).toList();
        assertThrows(IllegalArgumentException.class,()->PlanBuilder.legacy(plan.topic(),plan.actors(),withoutInit));
        var withoutJoin=plan.operations().stream().filter(a->!(a instanceof GroupExchange g && g.operation()==GroupOperation.JOIN)).toList();
        assertThrows(IllegalArgumentException.class,()->PlanBuilder.legacy(plan.topic(),plan.actors(),withoutJoin));
        assertThrows(IllegalArgumentException.class,()->new StageTransactionalOffset("txn","txn",6,1000));
        assertThrows(IllegalArgumentException.class,()->new StableOffsetFetch("group",88,OptionalLong.of(6),1000,false));
        assertThrows(IllegalArgumentException.class,()->new StableOffsetFetch("group",88,OptionalLong.empty(),1000,true));
        assertThrows(IllegalArgumentException.class,()->new StableOffsetFetch("group",0,OptionalLong.empty(),1000,true));
        assertThrows(IllegalArgumentException.class,()->new TransactionExchange("txn",PRODUCE,EXACT,0,"a",Optional.empty(),0,false,1000,OptionalInt.of(1)));
        assertThrows(IllegalArgumentException.class,()->new TransactionExchange("txn",INIT,EXACT,0,"",Optional.empty(),0,false,1000,OptionalInt.of(2)));
    }
}
