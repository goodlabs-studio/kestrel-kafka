// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.scenario;

import org.junit.jupiter.api.Test;
import java.util.Map;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import static org.junit.jupiter.api.Assertions.*;

class ProducerRoutingContinuationCatalogueTest {
    @Test void sequenceRecoveryRetainsProductCheckpointsAndBoundedKafkaEvidence() {
        var entry=Catalogue.instantiate("produce.sequence-error-route-stability","3",Map.of());
        var plan=entry.actorWorkload().orElseThrow();
        assertEquals(java.util.List.of("routing-before","routing-after"),plan.interventionCheckpoints());
        assertTrue(entry.scenario().assertions().stream().anyMatch(a->a instanceof PartitionTrafficOracle p && p.minimum()==2 && p.maximum()==6 && p.broker().orElse(-1)==0 && p.requiredCodes().containsAll(java.util.Set.of(0,45))));
        assertTrue(entry.scenario().assertions().stream().anyMatch(a->a instanceof CountOracle c && c.api().value()==10 && c.expected()==0 && !c.throughWitness().isEmpty()));
        assertTrue(entry.scenario().assertions().stream().anyMatch(a->a instanceof LogValuesOracle));
        assertEquals(1,plan.actors().stream().filter(a->a.role()==ActorWorkload.Role.IDEMPOTENT_PRODUCER).count());
    }
    @Test void absentLeaderPatchIsRelativeAndFiniteAndWithdrawnBeforeNativeProduce() {
        var entry=Catalogue.instantiate("metadata.absent-leader-recovery","3",Map.of());
        var steps=entry.scenario().steps();
        var inject=steps.stream().filter(Step.Inject.class::isInstance).map(Step.Inject.class::cast).findFirst().orElseThrow();
        assertEquals(4,inject.rule().selector().occurrence().times());
        var patch=(RuleAction.PatchResponse)inject.rule().action();
        assertTrue(patch.patches().stream().anyMatch(p->p instanceof ResponsePatch.AdvanceLeaderEpoch e && e.delta()==5));
        assertTrue(steps.stream().anyMatch(Step.DisarmFault.class::isInstance));
        assertThrows(IllegalArgumentException.class,()->new ResponsePatch.AdvanceLeaderEpoch("orders",0,0));
        assertThrows(IllegalArgumentException.class,()->new ResponsePatch.AdvanceLeaderEpoch("orders",0,-1));
    }
}
