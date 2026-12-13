// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.*;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import static org.junit.jupiter.api.Assertions.*;

class GroupContinuationCatalogueTest {
    @Test void commitRecoveryUsesOneNativeCommitAndTwoScopedRefusals() {
        for (String id : List.of("consumer.commit-coordinator-loading", "consumer.commit-unavailable-isolation")) {
            var entry=Catalogue.instantiate(id,id.endsWith("isolation")?"2":"3",Map.of("topic","t","group","g"));
            var plan=entry.actorWorkload().orElseThrow();
            var commit=plan.operations().stream().filter(ActorWorkload.CommitConsumed.class::isInstance).map(ActorWorkload.CommitConsumed.class::cast).toList();
            assertEquals(1,commit.size());
            assertEquals("member",commit.get(0).actor());
            assertEquals(id.endsWith("isolation")?30000:40000,commit.get(0).timeoutMillis());
            var fault=entry.scenario().steps().stream().filter(Step.Inject.class::isInstance).map(Step.Inject.class::cast).findFirst().orElseThrow().rule();
            assertEquals(2,fault.selector().occurrence().times());
            assertEquals(Optional.of("g"),fault.selector().group());
            assertEquals(RequestPhase.BEFORE_APPLY,fault.phase());
            assertTrue(entry.scenario().assertions().stream().anyMatch(a->a instanceof PartitionResponseWindowOracle w && w.minimum()==2 && w.maximum()==2));
            assertTrue(entry.scenario().assertions().stream().anyMatch(a->a instanceof StateInvariantOracle));
            if(id.endsWith("isolation")) {
                assertEquals(2,plan.actors().stream().filter(a->a.role()==ActorWorkload.Role.CONSUMER).count());
                assertTrue(entry.scenario().assertions().stream().anyMatch(a->a instanceof GroupTrafficOracle g && g.group().equals("g-other") && g.expectations().stream().anyMatch(e->e.api()==10 && e.maximum()==0)));
            }
        }
    }
    @Test void membershipErrorsPrecedeAnActualCoordinatorMove() {
        var entry=Catalogue.instantiate("consumer.membership-errors-then-move","3",Map.of("topic","t","group","g"));
        var rules=entry.scenario().steps().stream().filter(Step.Inject.class::isInstance).map(Step.Inject.class::cast).map(Step.Inject::rule).toList();
        assertEquals(3,rules.size());
        assertEquals(27,((RuleAction.ReturnError)rules.get(0).action()).error().value());
        assertEquals(22,((RuleAction.ReturnError)rules.get(1).action()).error().value());
        assertInstanceOf(RuleAction.ApplyMutation.class,rules.get(2).action());
        assertTrue(entry.scenario().assertions().stream().anyMatch(a->a instanceof GroupTrafficOracle g && g.coordinatorChanged()));
    }
}
