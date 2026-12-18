// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;

/**
 * The group coordinator move recipe judges the record consumed during transaction recovery as a definition assertion,
 * so the wrong record fails the claim rather than producing an invalid receipt.
 */
class RecoveryJudgmentCatalogueTest {

    @Test
    void groupCoordinatorMoveRecoveryJudgesTheReprocessedInput() {
        var entry = Catalogue.instantiate("transaction.group-coordinator-move-atomicity", "9", java.util.Map.of());
        var plan = entry.actorWorkload().orElseThrow();
        var recover = plan.actions().stream().filter(a -> a.action() instanceof ActorWorkload.RecoverTransaction r && r.record().isEmpty()).findFirst().orElseThrow();
        var stated = entry.scenario().assertions().stream().filter(ActionAnswerOracle.class::isInstance).map(ActionAnswerOracle.class::cast)
                .flatMap(o -> o.answers().stream()).filter(a -> a instanceof ActionAnswerOracle.ProcessedInput p
                        && p.action().equals(new studio.goodlabs.kafka.kestrel.domain.identity.ActionRef(recover.id()))).count();
        assertEquals(1, stated, "the definition states the record recovery must consume");
    }
}
