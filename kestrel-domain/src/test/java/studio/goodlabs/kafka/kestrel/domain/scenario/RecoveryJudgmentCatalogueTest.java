// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Set;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;

/**
 * A recovery of a transaction that reprocesses the input is judged by the definition (#525, S21, owner review of the ninth tranche): the record it must
 * have consumed is stated in an action answer assertion, so the wrong record is a failed claim and no longer an admission rule that ended the run INVALID.
 */
class RecoveryJudgmentCatalogueTest {

    private static boolean reprocessesTheInput(Catalogue.Entry entry) {
        return entry.actorWorkload().map(w -> w.operations().stream().anyMatch(a -> a instanceof ActorWorkload.RecoverTransaction r && r.record().isEmpty())).orElse(false);
    }

    @Test
    void everyRegisteredDefinitionThatReprocessesTheInputStatesTheRecordItMustHaveConsumed() {
        Set<String> reprocessing = new TreeSet<>();
        for (var entry : Catalogue.list()) {
            if (!reprocessesTheInput(entry)) continue;
            reprocessing.add(entry.id());
            var plan = entry.actorWorkload().orElseThrow();
            var recover = plan.operations().stream().filter(a -> a instanceof ActorWorkload.RecoverTransaction r && r.record().isEmpty()).map(ActorWorkload.RecoverTransaction.class::cast).findFirst().orElseThrow();
            var stated = entry.scenario().assertions().stream().filter(ActionAnswerOracle.class::isInstance).map(ActionAnswerOracle.class::cast)
                    .flatMap(o -> o.answers().stream()).filter(a -> a instanceof ActionAnswerOracle.ProcessedInput p && p.action().equals(new studio.goodlabs.kafka.kestrel.domain.identity.ActionRef(plan.actions().stream().filter(x -> x.action().equals(recover)).findFirst().orElseThrow().id()))).count();
            assertEquals(1, stated, entry.id() + " states, in the definition and only there, the record its recovery must consume");
        }
        assertEquals(Set.of("transaction.group-coordinator-move-atomicity"), reprocessing);
    }

    @Test
    void theRevisionThatLeftTheComparisonToAdmissionIsRetired() {
        var id = "transaction.group-coordinator-move-atomicity";
        assertFalse(Catalogue.contains(id, "6"), "revision 6 compared the consumed record in admission");
        // revision 7 stated the judgment in the definition but its recovery request still carried the record it must have consumed; revision 8 states it once, in the definition
        assertFalse(Catalogue.contains(id, "7"), "revision 7 still carried the consumed record in the request");
        assertFalse(Catalogue.contains(id, "8"), "revision 8 left the comparison of its windows with the independent log witness to the engine");
        assertTrue(Catalogue.contains(id, "9"));
    }
}
