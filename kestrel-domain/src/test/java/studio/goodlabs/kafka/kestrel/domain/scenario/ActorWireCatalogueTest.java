// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionEvidenceException;
import studio.goodlabs.kafka.kestrel.domain.assertion.Evidence;
import static org.junit.jupiter.api.Assertions.*;

/** #455: every typed catalogue entry that declares an exact-wire request is registered only as a revision that judges the client's report of its response. */
class ActorWireCatalogueTest {
    @Test void everyTypedEntryThatDeclaresAnExactWireRequestJudgesItsResponse() {
        int judged = 0;
        for (var entry : Catalogue.list()) {
            var plan = entry.actorWorkload();
            if (plan.isEmpty()) continue;
            boolean declares = plan.get().operations().stream().anyMatch(a -> ActorWireAdmission.judgedKind(a) != null);
            var carried = entry.scenario().assertions().stream().filter(ActorWireOracle.class::isInstance).map(ActorWireOracle.class::cast).toList();
            assertEquals(declares, !carried.isEmpty(), entry.id() + "@" + entry.revision());
            // the definition states one expectation for each exact-wire request of its plan, and none for anything else
            if (declares) { OperationJudgment.require(plan.get(), entry.scenario().assertions()); judged++; }
        }
        assertTrue(judged >= 30, "the catalogue declares many exact-wire requests: " + judged);
    }

    @Test void theRevisionsThatDidNotJudgeTheirResponsesAreRetired() {
        // an entry that also judges its data reads is one revision further on than before
        for (var id : List.of("fetch.fenced-epoch-relay", "fetch.future-epoch-relay")) {
            assertFalse(Catalogue.contains(id, "1"), id);
            assertFalse(Catalogue.contains(id, "2"), id);
            assertFalse(Catalogue.contains(id, "3"), id + ": the revision that judged the reads and the responses but not the sends is retired too");
            assertFalse(Catalogue.contains(id, "4"), id + ": the revision whose request still held the expectation of its response is retired too (#525, S21)");
            assertFalse(Catalogue.contains(id, "5"), id + ": the revision whose reads' expectations were in its requests is retired too (#525, S21)");
            assertTrue(Catalogue.contains(id, "6"), id);
            assertThrows(IllegalArgumentException.class, () -> Catalogue.instantiate(id, "2", Map.of()), id);
        }
        // an entry with no data read follows its recipe revision by one
        for (var id : List.of("consumer.classic-wire-lifecycle", "produce.non-transactional-init")) {
            assertFalse(Catalogue.contains(id, "1"), id);
            // the lifecycle also sends records and states its group membership as a state invariant, so it is two revisions on; the init is not
            assertTrue(Catalogue.contains(id, id.equals("consumer.classic-wire-lifecycle") ? "5" : "2"), id);
        }
        // an entry with no exact-wire request keeps its revision, and one that only reads keeps the read revision
        assertTrue(Catalogue.contains("fetch.compaction-offset-gaps", "4"));
        assertTrue(Catalogue.contains("produce.held-head-pipeline", "5"));
        assertFalse(Catalogue.contains("produce.held-head-pipeline", "2"));
    }

    @Test void aRunCompletedWithoutItsResponsesIsNeverAPassOnBackendEvidenceAlone() {
        var entry = Catalogue.instantiate("consumer.classic-wire-lifecycle", "5", Map.of());
        Catalogue.verify(entry);
        var oracle = entry.scenario().assertions().stream().filter(ActorWireOracle.class::isInstance).map(ActorWireOracle.class::cast).findFirst().orElseThrow();
        assertThrows(AssertionEvidenceException.class, () -> oracle.evaluate(new Evidence(List.of(), Map.of(), Optional.empty())));
        assertTrue(entry.instructions().stream().anyMatch(i -> i.startsWith("Exact-wire responses are judged")));
    }

    @Test void theEnforcedRevisionKeepsTheRecipeOfTheRetiredOne() {
        var entry = Catalogue.instantiate("fetch.fenced-epoch-relay", "6", Map.of());
        var plan = entry.actorWorkload().orElseThrow();
        assertTrue(plan.operations().stream().anyMatch(a -> ActorReadAdmission.kind(a) != null), "the read obligation of the earlier revision stays");
        assertTrue(plan.operations().stream().anyMatch(ActorWireAdmission::supports));
        assertEquals(1, entry.scenario().assertions().stream().filter(studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle.class::isInstance).count());
    }

    /**
     * A coarse regression guard, not a proof of independent verification. The actions that remain completion ordinals (a native Produce,
     * SeedRecord, Begin/End/AbandonTransaction; also Metadata and WaitInterval) claim no response of their own. This test shows only that
     * a typed entry containing one of the first five has at least one assertion over evidence the harness took independently of the client
     * (the backend trace or a state witness). It does not show that each such action's own effect is independently verified; that is
     * scheduled to #526, not #455.
     */
    @Test void everyEntryWithAnOrdinalOnlyEffectHasAtLeastOneIndependentAssertion() {
        var offenders = new java.util.ArrayList<String>();
        for (var entry : Catalogue.list()) {
            var plan = entry.actorWorkload();
            if (plan.isEmpty()) continue;
            boolean effect = plan.get().operations().stream().anyMatch(a -> a instanceof ActorWorkload.Produce || a instanceof ActorWorkload.SeedRecord
                    || a instanceof ActorWorkload.BeginTransaction || a instanceof ActorWorkload.EndTransaction || a instanceof ActorWorkload.AbandonTransaction);
            if (!effect) continue;
            boolean independent = entry.scenario().assertions().stream().anyMatch(a -> a instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolAssertion
                    || a instanceof studio.goodlabs.kafka.kestrel.domain.assertion.EvidenceAssertion e && (!e.requiresWorkload() || !e.witnesses().isEmpty()));
            if (!independent) offenders.add(entry.id() + "@" + entry.revision());
        }
        assertEquals(List.of(), offenders);
    }
}
