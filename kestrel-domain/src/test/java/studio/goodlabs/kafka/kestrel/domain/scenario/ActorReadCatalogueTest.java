// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionEvidenceException;
import studio.goodlabs.kafka.kestrel.domain.assertion.Evidence;
import static org.junit.jupiter.api.Assertions.*;

/** #455: every typed catalogue entry that declares a data read is registered only as a revision that judges the client's report of it. */
class ActorReadCatalogueTest {
    @Test void everyTypedEntryThatDeclaresADataReadJudgesIt() {
        int judged = 0;
        for (var entry : Catalogue.list()) {
            var plan = entry.actorWorkload();
            if (plan.isEmpty()) continue;
            long reads = plan.get().operations().stream().filter(a -> ActorReadAdmission.kind(a) != null).count();
            var carried = entry.scenario().assertions().stream().filter(ActorReadOracle.class::isInstance).map(ActorReadOracle.class::cast).toList();
            // the definition states what every read of its plan returns, once (the one mandatory-judgment contract checks the statements agree with the requests)
            assertEquals(reads == 0 ? 0 : 1, carried.size(), entry.id() + "@" + entry.revision());
            if (reads > 0) { assertEquals(reads, carried.get(0).reads().size(), entry.id() + "@" + entry.revision()); judged++; }
        }
        assertTrue(judged >= 40, "the catalogue declares many typed reads: " + judged);
    }

    @Test void theRevisionsThatDidNotJudgeTheirReadsAreRetired() {
        for (var id : List.of("produce.held-head-pipeline")) {
            assertFalse(Catalogue.contains(id, "1"), id);
            assertFalse(Catalogue.contains(id, "2"), id + ": the revision that judged the reads but not the sends is retired too");
            assertFalse(Catalogue.contains(id, "3"), id + ": the revision whose requests stated the records they expect is retired too (#525, S21)");
            assertFalse(Catalogue.contains(id, "4"), id + ": the revision whose admission judged the sends is retired too (#525, S21)");
            assertFalse(Catalogue.contains(id, "5"), id + ": the revision that stated its partition request window with a specialised oracle is retired too (#525, S19b)");
            assertFalse(Catalogue.contains(id, "6"), id + ": the revision that judged the drain of its queued sends with a bespoke answer is retired too (#525, S23)");
            assertTrue(Catalogue.contains(id, "7"), id);
            assertThrows(IllegalArgumentException.class, () -> Catalogue.instantiate(id, "1", Map.of()), id);
        }
        assertFalse(Catalogue.contains("produce.acknowledgment-modes", "2"));
        assertTrue(Catalogue.contains("produce.acknowledgment-modes", "6"));
        // an entry that also moves a transaction is one revision further on again (see ClientOperationCatalogueTest)
        for (var id : List.of("transaction.invalid-epoch-end", "transaction.classic-coordinator-move")) {
            for (var retired : List.of("1", "2", "3", "4", "5")) assertFalse(Catalogue.contains(id, retired), id + "@" + retired);
            assertTrue(Catalogue.contains(id, "6"), id);
        }
        // an entry that also declares an exact-wire request is one revision further on (see ActorWireCatalogueTest)
        assertFalse(Catalogue.contains("fetch.fenced-epoch-relay", "3"));
        // an entry with no data read follows its recipe revision by the revision that judges its sends (see ClientOperationCatalogueTest)
        assertTrue(Catalogue.contains("fetch.compaction-offset-gaps", "4"));
    }

    @Test void aRunCompletedWithoutItsReadsIsNeverAPassOnBackendEvidenceAlone() {
        var entry = Catalogue.instantiate("produce.held-head-pipeline", "7", Map.of());
        Catalogue.verify(entry);
        var oracle = entry.scenario().assertions().stream().filter(ActorReadOracle.class::isInstance).map(ActorReadOracle.class::cast).findFirst().orElseThrow();
        assertThrows(AssertionEvidenceException.class, () -> oracle.evaluate(new Evidence(List.of(), Map.of(), Optional.empty())));
        assertTrue(entry.instructions().stream().anyMatch(i -> i.startsWith("Reads are judged")));
    }

    @Test void theEnforcedRevisionKeepsTheRecipeOfTheRetiredOne() {
        var entry = Catalogue.instantiate("transaction.end-abort-response-loss", "5", Map.of());
        var plan = entry.actorWorkload().orElseThrow();
        var reads = entry.scenario().assertions().stream().filter(ActorReadOracle.class::isInstance).map(ActorReadOracle.class::cast).findFirst().orElseThrow().reads();
        assertTrue(reads.stream().anyMatch(r -> r.kind() == studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport.Kind.NO_COMMITTED_RECORDS));
        assertTrue(reads.stream().anyMatch(r -> r.kind() == studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport.Kind.READBACK));
    }
}
