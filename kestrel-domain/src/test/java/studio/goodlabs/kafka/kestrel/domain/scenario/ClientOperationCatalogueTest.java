// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionEvidenceException;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.Evidence;

/**
 * The outcome of every send of a typed catalogue entry (Produce, SeedRecord) is judged from the client's receipt (#525, S13): the entry states
 * the obligation, one revision after the one that did not, and a run with no receipt is invalid rather than passed.
 */
class ClientOperationCatalogueTest {
    @Test void everyTypedEntryThatSendsRecordsJudgesTheirOutcomeAndRequiresEachSendToBeAcknowledged() {
        int judged = 0;
        for (var entry : Catalogue.list()) {
            var plan = entry.actorWorkload();
            if (plan.isEmpty()) continue;
            var derived = ClientOperationAdmission.oracle(plan.get());
            var carried = entry.scenario().assertions().stream().filter(ClientOperationOracle.class::isInstance).map(ClientOperationOracle.class::cast).toList();
            assertEquals(derived.stream().toList(), carried, entry.id() + "@" + entry.revision());
            if (derived.isPresent()) {
                judged++;
                assertTrue(derived.get().operations().stream().allMatch(e -> e.outcome() == ClientOperationOracle.Outcome.ACKNOWLEDGED), entry.id());
                assertEquals(ClientOperationAdmission.sends(plan.get()), entry.instructions().stream().anyMatch(i -> i.startsWith("Sends are judged")), entry.id() + "@" + entry.revision());
                assertEquals(ClientOperationAdmission.movesTransaction(plan.get()), entry.instructions().stream().anyMatch(i -> i.startsWith("Transactions are judged")), entry.id() + "@" + entry.revision());
            } else {
                assertTrue(entry.instructions().stream().noneMatch(i -> i.startsWith("Sends are judged")), entry.id() + "@" + entry.revision());
            }
        }
        assertTrue(judged >= 100, "the catalogue sends records in many entries: " + judged);
    }

    @Test void theRevisionsThatDidNotJudgeTheirSendsAreRetired() {
        // an entry with reads, wire responses and sends is three revisions on from its recipe
        assertFalse(Catalogue.contains("fetch.fenced-epoch-relay", "4"));
        assertTrue(Catalogue.contains("fetch.fenced-epoch-relay", "6"));
        // a recipe revision is retired and replaced under the lifecycle
        for (var retired : List.of(List.of("produce.after-apply-response-loss-retry", "9"), List.of("produce.leader-move-retry", "3"), List.of("produce.acknowledged-durability", "2"))) {
            assertFalse(Catalogue.contains(retired.get(0), retired.get(1)), retired.toString());
            assertThrows(IllegalArgumentException.class, () -> Catalogue.instantiate(retired.get(0), retired.get(1), Map.of()), retired.toString());
        }
        assertTrue(Catalogue.contains("produce.after-apply-response-loss-retry", "11"));
        // an entry that sends nothing keeps its revision
        assertTrue(Catalogue.contains("metadata.late-topic-isolation", "3"));
    }

    @Test void everyTypedEntryThatMovesATransactionJudgesEachBeginEndAndAbandonAndRequiresThemToComplete() {
        int judged = 0;
        for (var entry : Catalogue.list()) {
            var plan = entry.actorWorkload().orElseThrow();
            if (!ClientOperationAdmission.movesTransaction(plan)) continue;
            judged++;
            var oracle = entry.scenario().assertions().stream().filter(ClientOperationOracle.class::isInstance).map(ClientOperationOracle.class::cast).findFirst().orElseThrow();
            for (var planned : plan.actions()) {
                if (!(planned.action() instanceof ActorWorkload.BeginTransaction || planned.action() instanceof ActorWorkload.EndTransaction
                        || planned.action() instanceof ActorWorkload.AbandonTransaction)) continue;
                var expected = oracle.operations().stream().filter(e -> e.action().id().equals(planned.id())).findFirst().orElseThrow(
                        () -> new AssertionError(entry.id() + "@" + entry.revision() + " does not judge " + planned.id()));
                assertEquals(ClientOperationOracle.Outcome.ACKNOWLEDGED, expected.outcome(), entry.id());
            }
        }
        assertTrue(judged >= 30, "the catalogue moves transactions in many entries: " + judged);
    }

    @Test void theRevisionsThatLeftATransactionToTheIndependentEvidenceAloneAreRetired() {
        assertFalse(Catalogue.contains("transaction.commit-abort-record-visibility", "6"));
        assertTrue(Catalogue.contains("transaction.commit-abort-record-visibility", "8"));
        assertFalse(Catalogue.contains("transaction.init-response-loss", "2"), "the entry that sends nothing but moves a transaction");
        assertFalse(Catalogue.contains("transaction.init-response-loss", "4"), "the revision whose admission judged the awaited sends is retired too (#525, S21)");
        assertTrue(Catalogue.contains("transaction.init-response-loss", "6"));
    }

    @Test void aRunCompletedWithoutItsSendReceiptsIsNeverAPassOnBackendEvidenceAlone() {
        var entry = Catalogue.instantiate("produce.leader-move-retry", "5", Map.of());
        Catalogue.verify(entry);
        var oracle = entry.scenario().assertions().stream().filter(ClientOperationOracle.class::isInstance).map(ClientOperationOracle.class::cast).findFirst().orElseThrow();
        assertThrows(AssertionEvidenceException.class, () -> oracle.evaluate(new Evidence(List.of(), Map.of(), Optional.empty())));
    }
}
