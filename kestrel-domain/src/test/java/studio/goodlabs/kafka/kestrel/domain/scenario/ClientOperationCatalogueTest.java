// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionEvidenceException;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.Evidence;

/**
 * Every typed catalogue definition meets the operation-judgment contract, and missing client receipts cannot establish a pass.
 */
class ClientOperationCatalogueTest {
    @Test void everyTypedCatalogueDefinitionMeetsTheOperationJudgmentContract() {
        for (var entry : Catalogue.list()) {
            entry.actorWorkload().ifPresent(plan -> assertDoesNotThrow(
                    () -> OperationJudgment.require(plan, entry.scenario().assertions()), entry.id() + "@" + entry.revision()));
        }
    }

    @Test void aRunCompletedWithoutItsSendReceiptsIsNeverAPassOnBackendEvidenceAlone() {
        var entry = Catalogue.instantiate("produce.leader-move-retry", "5", Map.of());
        Catalogue.verify(entry);
        var oracle = entry.scenario().assertions().stream().filter(ClientOperationOracle.class::isInstance).map(ClientOperationOracle.class::cast).findFirst().orElseThrow();
        assertThrows(AssertionEvidenceException.class, () -> oracle.evaluate(new Evidence(List.of(), Map.of(), Optional.empty())));
    }
}
