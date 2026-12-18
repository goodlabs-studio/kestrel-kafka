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

/** A missing client read receipt cannot establish a pass. */
class ActorReadCatalogueTest {
    @Test void aRunCompletedWithoutItsReadsIsNeverAPassOnBackendEvidenceAlone() {
        var entry = Catalogue.instantiate("produce.held-head-pipeline", "7", Map.of());
        Catalogue.verify(entry);
        var oracle = entry.scenario().assertions().stream().filter(ActorReadOracle.class::isInstance).map(ActorReadOracle.class::cast).findFirst().orElseThrow();
        assertThrows(AssertionEvidenceException.class, () -> oracle.evaluate(new Evidence(List.of(), Map.of(), Optional.empty())));
    }

    @Test void abortRecoveryJudgesBothAbsenceAndReadback() {
        var entry = Catalogue.instantiate("transaction.end-abort-response-loss", "5", Map.of());
        var reads = entry.scenario().assertions().stream().filter(ActorReadOracle.class::isInstance).map(ActorReadOracle.class::cast).findFirst().orElseThrow().reads();
        assertTrue(reads.stream().anyMatch(r -> r.kind() == studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport.Kind.NO_COMMITTED_RECORDS));
        assertTrue(reads.stream().anyMatch(r -> r.kind() == studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport.Kind.READBACK));
    }
}
