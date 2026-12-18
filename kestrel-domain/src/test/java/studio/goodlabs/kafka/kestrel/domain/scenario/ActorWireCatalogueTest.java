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

/** A missing exact-wire response receipt cannot establish a pass. */
class ActorWireCatalogueTest {
    @Test void aRunCompletedWithoutItsResponsesIsNeverAPassOnBackendEvidenceAlone() {
        var entry = Catalogue.instantiate("consumer.classic-wire-lifecycle", "5", Map.of());
        Catalogue.verify(entry);
        var oracle = entry.scenario().assertions().stream().filter(ActorWireOracle.class::isInstance).map(ActorWireOracle.class::cast).findFirst().orElseThrow();
        assertThrows(AssertionEvidenceException.class, () -> oracle.evaluate(new Evidence(List.of(), Map.of(), Optional.empty())));
    }
}
