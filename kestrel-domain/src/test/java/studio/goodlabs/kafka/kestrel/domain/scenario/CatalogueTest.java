// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.*;
import java.util.Map;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ExactLogOracle;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;

class CatalogueTest {
    @Test void everyRecipeIsAValidExternalScenarioWithMatchingCheckpoints() {
        for (var entry : Catalogue.list()) {
            var scenario = entry.scenario();
            assertTrue(Steps.problem(scenario.steps()).isEmpty(), entry.id());
            assertTrue(Steps.workloadProblem(scenario.steps(), true).isEmpty(), entry.id());
            assertEquals(Steps.workloadCheckpoints(scenario.steps()), entry.phases().stream()
                    .map(Catalogue.Phase::checkpoint).filter(s -> !s.isEmpty()).toList());
            assertFalse(scenario.assertions().isEmpty());
        }
    }
    @Test void bindingChangesTheActualClusterWitnessAndWorkloadNotJustMetadata() {
        var recipe = Catalogue.instantiate(Catalogue.PRODUCE, "3", Map.of("topic", "orders", "prefix", "x-"));
        assertEquals("orders", recipe.scenario().cluster().topics().get(0).name());
        var exact = (ExactLogOracle) recipe.scenario().assertions().get(3);
        assertEquals("orders", exact.partition().topic());
        assertArrayEquals("x-ambiguous".getBytes(java.nio.charset.StandardCharsets.UTF_8), exact.records().get(1).value());
        assertEquals("x-ambiguous", recipe.phases().get(2).records().get(0).value());
        assertTrue(recipe.scenario().steps().stream().filter(Step.Witness.class::isInstance).map(Step.Witness.class::cast)
                .anyMatch(w -> w.request().query() instanceof StateQuery.LogRead q && q.partition().topic().equals("orders")));
    }
    @Test void invalidAndUnknownArgumentsAreRefusedAndOldRevisionsAreImmutable() {
        assertThrows(IllegalArgumentException.class, () -> Catalogue.instantiate(Catalogue.PRODUCE, "3", Map.of("topic", "bad topic")));
        assertThrows(IllegalArgumentException.class, () -> Catalogue.instantiate(Catalogue.PRODUCE, "3", Map.of("unknown", "x")));
        assertThrows(IllegalArgumentException.class, () -> Catalogue.instantiate(Catalogue.PRODUCE, "2", Map.of("topic", "orders")));
        assertThrows(IllegalArgumentException.class, () -> Catalogue.instantiate(Catalogue.OFFSET, "1", Map.of("offset", "0")));
        assertThrows(IllegalArgumentException.class, () -> Catalogue.instantiate(Catalogue.OFFSET, "1", Map.of("offset", "abc")));
        assertEquals("2", Catalogue.instantiate(Catalogue.OFFSET, "1", Map.of("offset", "02")).arguments().get("offset"));
    }
}
