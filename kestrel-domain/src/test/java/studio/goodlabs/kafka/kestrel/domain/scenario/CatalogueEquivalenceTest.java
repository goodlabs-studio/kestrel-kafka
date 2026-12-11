// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Behavioural equivalence of a catalogue entry needs value equality of every step, assertion and workload plan it contains. */
class CatalogueEquivalenceTest {
    @Test void everyRegisteredRecipeRebindsToAnEqualDefinition() {
        var lacking = new ArrayList<String>();
        for (var entry : Catalogue.list()) {
            var again = Catalogue.instantiate(entry.id(), entry.revision(), entry.arguments());
            if (!entry.scenario().steps().equals(again.scenario().steps())) lacking.add(entry.id() + " steps");
            if (!entry.scenario().assertions().equals(again.scenario().assertions())) lacking.add(entry.id() + " assertions");
            if (!entry.definition().equals(again.definition())) lacking.add(entry.id() + " definition");
        }
        assertEquals(List.of(), lacking, "every component of a re-bound recipe must compare equal by value");
    }
}
