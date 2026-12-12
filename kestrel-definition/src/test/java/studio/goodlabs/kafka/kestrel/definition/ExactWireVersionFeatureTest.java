// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.definition;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.ExactWireVersions;

/**
 * The feature that makes the target the judge of an exact-wire version (#525, S20) is derived for exactly the definitions that exchange one,
 * and the versions that make it so are no part of a definition's identity.
 */
class ExactWireVersionFeatureTest {
    @Test void aDefinitionThatExchangesAnExactWireVersionRequiresTheFeatureAndOneThatDoesNotDoesNot() {
        int with = 0, without = 0;
        for (var entry : Catalogue.list()) {
            var exchanges = entry.actorWorkload().map(plan -> !ExactWireVersions.of(plan).isEmpty()).orElse(false);
            assertEquals(exchanges, ScenarioFeatureRequirements.of(entry.definition()).contains(ScenarioFeatureRequirements.EXACT_WIRE_VERSIONS), entry.id());
            if (exchanges) with++; else without++;
        }
        assertTrue(with >= 30 && without >= 30, "the catalogue has both kinds of recipe: " + with + " and " + without);
        assertEquals("scenario.exact-wire-versions.v1", ScenarioFeatureRequirements.EXACT_WIRE_VERSIONS);
    }

    @Test void theVersionsAPlanExchangesAreNotPartOfItsIdentity() {
        for (var entry : Catalogue.list()) {
            var plan = entry.actorWorkload();
            if (plan.isEmpty() || ExactWireVersions.of(plan.get()).isEmpty()) continue;
            // the same definition, with the derived versions removed from its scenario, has the same digest: identity is what was authored
            var authoredOnly = new studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario(
                    entry.definition().scenario().withExactWire(java.util.List.of()), entry.definition().workload(), entry.definition().slots(), entry.definition().lineage());
            assertEquals(DefinitionDigest.of(authoredOnly), DefinitionDigest.of(entry.definition()), entry.id());
            assertFalse(entry.definition().scenario().compatibility().exactWire().isEmpty(), entry.id());
            return;
        }
        throw new AssertionError("no recipe exchanges a version");
    }
}
