// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionEvidenceException;
import studio.goodlabs.kafka.kestrel.domain.assertion.Evidence;
import studio.goodlabs.kafka.kestrel.domain.assertion.ReadbackOracle;
import static org.junit.jupiter.api.Assertions.*;

/**
 * #455: the canonical portable-definition contract itself requires that every verdict-bearing observation a typed plan declares
 * (a data read, an exact-wire response, a legacy phase readback) is judged by its assertion. A definition that declares the
 * observation but omits the assertion is refused, so an authored definition cannot reach Passed without the observation.
 * The contract rejects rather than derives: the digest of a submitted definition then always names exactly the assertions that
 * judge the run, and a derived definition and an explicit one cannot differ in identity.
 */
class PortableScenarioJudgedObligationsTest {
    private static Scenario without(Scenario s, Class<? extends Assertion> kind, Assertion substitute) {
        var kept = new ArrayList<Assertion>();
        for (var a : s.assertions()) if (!kind.isInstance(a)) kept.add(a);
        if (kept.isEmpty()) kept.add(substitute);
        return new Scenario(s.name(), s.cluster(), s.requirements(), s.steps(), kept, s.deadline(), s.compatibility(), s.variants(), s.premises(), s.resolvedFrom());
    }

    /** An assertion that is not an actor oracle, so the stripped scenario still has something to judge. */
    private static Assertion other(Catalogue.Entry entry) {
        return entry.scenario().assertions().stream()
                .filter(a -> !(a instanceof ActorReadOracle) && !(a instanceof ActorWireOracle)).findFirst()
                .orElse(new ReadbackOracle(List.of(new ReadbackOracle.Expected(0, studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_COMMITTED,
                        List.of(new ReadbackOracle.ExpectedRecord(0, 0, null, "x"))))));
    }

    @Test void aDefinitionThatDeclaresReadsButOmitsTheirOracleIsRefused() {
        int checked = 0;
        for (var entry : Catalogue.list()) {
            var plan = entry.actorWorkload();
            if (plan.isEmpty() || ActorReadAdmission.oracle(plan.get()).isEmpty()) continue;
            var stripped = without(entry.scenario(), ActorReadOracle.class, other(entry));
            var e = assertThrows(IllegalArgumentException.class, () -> new PortableScenario(stripped, new WorkloadContract.ActorPlan(plan.get())), entry.id());
            assertTrue(e.getMessage().contains("read"), e.getMessage());
            checked++;
        }
        assertTrue(checked >= 30, "the catalogue declares many reads: " + checked);
    }

    @Test void aDefinitionThatDeclaresExactWireResponsesButOmitsTheirOracleIsRefused() {
        int checked = 0;
        for (var entry : Catalogue.list()) {
            var plan = entry.actorWorkload();
            if (plan.isEmpty() || ActorWireAdmission.oracle(plan.get()).isEmpty()) continue;
            var stripped = without(entry.scenario(), ActorWireOracle.class, other(entry));
            var e = assertThrows(IllegalArgumentException.class, () -> new PortableScenario(stripped, new WorkloadContract.ActorPlan(plan.get())), entry.id());
            assertTrue(e.getMessage().contains("wire"), e.getMessage());
            checked++;
        }
        assertTrue(checked >= 30, "the catalogue declares many exact-wire responses: " + checked);
    }

    @Test void aDefinitionThatStatesTheObligationsExplicitlyIsAcceptedAndKeepsItsIdentity() {
        var entry = Catalogue.instantiate("fetch.fenced-epoch-relay", "3", Map.of());
        var plan = entry.actorWorkload().orElseThrow();
        assertTrue(ActorReadAdmission.oracle(plan).isPresent() && ActorWireAdmission.oracle(plan).isPresent());
        var again = new PortableScenario(entry.scenario(), new WorkloadContract.ActorPlan(plan));
        assertEquals(entry.definition(), again);
    }

    @Test void anUnreportedObservationOfAnExplicitOracleIsInvalidNotPassed() {
        var entry = Catalogue.instantiate("fetch.fenced-epoch-relay", "3", Map.of());
        for (var a : entry.scenario().assertions()) {
            if (a instanceof ActorReadOracle || a instanceof ActorWireOracle)
                assertThrows(AssertionEvidenceException.class, () -> ((studio.goodlabs.kafka.kestrel.domain.assertion.EvidenceAssertion) a).evaluate(new Evidence(List.of(), Map.of(), Optional.empty())));
        }
    }

    @Test void aCatalogueEntryThatDeclaresPhaseReadbacksButCarriesNoReadbackOracleIsRefused() {
        int checked = 0;
        for (var entry : Catalogue.list()) {
            if (entry.phases().stream().noneMatch(p -> p.readback().isPresent())) continue;
            var stripped = without(entry.scenario(), ReadbackOracle.class, other(entry));
            assertThrows(IllegalArgumentException.class, () -> new Catalogue.Entry(entry.id(), entry.revision(), entry.description(), stripped,
                    entry.parameters(), entry.arguments(), entry.topic(), entry.group(), entry.phases(), entry.instructions(),
                    entry.nonIdempotentProducer(), entry.maxClientTarget(), Optional.empty()), entry.id());
            checked++;
        }
        assertTrue(checked > 0, "the catalogue declares phase readbacks");
    }
}
