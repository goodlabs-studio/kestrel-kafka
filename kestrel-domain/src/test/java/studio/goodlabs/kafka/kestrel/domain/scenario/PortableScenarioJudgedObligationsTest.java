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
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.Evidence;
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
                .filter(a -> !(a instanceof ActorReadOracle) && !(a instanceof ActorWireOracle) && !(a instanceof ClientOperationOracle)).findFirst()
                .orElse(new studio.goodlabs.kafka.kestrel.domain.assertion.RequestObservedAssertion(Optional.empty(), 1));
    }

    @Test void aDefinitionThatDeclaresReadsButOmitsTheirOracleIsRefused() {
        int checked = 0;
        for (var entry : Catalogue.list()) {
            var plan = entry.actorWorkload();
            if (plan.isEmpty() || plan.get().operations().stream().noneMatch(a -> ActorReadAdmission.kind(a) != null)) continue;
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
            if (plan.isEmpty() || plan.get().operations().stream().noneMatch(ActorWireAdmission::supports)) continue;
            var stripped = without(entry.scenario(), ActorWireOracle.class, other(entry));
            var e = assertThrows(IllegalArgumentException.class, () -> new PortableScenario(stripped, new WorkloadContract.ActorPlan(plan.get())), entry.id());
            assertTrue(e.getMessage().contains("wire"), e.getMessage());
            checked++;
        }
        assertTrue(checked >= 30, "the catalogue declares many exact-wire responses: " + checked);
    }

    @Test void aDefinitionThatStatesTheObligationsExplicitlyIsAcceptedAndKeepsItsIdentity() {
        var entry = Catalogue.instantiate("fetch.fenced-epoch-relay", "6", Map.of());
        var plan = entry.actorWorkload().orElseThrow();
        assertTrue(plan.operations().stream().anyMatch(a -> ActorReadAdmission.kind(a) != null) && plan.operations().stream().anyMatch(ActorWireAdmission::supports));
        var again = new PortableScenario(entry.scenario(), new WorkloadContract.ActorPlan(plan));
        assertEquals(entry.definition(), again);
    }

    @Test void anUnreportedObservationOfAnExplicitOracleIsInvalidNotPassed() {
        var entry = Catalogue.instantiate("fetch.fenced-epoch-relay", "6", Map.of());
        for (var a : entry.scenario().assertions()) {
            if (a instanceof ActorReadOracle || a instanceof ActorWireOracle)
                assertThrows(AssertionEvidenceException.class, () -> ((studio.goodlabs.kafka.kestrel.domain.assertion.EvidenceAssertion) a).evaluate(new Evidence(List.of(), Map.of(), Optional.empty())));
        }
    }

    private static Scenario with(Scenario s, List<Assertion> assertions) {
        return new Scenario(s.name(), s.cluster(), s.requirements(), s.steps(), assertions, s.deadline(), s.compatibility(), s.variants(), s.premises(), s.resolvedFrom());
    }

    @Test void aDefinitionThatDeclaresSendsButOmitsTheirOutcomeObligationIsRefused() {
        int checked = 0;
        for (var entry : Catalogue.list()) {
            var plan = entry.actorWorkload();
            if (plan.isEmpty() || ClientOperationAdmission.oracle(plan.get()).isEmpty()) continue;
            var stripped = without(entry.scenario(), ClientOperationOracle.class, other(entry));
            var e = assertThrows(IllegalArgumentException.class, () -> new PortableScenario(stripped, new WorkloadContract.ActorPlan(plan.get())), entry.id());
            assertTrue(e.getMessage().contains("client operation"), e.getMessage());
            checked++;
        }
        assertTrue(checked >= 30, "the catalogue declares many sends: " + checked);
    }

    @Test void anOutcomeObligationThatLeavesASendUnjudgedOrJudgesSomethingElseIsRefused() {
        var entry = Catalogue.instantiate("produce.leader-move-retry", "5", Map.of());
        var plan = entry.actorWorkload().orElseThrow();
        var full = ClientOperationAdmission.oracle(plan).orElseThrow();
        assertTrue(full.operations().size() >= 2, "the recipe sends more than once");
        var partial = new ClientOperationOracle(full.operations().subList(1, full.operations().size()));
        var kept = new ArrayList<Assertion>();
        for (var a : entry.scenario().assertions()) if (!(a instanceof ClientOperationOracle)) kept.add(a);
        kept.add(partial);
        var omitted = assertThrows(IllegalArgumentException.class, () -> new PortableScenario(with(entry.scenario(), kept), new WorkloadContract.ActorPlan(plan)));
        assertTrue(omitted.getMessage().contains("client operation"), omitted.getMessage());
        var nonSend = plan.actions().stream().filter(p -> !ClientOperationAdmission.supports(p.action())).findFirst().orElseThrow();
        var foreign = new ArrayList<>(full.operations());
        foreign.add(new ClientOperationOracle.Expected(new studio.goodlabs.kafka.kestrel.domain.identity.ActionRef(nonSend.id()), ClientOperationOracle.Outcome.ACKNOWLEDGED));
        var kept2 = new ArrayList<Assertion>();
        for (var a : entry.scenario().assertions()) if (!(a instanceof ClientOperationOracle)) kept2.add(a);
        kept2.add(new ClientOperationOracle(foreign));
        var judged = assertThrows(IllegalArgumentException.class, () -> new PortableScenario(with(entry.scenario(), kept2), new WorkloadContract.ActorPlan(plan)));
        assertTrue(judged.getMessage().contains("client operation"), judged.getMessage());
    }

    @Test void aDefinitionMayExpectASendToFailAndIsThenAnotherDefinition() {
        var entry = Catalogue.instantiate("produce.leader-move-retry", "5", Map.of());
        var plan = entry.actorWorkload().orElseThrow();
        var full = ClientOperationAdmission.oracle(plan).orElseThrow();
        var expectFailure = new ArrayList<ClientOperationOracle.Expected>(full.operations());
        expectFailure.set(0, new ClientOperationOracle.Expected(expectFailure.get(0).action(), ClientOperationOracle.Outcome.FAILED));
        var assertions = new ArrayList<Assertion>();
        for (var a : entry.scenario().assertions()) assertions.add(a instanceof ClientOperationOracle ? new ClientOperationOracle(expectFailure) : a);
        var authored = new PortableScenario(with(entry.scenario(), assertions), new WorkloadContract.ActorPlan(plan));
        assertNotEquals(entry.definition(), authored, "an expected failure is part of the definition's identity");
    }
}
