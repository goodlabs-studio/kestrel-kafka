// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionEvidenceException;
import studio.goodlabs.kafka.kestrel.domain.assertion.Evidence;
import studio.goodlabs.kafka.kestrel.domain.assertion.PartitionedOffsetOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.PartitionedOffsetReport;
import studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult;

/**
 * A multi-partition offset request states the answers it expects, and that is a verdict-bearing obligation: a definition (any authored one, not only a
 * catalogue entry) that declares the request without the assertion that judges it, or with one that states other answers, is refused, and a run whose
 * workload reports no receipt for it, or another one, is never a pass.
 */
class PartitionedOffsetJudgmentTest {
    private static Catalogue.Entry partial() { return Catalogue.instantiate(Catalogue.PARTIAL_COMMIT, "4", Map.of()); }

    private static PortableScenario with(Catalogue.Entry entry, java.util.function.UnaryOperator<List<studio.goodlabs.kafka.kestrel.domain.assertion.Assertion>> change) {
        var s = entry.scenario();
        var scenario = new Scenario(s.name(), s.cluster(), s.requirements(), s.steps(), change.apply(new ArrayList<>(s.assertions())), s.deadline(), s.compatibility(),
                s.variants(), s.premises(), s.resolvedFrom());
        return new PortableScenario(scenario, entry.definition().workload());
    }

    @Test void theRecipeAsRegisteredIsValid() {
        assertDoesNotThrow(() -> with(partial(), a -> a));
    }

    @Test void aDefinitionThatDeclaresTheRequestWithoutItsAssertionIsRefused() {
        var e = assertThrows(IllegalArgumentException.class, () -> with(partial(), a -> { a.removeIf(PartitionedOffsetOracle.class::isInstance); return a; }));
        assertTrue(e.getMessage().contains("partitioned offset request"), e.getMessage());
        // one of two judged is still a refusal
        assertThrows(IllegalArgumentException.class, () -> with(partial(), a -> { a.remove(a.stream().filter(PartitionedOffsetOracle.class::isInstance).findFirst().orElseThrow()); return a; }));
    }

    @Test void anAssertionThatStatesOtherAnswersThanTheRequestDeclaresIsRefused() {
        var e = assertThrows(IllegalArgumentException.class, () -> with(partial(), a -> {
            var first = (PartitionedOffsetOracle) a.stream().filter(PartitionedOffsetOracle.class::isInstance).findFirst().orElseThrow();
            a.set(a.indexOf(first), new PartitionedOffsetOracle(first.actor(), first.action(), List.of(new PartitionOffsetResult(0, 999, 0, false), new PartitionOffsetResult(1, 101, -1, false))));
            return a;
        }));
        assertTrue(e.getMessage().contains("other partitions or offsets"), e.getMessage());
    }

    @Test void anAssertionThatNamesNoPartitionedOffsetRequestIsRefused() {
        assertThrows(IllegalArgumentException.class, () -> with(partial(), a -> {
            var first = (PartitionedOffsetOracle) a.stream().filter(PartitionedOffsetOracle.class::isInstance).findFirst().orElseThrow();
            a.add(new PartitionedOffsetOracle(first.actor(), studio.goodlabs.kafka.kestrel.domain.identity.ActionRef.of("open-committer-1"), first.expected()));
            return a;
        }));
    }

    @Test void aRunThatReportsNoReceiptOrAnotherOneIsNeverAPass() {
        var oracle = partial().scenario().assertions().stream().filter(PartitionedOffsetOracle.class::isInstance).map(PartitionedOffsetOracle.class::cast).findFirst().orElseThrow();
        var id = oracle.action().id();
        var other = studio.goodlabs.kafka.kestrel.domain.identity.ActionId.named("another-action");
        // missing observation: the evidence is missing, not matching
        var none = new Evidence(List.of(), Map.of(), Optional.of(new PartitionedOffsetReport(List.of(new PartitionedOffsetReport.Receipt(oracle.actor(), other, "t", oracle.expected())))));
        assertThrows(AssertionEvidenceException.class, () -> oracle.evaluate(none));
        assertThrows(AssertionEvidenceException.class, () -> oracle.evaluate(new Evidence(List.of(), Map.of(), Optional.empty())));
        // a differing observation fails; the declared one passes
        var differing = new Evidence(List.of(), Map.of(), Optional.of(new PartitionedOffsetReport(List.of(new PartitionedOffsetReport.Receipt(oracle.actor(), id, "t",
                List.of(new PartitionOffsetResult(0, 100, 0, false), new PartitionOffsetResult(1, 101, 0, false)))))));
        assertFalse(oracle.evaluate(differing).passed());
        var matching = new Evidence(List.of(), Map.of(), Optional.of(new PartitionedOffsetReport(List.of(new PartitionedOffsetReport.Receipt(oracle.actor(), id, "t", oracle.expected())))));
        assertTrue(oracle.evaluate(matching).passed());
    }
}
