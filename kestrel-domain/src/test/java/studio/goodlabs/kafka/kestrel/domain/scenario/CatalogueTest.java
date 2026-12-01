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
    @Test void topologyRecipesUseTwoBrokersAndQuiescentMutations() {
        var leader = Catalogue.instantiate(Catalogue.LEADER, "1", Map.of("topic", "orders", "prefix", "move-"));
        assertEquals(2, leader.scenario().cluster().brokers());
        assertEquals(java.util.List.of("ready", "baseline", "recovered"), Steps.workloadCheckpoints(leader.scenario().steps()));
        var moves = leader.scenario().steps().stream().filter(Step.Mutate.class::isInstance).map(Step.Mutate.class::cast).toList();
        assertEquals(2, moves.size());
        assertEquals(0, ((studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.MoveLeader) moves.get(0).mutation()).newLeader().value());
        assertEquals(1, ((studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.MoveLeader) moves.get(1).mutation()).newLeader().value());
        assertTrue(moves.stream().allMatch(m -> m.timing() == Step.MutationTiming.QUIESCENT));
        assertTrue(leader.scenario().steps().stream().anyMatch(s -> s instanceof Step.Inject i
                && i.rule().phase() == studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_APPLY
                && i.rule().action() instanceof studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.ReturnError e
                && e.error().value() == 6));
        var log = (ExactLogOracle) leader.scenario().assertions().get(3);
        assertArrayEquals("move-moved".getBytes(java.nio.charset.StandardCharsets.UTF_8), log.records().get(1).value());

        var old = Catalogue.instantiate(Catalogue.OFFSET, "1", Map.of());
        var moved = Catalogue.instantiate(Catalogue.OFFSET, "2", Map.of("group", "moving-group", "offset", "3"));
        assertEquals(1, old.scenario().cluster().brokers());
        assertEquals(2, moved.scenario().cluster().brokers());
        assertFalse(old.scenario().steps().stream().anyMatch(Step.Mutate.class::isInstance));
        var steps = moved.scenario().steps();
        int mutation = java.util.stream.IntStream.range(0, steps.size()).filter(i -> steps.get(i) instanceof Step.Mutate).findFirst().orElseThrow();
        assertEquals("moving-group", ((studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.MoveGroupCoordinator)
                ((Step.Mutate) steps.get(mutation)).mutation()).group());
        assertEquals("coordinator-before", ((Step.Witness) steps.get(mutation - 1)).name());
        assertEquals("coordinator-after", ((Step.Witness) steps.get(mutation + 1)).name());
        assertEquals("moved-commit", ((Step.Witness) steps.get(mutation + 2)).name());
        assertEquals("ambiguous", ((Step.ResumeWorkload) steps.get(mutation + 3)).name());
        var invariant = (studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariantOracle) moved.scenario().assertions().get(2);
        assertTrue(invariant.invariants().stream().anyMatch(i -> i instanceof studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariant.CommittedOffset c
                && c.witness().equals("moved-commit") && c.value() == 3));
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
