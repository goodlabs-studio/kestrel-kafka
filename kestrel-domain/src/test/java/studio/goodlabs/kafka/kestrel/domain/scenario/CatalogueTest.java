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
            assertEquals(Steps.workloadCheckpoints(scenario.steps()), entry.actorWorkload().map(ActorWorkload::checkpoints).orElseGet(() -> entry.phases().stream()
                    .map(Catalogue.Phase::checkpoint).filter(s -> !s.isEmpty()).toList()));
            assertFalse(scenario.assertions().isEmpty());
        }
    }
    /** #455: every revision that declares a client readback judges it, and the revisions that could not are retired. */
    @Test void everyDeclaredReadbackIsAVerdictBearingObligationAndTheUnenforcedRevisionsAreRetired() {
        for (var entry : Catalogue.list()) {
            var declared = new java.util.ArrayList<Integer>();
            for (int i = 0; i < entry.phases().size(); i++) if (entry.phases().get(i).readback().isPresent()) declared.add(i);
            var oracles = entry.scenario().assertions().stream().filter(studio.goodlabs.kafka.kestrel.domain.assertion.ReadbackOracle.class::isInstance)
                    .map(studio.goodlabs.kafka.kestrel.domain.assertion.ReadbackOracle.class::cast).toList();
            if (declared.isEmpty()) { assertTrue(oracles.isEmpty(), entry.id() + "@" + entry.revision()); continue; }
            assertEquals(1, oracles.size(), entry.id() + "@" + entry.revision());
            assertEquals(declared, oracles.get(0).phases().stream().map(studio.goodlabs.kafka.kestrel.domain.assertion.ReadbackOracle.Expected::phase).toList());
            assertTrue(oracles.get(0).requiresWorkload());
        }
        for (var retired : java.util.List.of(new Catalogue.Reference(Catalogue.PRODUCE, "1"), new Catalogue.Reference(Catalogue.PRODUCE, "2"),
                new Catalogue.Reference(Catalogue.PRODUCE, "3"), new Catalogue.Reference(Catalogue.PRODUCE, "4"),
                new Catalogue.Reference(Catalogue.TRANSACTION, "1"), new Catalogue.Reference(Catalogue.TRANSACTION, "2"),
                new Catalogue.Reference(Catalogue.LEADER, "1"), new Catalogue.Reference(Catalogue.ROUNDTRIP, "1"),
                new Catalogue.Reference(Catalogue.APPLIED_TIMEOUT, "1"))) {
            assertFalse(Catalogue.contains(retired.id(), retired.revision()), retired.toString());
            assertThrows(IllegalArgumentException.class, () -> Catalogue.instantiate(retired.id(), retired.revision(), Map.of()), retired.toString());
        }
    }
    @Test void bindingChangesTheActualClusterWitnessAndWorkloadNotJustMetadata() {
        var recipe = Catalogue.instantiate(Catalogue.PRODUCE, "7", Map.of("topic", "orders", "prefix", "x-"));
        assertEquals("orders", recipe.scenario().cluster().topics().get(0).name());
        var exact = (ExactLogOracle) recipe.scenario().assertions().get(3);
        assertEquals("orders", exact.partition().topic());
        assertArrayEquals("x-ambiguous".getBytes(java.nio.charset.StandardCharsets.UTF_8), exact.records().get(1).value());
        assertEquals("x-ambiguous", recipe.phases().get(2).records().get(0).value());
        assertTrue(recipe.scenario().steps().stream().filter(Step.Witness.class::isInstance).map(Step.Witness.class::cast)
                .anyMatch(w -> w.request().query() instanceof StateQuery.LogRead q && q.partition().topic().equals("orders")));
    }
    @Test void topologyRecipesUseTwoBrokersAndQuiescentMutations() {
        var leader = Catalogue.instantiate(Catalogue.LEADER, "2", Map.of("topic", "orders", "prefix", "move-"));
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
    @Test void migrationRevisionChecksNullKeyUncommittedRecordsBeforeContinuation() {
        var recipe = Catalogue.instantiate(Catalogue.PRODUCE, "8", Map.of("topic", "orders", "prefix", "x-"));
        assertEquals(2, recipe.scenario().cluster().brokers());
        assertEquals(6, recipe.scenario().assertions().size());
        var steps = recipe.scenario().steps();
        int i = java.util.stream.IntStream.range(0, steps.size()).filter(n -> steps.get(n) instanceof Step.Witness w
                && w.name().equals("retry-records")).findFirst().orElseThrow();
        var retry = (Step.Witness) steps.get(i);
        assertEquals(Step.WitnessTiming.WHEN_REACHED, retry.timing());
        assertEquals("retried", ((Step.ResumeWorkload) steps.get(i+1)).name());
        assertEquals(studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED,
                ((StateQuery.LogRead) retry.request().query()).isolation());
        var checks = recipe.scenario().assertions().stream().filter(ExactLogOracle.class::isInstance).map(ExactLogOracle.class::cast).toList();
        assertEquals(2, checks.size());
        for (var check : checks) {
            assertEquals(check.witness().name().equals("retry-records") ? 2 : 3, check.expectedEnd());
            assertTrue(check.records().stream().allMatch(r -> r.key() == null));
        }
        for (int phaseIndex : java.util.List.of(2, 3)) {
            var phase = recipe.phases().get(phaseIndex);
            var readback = phase.readback().orElseThrow();
            assertEquals(studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED, readback.isolation());
            assertEquals(phaseIndex, readback.records().size());
            assertTrue(readback.records().stream().allMatch(r -> r.key() == null));
            assertNull(phase.records().get(0).key());
            assertEquals(phaseIndex-1, readback.records().get(phaseIndex-1).offset());
        }
    }
    @Test void readbackUsesDeclaredOffsetsAndIsolationRatherThanInferringKafkaVisibility() {
        var tx = Catalogue.instantiate(Catalogue.TRANSACTION, "4", Map.of());
        var check = tx.phases().get(2).readback().orElseThrow();
        assertEquals(studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_COMMITTED, check.isolation());
        assertEquals(2, check.records().size());
        assertTrue(check.records().stream().allMatch(r -> r.offset() == 0 && r.value().equals("committed")));
        var a = new Catalogue.ExpectedRecord(0, 0, null, "first");
        var b = new Catalogue.ExpectedRecord(0, 2, "", "after-marker");
        var isolation = studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED;
        assertEquals(java.util.List.of(a,b), new Catalogue.Readback(isolation, java.util.List.of(a,b)).records());
        assertThrows(IllegalArgumentException.class, () -> new Catalogue.Readback(isolation,java.util.List.of(a,a)));
        assertThrows(IllegalArgumentException.class, () -> new Catalogue.Readback(isolation,java.util.List.of(b,a)));
        assertThrows(IllegalArgumentException.class, () -> new Catalogue.Readback(isolation,java.util.List.of()));
    }
    @Test void invalidAndUnknownArgumentsAreRefusedAndOldRevisionsAreImmutable() {
        assertThrows(IllegalArgumentException.class, () -> Catalogue.instantiate(Catalogue.PRODUCE, "7", Map.of("topic", "bad topic")));
        assertThrows(IllegalArgumentException.class, () -> Catalogue.instantiate(Catalogue.PRODUCE, "7", Map.of("unknown", "x")));
        assertThrows(IllegalArgumentException.class, () -> Catalogue.instantiate(Catalogue.PRODUCE, "6", Map.of("topic", "orders")));
        assertThrows(IllegalArgumentException.class, () -> Catalogue.instantiate(Catalogue.OFFSET, "1", Map.of("offset", "0")));
        assertThrows(IllegalArgumentException.class, () -> Catalogue.instantiate(Catalogue.OFFSET, "1", Map.of("offset", "abc")));
        assertEquals("2", Catalogue.instantiate(Catalogue.OFFSET, "1", Map.of("offset", "02")).arguments().get("offset"));
    }
    @Test void portableBaselinesPreserveDistinctFaultAndClientContracts() {
        var roundtrip = Catalogue.instantiate(Catalogue.ROUNDTRIP, "2", Map.of("topic", "roundtrip"));
        assertTrue(roundtrip.nonIdempotentProducer());
        assertTrue(roundtrip.phases().stream().anyMatch(p -> p.readback().map(Catalogue.Readback::useWorkloadClient).orElse(false)));
        assertThrows(IllegalArgumentException.class, () -> Catalogue.instantiate(Catalogue.METADATA_ISOLATION, "1", Map.of("topic", "same", "late", "same")));
        var leader = Catalogue.instantiate(Catalogue.TRIGGERED_LEADER, "1", Map.of());
        assertTrue(leader.scenario().steps().stream().anyMatch(s -> s instanceof Step.Inject i
                && i.rule().action() instanceof studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.ApplyMutation));
        var partial = Catalogue.instantiate(Catalogue.PARTIAL_COMMIT, "1", Map.of());
        assertEquals(2, partial.scenario().cluster().topics().get(0).partitions());
        assertEquals(8, partial.maxClientTarget().orElseThrow().release().minor());
        assertTrue(partial.phases().stream().anyMatch(p -> p.operation() == Catalogue.Operation.COMMIT_PARTITIONS && p.offsets().size() == 2));
        var timeout = Catalogue.instantiate(Catalogue.APPLIED_TIMEOUT, "2", Map.of());
        var retry = timeout.scenario().assertions().stream().filter(studio.goodlabs.kafka.kestrel.domain.assertion.RetryIdentityOracle.class::isInstance)
                .map(studio.goodlabs.kafka.kestrel.domain.assertion.RetryIdentityOracle.class::cast).findFirst().orElseThrow();
        assertEquals(7, retry.appliedErrorCode().orElseThrow());
    }
}
