// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.*;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ExactLogOracle;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;

class CatalogueTest {
    private static List<ActorWorkload.Action> actions(Catalogue.Entry entry) { return entry.actorWorkload().orElseThrow().operations(); }

    private static ExactLogOracle exactLog(Catalogue.Entry entry, String witness) {
        return entry.scenario().assertions().stream().filter(ExactLogOracle.class::isInstance).map(ExactLogOracle.class::cast)
                .filter(o -> o.witness().name().equals(witness)).findFirst().orElseThrow();
    }

    @Test void everyRecipeIsAValidExternalScenarioWithMatchingCheckpoints() {
        for (var entry : Catalogue.list()) {
            var scenario = entry.scenario();
            assertTrue(Steps.problem(scenario.steps()).isEmpty(), entry.id());
            assertTrue(Steps.workloadProblem(scenario.steps(), true).isEmpty(), entry.id());
            assertEquals(Steps.workloadCheckpoints(scenario.steps()), entry.actorWorkload().map(ActorWorkload::checkpoints).orElse(List.of()));
            assertFalse(scenario.assertions().isEmpty());
        }
    }

    /** #455: every plan that declares a client read states exactly one assertion that judges every one of its reads. */
    @Test void everyDeclaredReadIsAVerdictBearingObligation() {
        for (var entry : Catalogue.list()) {
            var plan = entry.actorWorkload().orElseThrow();
            var reads = plan.operations().stream().filter(a -> ActorReadAdmission.kind(a) != null).count();
            var oracles = entry.scenario().assertions().stream().filter(ActorReadOracle.class::isInstance).map(ActorReadOracle.class::cast).toList();
            if (reads == 0) { assertTrue(oracles.isEmpty(), entry.id() + "@" + entry.revision()); continue; }
            assertEquals(1, oracles.size(), entry.id() + "@" + entry.revision());
            assertEquals(reads, oracles.get(0).reads().size(), entry.id() + "@" + entry.revision());
            assertTrue(oracles.get(0).requiresWorkload());
        }
    }

    @Test void bindingChangesTheActualClusterWitnessAndWorkloadNotJustMetadata() {
        var recipe = Catalogue.instantiate(Catalogue.PRODUCE, "11", Map.of("topic", "orders", "prefix", "x-"));
        assertEquals("orders", recipe.scenario().cluster().topics().get(0).name());
        var exact = exactLog(recipe, "records");
        assertEquals("orders", exact.partition().topic());
        assertArrayEquals("x-ambiguous".getBytes(java.nio.charset.StandardCharsets.UTF_8), exact.records().get(1).value());
        assertEquals("x-ambiguous", actions(recipe).stream().filter(ActorWorkload.Produce.class::isInstance).map(a -> (ActorWorkload.Produce) a)
                .toList().get(1).records().get(0).value());
        assertTrue(recipe.scenario().steps().stream().filter(Step.Witness.class::isInstance).map(Step.Witness.class::cast)
                .anyMatch(w -> w.request().query() instanceof StateQuery.LogRead q && q.partition().topic().equals("orders")));
    }

    @Test void topologyRecipesUseTwoBrokersAndQuiescentMutations() {
        var leader = Catalogue.instantiate(Catalogue.LEADER, "5", Map.of("topic", "orders", "prefix", "move-"));
        assertEquals(2, leader.scenario().cluster().brokers());
        assertEquals(List.of("ready", "baseline", "recovered"), Steps.workloadCheckpoints(leader.scenario().steps()));
        var moves = leader.scenario().steps().stream().filter(Step.Mutate.class::isInstance).map(Step.Mutate.class::cast).toList();
        assertEquals(2, moves.size());
        assertEquals(0, ((studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.MoveLeader) moves.get(0).mutation()).newLeader().value());
        assertEquals(1, ((studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.MoveLeader) moves.get(1).mutation()).newLeader().value());
        assertTrue(moves.stream().allMatch(m -> m.timing() == Step.MutationTiming.QUIESCENT));
        assertTrue(leader.scenario().steps().stream().anyMatch(s -> s instanceof Step.Inject i
                && i.rule().phase() == studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_APPLY
                && i.rule().action() instanceof studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.ReturnError e
                && e.error().value() == 6));
        assertArrayEquals("move-moved".getBytes(java.nio.charset.StandardCharsets.UTF_8), exactLog(leader, "records").records().get(1).value());

        var old = Catalogue.instantiate(Catalogue.OFFSET, "9", Map.of());
        var moved = Catalogue.instantiate(Catalogue.OFFSET, "10", Map.of("group", "moving-group", "offset", "3"));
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

    @Test void theLostAcknowledgementChecksNullKeyUncommittedRecordsBeforeContinuation() {
        var recipe = Catalogue.instantiate(Catalogue.PRODUCE, "11", Map.of("topic", "orders", "prefix", "x-"));
        assertEquals(2, recipe.scenario().cluster().brokers());
        assertEquals(7, recipe.scenario().assertions().size()); // the send outcomes are judged beside the six that existed
        var steps = recipe.scenario().steps();
        int i = java.util.stream.IntStream.range(0, steps.size()).filter(n -> steps.get(n) instanceof Step.Witness w
                && w.name().equals("retry-records")).findFirst().orElseThrow();
        var retry = (Step.Witness) steps.get(i);
        assertEquals(Step.WitnessTiming.WHEN_REACHED, retry.timing());
        assertEquals("retried", ((Step.ResumeWorkload) steps.get(i + 1)).name());
        assertEquals(ReadIsolation.READ_UNCOMMITTED, ((StateQuery.LogRead) retry.request().query()).isolation());
        var checks = recipe.scenario().assertions().stream().filter(ExactLogOracle.class::isInstance).map(ExactLogOracle.class::cast).toList();
        assertEquals(2, checks.size());
        for (var check : checks) {
            assertEquals(check.witness().name().equals("retry-records") ? 2 : 3, check.expectedEnd());
            assertTrue(check.records().stream().allMatch(r -> r.key() == null));
        }
        // the readbacks ask for an extent; what they must return is the definition's read assertion
        var readbacks = recipe.scenario().assertions().stream().filter(ActorReadOracle.class::isInstance).map(ActorReadOracle.class::cast).findFirst().orElseThrow().reads().stream()
                .filter(ActorReadOracle.Prefix.class::isInstance).map(r -> (ActorReadOracle.Prefix) r).toList();
        assertEquals(2, readbacks.size());
        for (int n = 0; n < readbacks.size(); n++) {
            var readback = readbacks.get(n);
            var records = readback.topics().get(0).records();
            assertEquals(ReadIsolation.READ_UNCOMMITTED, readback.isolation());
            assertEquals(n + 2, records.size());
            assertTrue(records.stream().allMatch(r -> r.key() == null));
            assertEquals(n + 1, records.get(n + 1).offset());
        }
    }

    @Test void readbackUsesDeclaredOffsetsAndIsolationRatherThanInferringKafkaVisibility() {
        var tx = Catalogue.instantiate(Catalogue.TRANSACTION, "8", Map.of());
        var check = tx.scenario().assertions().stream().filter(ActorReadOracle.class::isInstance).map(ActorReadOracle.class::cast).findFirst().orElseThrow().reads().stream()
                .filter(ActorReadOracle.Prefix.class::isInstance).map(r -> (ActorReadOracle.Prefix) r).findFirst().orElseThrow();
        assertEquals(ReadIsolation.READ_COMMITTED, check.isolation());
        assertEquals(2, check.topics().get(0).records().size());
        assertTrue(check.topics().get(0).records().stream().allMatch(r -> r.offset() == 0 && r.value().equals("committed")));
        var a = new ActorReadOracle.ExpectedRecord(0, 0, null, "first");
        var b = new ActorReadOracle.ExpectedRecord(0, 2, "", "after-marker");
        assertEquals(List.of(a, b), new ActorReadOracle.TopicPrefix("orders", List.of(a, b)).records());
        assertThrows(IllegalArgumentException.class, () -> new ActorReadOracle.TopicPrefix("orders", List.of(a, a)));
        assertThrows(IllegalArgumentException.class, () -> new ActorReadOracle.TopicPrefix("orders", List.of(b, a)));
    }

    @Test void invalidAndUnknownArgumentsAreRefused() {
        assertThrows(IllegalArgumentException.class, () -> Catalogue.instantiate(Catalogue.PRODUCE, "11", Map.of("topic", "bad topic")));
        assertThrows(IllegalArgumentException.class, () -> Catalogue.instantiate(Catalogue.PRODUCE, "11", Map.of("unknown", "x")));
        assertThrows(IllegalArgumentException.class, () -> Catalogue.instantiate(Catalogue.OFFSET, "9", Map.of("offset", "0")));
        assertThrows(IllegalArgumentException.class, () -> Catalogue.instantiate(Catalogue.OFFSET, "9", Map.of("offset", "abc")));
        assertEquals("2", Catalogue.instantiate(Catalogue.OFFSET, "9", Map.of("offset", "02")).arguments().get("offset"));
    }

    @Test void portableBaselinesPreserveDistinctFaultAndClientContracts() {
        var roundtrip = Catalogue.instantiate(Catalogue.ROUNDTRIP, "5", Map.of("topic", "roundtrip"));
        assertTrue(roundtrip.actorWorkload().orElseThrow().actors().stream().anyMatch(a -> a.role() == ActorWorkload.Role.PRODUCER));
        assertTrue(actions(roundtrip).stream().anyMatch(ActorWorkload.Readback.class::isInstance));
        assertThrows(IllegalArgumentException.class, () -> Catalogue.instantiate(Catalogue.METADATA_ISOLATION, "2", Map.of("topic", "same", "late", "same")));
        var leader = Catalogue.instantiate(Catalogue.TRIGGERED_LEADER, "3", Map.of());
        assertTrue(leader.scenario().steps().stream().anyMatch(s -> s instanceof Step.Inject i
                && i.rule().action() instanceof studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.ApplyMutation));
        var partial = Catalogue.instantiate(Catalogue.PARTIAL_COMMIT, "4", Map.of());
        assertEquals(2, partial.scenario().cluster().topics().get(0).partitions());
        assertTrue(actions(partial).stream().anyMatch(a -> a instanceof ActorWorkload.PartitionedOffsetCommit c && c.offsets().size() == 2));
        var timeout = Catalogue.instantiate(Catalogue.APPLIED_TIMEOUT, "5", Map.of());
        var retry = timeout.scenario().assertions().stream().filter(studio.goodlabs.kafka.kestrel.domain.assertion.RetryIdentityOracle.class::isInstance)
                .map(studio.goodlabs.kafka.kestrel.domain.assertion.RetryIdentityOracle.class::cast).findFirst().orElseThrow();
        assertEquals(7, retry.appliedErrorCode().orElseThrow());
    }
}
