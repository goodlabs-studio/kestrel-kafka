// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.in.StepProgress;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.Comparison;
import studio.goodlabs.kafka.kestrel.domain.assertion.CountOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.GroupRecoveryOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariant;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariantOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.TransactionVisibilityOracle;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.outcome.EvidenceExport;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioResult;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * The oracles of D7 (state invariants D7-13, group recovery D7-15, counts D7-10) and the evidence export (D7-18) through
 * the step engine: witnesses taken while the session is open, judged only on the complete trace, and the result carrying a
 * summary of the evidence it rests on.
 */
class EvidenceRunnerTest {

    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7));
    private static final TopicPartition T = new TopicPartition("t", 0);

    private static final Set<CapabilityId> WITH_STATE;

    static {
        Set<CapabilityId> all = new HashSet<>(ScriptedCluster.EVERYTHING);
        all.add(CoreCapabilities.STATE_INSPECTION);
        all.add(new StateQuery.PartitionOffsets(Set.of(T)).capability());
        all.add(new StateQuery.GroupState("g").capability());
        all.add(ConsistencyGuarantee.AT_LEAST_FRONTIER.capability());
        all.add(TransactionVisibilityOracle.LAST_STABLE_OFFSET_FIELD);
        all.add(studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities.RESPONSE_WRITTEN);
        WITH_STATE = Set.copyOf(all);
    }

    private final ScriptedCluster cluster = new ScriptedCluster(WITH_STATE);

    private static Step witness(String name, StateQuery query, ConsistencyGuarantee minimum) {
        return new Step.Witness(name, new StateRequest(query, minimum), Step.WitnessTiming.WHEN_REACHED);
    }

    private ScenarioResult run(List<Step> steps, Assertion... assertions) {
        return new ScenarioExecutionService(cluster, StepScenarioRunner.withoutWorkload())
                .run(new Scenario("evidence", SPEC, Set.of(), steps, List.of(assertions), Duration.ofSeconds(20)), StepProgress.create());
    }

    private static StateSnapshot offsets(long end, OptionalLong frontier) {
        return new StateSnapshot(new StateQuery.PartitionOffsets(Set.of(T)),
                new StateAnswer.Present(new StateValue.PartitionOffsetsValue(Map.of(T, new StateValue.PartitionOffset(0, end, OptionalLong.empty())))),
                frontier, frontier.isPresent() ? ConsistencyGuarantee.AT_LEAST_FRONTIER : ConsistencyGuarantee.UNORDERED, "scripted cluster");
    }

    // --- D7-13 through the engine ---

    @Test
    void aStateInvariantIsJudgedOnWitnessesTakenInTheRunAndAnOrderedTransitionPasses() {
        AtomicInteger reads = new AtomicInteger();
        cluster.stateScript = request -> offsets(reads.incrementAndGet() * 5L, OptionalLong.of(reads.get() * 10L));
        StateQuery.PartitionOffsets query = new StateQuery.PartitionOffsets(Set.of(T));

        ScenarioResult result = run(
                List.of(witness("before", query, ConsistencyGuarantee.AT_LEAST_FRONTIER), witness("after", query, ConsistencyGuarantee.AT_LEAST_FRONTIER)),
                new StateInvariantOracle("the log only grows", List.of(
                        new StateInvariant.OffsetsNeverRegressed("before", "after", T),
                        new StateInvariant.EndOffset("after", T, Comparison.EXACTLY, 10))));

        assertThat(result.outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
    }

    @Test
    void aRegressionBetweenTwoOrderedWitnessesIsAFailureAndAWitnessWithoutAFrontierMakesTheRunInvalid() {
        AtomicInteger reads = new AtomicInteger();
        cluster.stateScript = request -> offsets(100L - reads.incrementAndGet() * 40L, OptionalLong.of(reads.get() * 10L));
        StateQuery.PartitionOffsets query = new StateQuery.PartitionOffsets(Set.of(T));
        List<Step> steps = List.of(witness("before", query, ConsistencyGuarantee.AT_LEAST_FRONTIER), witness("after", query, ConsistencyGuarantee.AT_LEAST_FRONTIER));
        Assertion regression = new StateInvariantOracle("the log only grows", List.of(new StateInvariant.OffsetsNeverRegressed("before", "after", T)));

        assertThat(run(steps, regression).outcome()).isInstanceOfSatisfying(ScenarioOutcome.Failed.class,
                failed -> assertThat(failed.assertions().get(0).detail()).contains("high watermark").contains("60").contains("20"));

        // A backend that gives no ordering cannot be asked for one: the assertion needs at-least-frontier, so a witness the
        // backend answered unordered is refused before the assertion is evaluated.
        cluster.stateScript = request -> offsets(5, OptionalLong.empty());
        ScenarioResult unordered = run(
                List.of(witness("before", query, ConsistencyGuarantee.UNORDERED), witness("after", query, ConsistencyGuarantee.UNORDERED)), regression);
        assertThat(unordered.outcome()).isInstanceOfSatisfying(ScenarioOutcome.Invalid.class,
                invalid -> assertThat(invalid.detail()).contains("ordering").contains("frontier"));
    }

    // --- D7-15 through the engine ---

    private static StateSnapshot group(long epoch, String state, OptionalLong frontier) {
        Map<String, Set<Integer>> assignment = Map.of("t", Set.of(0));
        return new StateSnapshot(new StateQuery.GroupState("g"),
                new StateAnswer.Present(new StateValue.GroupStateValue("g", true, state, epoch,
                        List.of(new StateValue.GroupMemberState("m1", Optional.empty(), assignment)))),
                frontier, ConsistencyGuarantee.AT_LEAST_FRONTIER, "scripted cluster");
    }

    @Test
    void aGroupThatRebalancedAndSettledStableWithEveryPartitionAssignedHasRecovered() {
        AtomicInteger reads = new AtomicInteger();
        cluster.stateScript = request -> reads.incrementAndGet() == 1 ? group(3, "Stable", OptionalLong.of(2)) : group(4, "Stable", OptionalLong.of(9));
        StateQuery.GroupState query = new StateQuery.GroupState("g");

        ScenarioResult result = run(
                List.of(witness("before", query, ConsistencyGuarantee.AT_LEAST_FRONTIER), witness("after", query, ConsistencyGuarantee.AT_LEAST_FRONTIER)),
                new GroupRecoveryOracle("after", Optional.of("before"), Set.of(T), 1));

        assertThat(result.outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
    }

    @Test
    void aGroupThatNeverRebalancedHasNotRecoveredAndIsAFailureNeverAPass() {
        cluster.stateScript = request -> group(3, "Stable", OptionalLong.of(request.minimum() == ConsistencyGuarantee.UNORDERED ? 1 : 5));
        StateQuery.GroupState query = new StateQuery.GroupState("g");
        AtomicInteger reads = new AtomicInteger();
        cluster.stateScript = request -> group(3, "Stable", OptionalLong.of(reads.incrementAndGet() * 4L));

        ScenarioResult result = run(
                List.of(witness("before", query, ConsistencyGuarantee.AT_LEAST_FRONTIER), witness("after", query, ConsistencyGuarantee.AT_LEAST_FRONTIER)),
                new GroupRecoveryOracle("after", Optional.of("before"), Set.of(T), 1));

        assertThat(result.outcome()).isInstanceOfSatisfying(ScenarioOutcome.Failed.class,
                failed -> assertThat(failed.assertions().get(0).detail()).contains("epoch").contains("never rebalanced"));
    }

    @Test
    void aBackendWithoutTheGroupWitnessIsUnsupportedBeforeAnythingRuns() {
        ScriptedCluster without = new ScriptedCluster(ScriptedCluster.EVERYTHING);
        ScenarioResult result = new ScenarioExecutionService(without, StepScenarioRunner.withoutWorkload()).run(
                new Scenario("evidence", SPEC, Set.of(), List.of(witness("after", new StateQuery.GroupState("g"), ConsistencyGuarantee.UNORDERED)),
                        List.of(new GroupRecoveryOracle("after", Optional.empty(), Set.of(T), 1)), Duration.ofSeconds(5)), StepProgress.create());

        assertThat(result.outcome()).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class,
                unsupported -> assertThat(unsupported.missing().stream().map(CapabilityId::value)).contains("state.read.group-state"));
        assertThat(without.sessions).as("no cluster was provisioned").isEmpty();
    }

    // --- D7-16 through the engine ---

    private static StateSnapshot withLso(long hwm, long lso, long frontier) {
        return new StateSnapshot(new StateQuery.PartitionOffsets(Set.of(T)),
                new StateAnswer.Present(new StateValue.PartitionOffsetsValue(Map.of(T, new StateValue.PartitionOffset(0, hwm, OptionalLong.of(lso))))),
                OptionalLong.of(frontier), ConsistencyGuarantee.AT_LEAST_FRONTIER, "scripted cluster");
    }

    @Test
    void anOpenTransactionThenItsEndAreJudgedOnOffsetsAndAGapThatNeverClosedIsAFailure() {
        StateQuery.PartitionOffsets query = new StateQuery.PartitionOffsets(Set.of(T));
        List<Step> steps = List.of(witness("during", query, ConsistencyGuarantee.AT_LEAST_FRONTIER), witness("after", query, ConsistencyGuarantee.AT_LEAST_FRONTIER));
        AtomicInteger reads = new AtomicInteger();
        cluster.stateScript = request -> reads.incrementAndGet() == 1 ? withLso(5, 2, 3) : withLso(6, 6, 9);

        assertThat(run(steps, new TransactionVisibilityOracle("during", "after", T)).outcome()).isInstanceOf(ScenarioOutcome.Passed.class);

        AtomicInteger again = new AtomicInteger();
        cluster.stateScript = request -> again.incrementAndGet() == 1 ? withLso(5, 2, 3) : withLso(6, 2, 9);
        assertThat(run(steps, new TransactionVisibilityOracle("during", "after", T)).outcome()).isInstanceOfSatisfying(ScenarioOutcome.Failed.class,
                failed -> assertThat(failed.assertions().get(0).detail()).contains("did not meet"));
    }

    @Test
    void aBackendThatDoesNotReportTheLastStableOffsetIsUnsupportedBeforeAnythingRuns() {
        Set<CapabilityId> without = new HashSet<>(WITH_STATE);
        without.remove(TransactionVisibilityOracle.LAST_STABLE_OFFSET_FIELD);
        ScriptedCluster lacking = new ScriptedCluster(without);
        StateQuery.PartitionOffsets query = new StateQuery.PartitionOffsets(Set.of(T));

        ScenarioResult result = new ScenarioExecutionService(lacking, StepScenarioRunner.withoutWorkload()).run(
                new Scenario("evidence", SPEC, Set.of(),
                        List.of(witness("during", query, ConsistencyGuarantee.AT_LEAST_FRONTIER), witness("after", query, ConsistencyGuarantee.AT_LEAST_FRONTIER)),
                        List.of(new TransactionVisibilityOracle("during", "after", T)), Duration.ofSeconds(5)), StepProgress.create());

        assertThat(result.outcome()).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class,
                unsupported -> assertThat(unsupported.missing().stream().map(CapabilityId::value))
                        .contains("state.field.partition-offsets.last-stable-offset"));
        assertThat(lacking.sessions).as("no cluster was provisioned").isEmpty();
    }

    // --- D7-10 through the engine ---

    @Test
    void requestAndResponseCountsAreJudgedOnTheCompleteTrace() {
        cluster.stateScript = request -> offsets(1, OptionalLong.empty());
        var driver = (studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver) endpoints -> {
            cluster.only().request(KnownKafkaIds.PRODUCE, "t", 0);
            cluster.only().request(KnownKafkaIds.PRODUCE, "t", 0);
            return new studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations() {};
        };

        ScenarioResult result = new ScenarioExecutionService(cluster, StepScenarioRunner.withWorkload(driver)).run(
                new Scenario("evidence", SPEC, Set.of(), List.of(new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(
                        new CountOracle(KnownKafkaIds.PRODUCE, CountOracle.Target.REQUESTS, Comparison.EXACTLY, 2),
                        new CountOracle(KnownKafkaIds.FETCH, CountOracle.Target.REQUESTS, Comparison.EXACTLY, 0)), Duration.ofSeconds(20)),
                StepProgress.create());

        assertThat(result.outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
    }

    // --- D7-18 ---

    @Test
    void theResultCarriesASummaryOfTheEvidenceItRestsOnAndExportsItWithProvenance() {
        cluster.stateScript = request -> offsets(7, OptionalLong.of(3));
        StateQuery.PartitionOffsets query = new StateQuery.PartitionOffsets(Set.of(T));

        ScenarioResult result = run(
                List.of(witness("end", query, ConsistencyGuarantee.AT_LEAST_FRONTIER)),
                new StateInvariantOracle("seven", List.of(new StateInvariant.EndOffset("end", T, Comparison.EXACTLY, 7))));

        assertThat(result.outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(result.evidence()).hasValueSatisfying(evidence -> {
            assertThat(evidence.trace().complete()).as("the backend completed the trace it was judged on").isTrue();
            assertThat(evidence.witnesses()).singleElement().satisfies(w -> {
                assertThat(w.name()).isEqualTo("end");
                assertThat(w.provenance()).isEqualTo("scripted cluster");
                assertThat(w.frontier()).hasValue(3);
            });
        });
        String json = EvidenceExport.toJson(result);
        assertThat(json).contains("\"kind\":\"PASSED\"").contains("\"name\":\"seven\"").contains("\"provenance\":\"scripted cluster\"")
                .contains("\"complete\":true").contains("\"steps\":[{\"path\":\"1\",\"kind\":\"witness\",\"status\":\"COMPLETED\"");
    }

    @Test
    void aRunWhoseTraceNeverCompletedHasNoEvidenceSummaryAndExportsNone() {
        cluster.loseAfter = 1;
        cluster.stateScript = request -> offsets(1, OptionalLong.empty());
        var driver = (studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver) endpoints -> {
            for (int i = 0; i < 3; i++) {
                cluster.only().request(KnownKafkaIds.PRODUCE, "t", 0);
            }
            return new studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations() {};
        };

        ScenarioResult result = new ScenarioExecutionService(cluster, StepScenarioRunner.withWorkload(driver)).run(
                new Scenario("evidence", SPEC, Set.of(), List.of(new Step.StartWorkload(), new Step.AwaitWorkload()),
                        List.of(new CountOracle(KnownKafkaIds.PRODUCE, CountOracle.Target.REQUESTS, Comparison.AT_LEAST, 1)), Duration.ofSeconds(20)),
                StepProgress.create());

        assertThat(result.outcome()).isInstanceOf(ScenarioOutcome.InfrastructureError.class);
        assertThat(result.evidence()).isEmpty();
        assertThat(EvidenceExport.toJson(result)).contains("\"evidence\":null");
    }
}
