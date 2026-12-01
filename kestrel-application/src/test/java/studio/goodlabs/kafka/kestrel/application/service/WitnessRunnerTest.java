// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionEvidenceException;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.Evidence;
import studio.goodlabs.kafka.kestrel.domain.assertion.EvidenceAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.EvidenceAssertion.WitnessRequirement;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * The witness step of ADR-0012 as amended by #133: state is read while the session is open, the evidence is
 * judged after the trace is complete, and evidence that is not there (or is weaker than the assertion needs)
 * never becomes a pass.
 */
class WitnessRunnerTest {

    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7));
    private static final TopicPartition TP = new TopicPartition("t", 0);
    private static final StateQuery OFFSETS = new StateQuery.PartitionOffsets(Set.of(TP));
    private static final String PROVENANCE = "scripted cluster";

    private static final Set<CapabilityId> WITH_STATE;

    static {
        Set<CapabilityId> all = new HashSet<>(ScriptedCluster.EVERYTHING);
        all.add(CoreCapabilities.STATE_INSPECTION);
        all.add(OFFSETS.capability());
        all.add(ConsistencyGuarantee.AT_LEAST_FRONTIER.capability());
        WITH_STATE = Set.copyOf(all);
    }

    private final ScriptedCluster cluster = new ScriptedCluster(WITH_STATE);

    private static StateSnapshot offsets(long highWatermark, OptionalLong frontier, ConsistencyGuarantee guarantee) {
        return new StateSnapshot(
                OFFSETS,
                new StateAnswer.Present(new StateValue.PartitionOffsetsValue(
                        Map.of(TP, new StateValue.PartitionOffset(0, highWatermark, OptionalLong.empty())))),
                frontier,
                guarantee,
                PROVENANCE);
    }

    private static StateSnapshot answered(StateAnswer answer) {
        return new StateSnapshot(OFFSETS, answer, OptionalLong.empty(), ConsistencyGuarantee.UNORDERED, PROVENANCE);
    }

    /** An assertion that reads the witness {@code name} and passes if the high watermark is {@code expected}. */
    private static EvidenceAssertion highWatermarkIs(String name, long expected, ConsistencyGuarantee minimum) {
        return new EvidenceAssertion() {
            @Override
            public String name() {
                return "the high watermark is " + expected;
            }

            @Override
            public List<WitnessRequirement> witnesses() {
                return List.of(new WitnessRequirement(name, OFFSETS.kind(), minimum));
            }

            @Override
            public AssertionResult evaluate(Evidence evidence) {
                StateValue.PartitionOffsetsValue value = (StateValue.PartitionOffsetsValue)
                        ((StateAnswer.Present) evidence.witness(name).answer()).value();
                long actual = value.offsets().get(TP).highWatermark();
                return actual == expected
                        ? AssertionResult.pass(name())
                        : AssertionResult.fail(name(), "was " + actual);
            }
        };
    }

    private static Scenario scenario(List<Step> steps, List<Assertion> assertions) {
        return new Scenario("witness-under-test", SPEC, Set.of(), steps, assertions, Duration.ofSeconds(20));
    }

    private static Step witness(String name, Step.WitnessTiming timing, ConsistencyGuarantee minimum) {
        return new Step.Witness(name, new StateRequest(OFFSETS, minimum), timing);
    }

    private ScenarioOutcome run(Scenario scenario, StepScenarioRunner runner) {
        return new ScenarioExecutionService(cluster, runner).execute(scenario);
    }

    /** A workload that makes {@code n} produce requests and reports nothing of interest. */
    private WorkloadDriver produces(int n) {
        return endpoints -> {
            for (int i = 0; i < n; i++) {
                cluster.only().request(KnownKafkaIds.PRODUCE, "t", 0);
            }
            return new WorkloadObservations() {};
        };
    }

    // --- Given a backend that can answer, when a witness step runs, then it is read while the session is open ---

    @Test
    void aWitnessIsReadWhileTheSessionIsOpenAndJudgedAfterTheTraceIsComplete() {
        cluster.stateScript = request -> offsets(7, OptionalLong.of(3), ConsistencyGuarantee.AT_LEAST_FRONTIER);

        ScenarioOutcome outcome = run(
                scenario(
                        List.of(witness("end", Step.WitnessTiming.AFTER_WORKLOAD, ConsistencyGuarantee.AT_LEAST_FRONTIER), new Step.StartWorkload(), new Step.AwaitWorkload()),
                        List.of(highWatermarkIs("end", 7, ConsistencyGuarantee.AT_LEAST_FRONTIER))),
                StepScenarioRunner.withWorkload(produces(2)));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(cluster.only().operationsAtClose())
                .as("the state was read, after the workload's requests, before the session closed")
                .containsSubsequence("request", "request", "state:partition-offsets");
        assertThat(cluster.stateReadAfterClose).as("nothing reads state after close").isFalse();
    }

    @Test
    void aWitnessWhenReachedIsTakenInTheOrderOfTheStepsBeforeTheWorkloadHasRun() {
        cluster.stateScript = request -> offsets(0, OptionalLong.empty(), ConsistencyGuarantee.UNORDERED);

        ScenarioOutcome outcome = run(
                scenario(
                        List.of(witness("start", Step.WitnessTiming.WHEN_REACHED, ConsistencyGuarantee.UNORDERED), new Step.StartWorkload(), new Step.AwaitWorkload()),
                        List.of(highWatermarkIs("start", 0, ConsistencyGuarantee.UNORDERED))),
                StepScenarioRunner.withWorkload(produces(2)));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(cluster.only().operationsAtClose()).containsSubsequence("state:partition-offsets", "request");
    }

    @Test
    void aFailedAssertionOverAWitnessFailsTheRunWithItsDetail() {
        cluster.stateScript = request -> offsets(5, OptionalLong.empty(), ConsistencyGuarantee.UNORDERED);

        ScenarioOutcome outcome = run(
                scenario(
                        List.of(witness("end", Step.WitnessTiming.AFTER_WORKLOAD, ConsistencyGuarantee.UNORDERED), new Step.StartWorkload(), new Step.AwaitWorkload()),
                        List.of(highWatermarkIs("end", 7, ConsistencyGuarantee.UNORDERED))),
                StepScenarioRunner.withWorkload(produces(1)));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Failed.class, failed ->
                assertThat(failed.detail()).contains("was 5"));
    }

    // --- Unsupported evidence fails closed ---

    @Test
    void aWitnessTheBackendDoesNotAdvertiseIsUnsupportedBeforeAnythingIsProvisioned() {
        ScriptedCluster without = new ScriptedCluster(ScriptedCluster.EVERYTHING);
        Scenario scenario = scenario(
                List.of(witness("end", Step.WitnessTiming.AFTER_WORKLOAD, ConsistencyGuarantee.UNORDERED), new Step.StartWorkload(), new Step.AwaitWorkload()),
                List.of(highWatermarkIs("end", 0, ConsistencyGuarantee.UNORDERED)));

        ScenarioOutcome outcome =
                new ScenarioExecutionService(without, StepScenarioRunner.withWorkload(produces(1))).execute(scenario);

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class, unsupported ->
                assertThat(unsupported.missing()).contains(CoreCapabilities.STATE_INSPECTION, OFFSETS.capability()));
        assertThat(without.sessions).as("nothing was provisioned").isEmpty();
    }

    @Test
    void anAssertionThatReadsAWitnessKindTheBackendLacksIsUnsupportedEvenWithoutAWitnessStepOfThatKind() {
        Set<CapabilityId> stateButNoOffsets = new HashSet<>(WITH_STATE);
        stateButNoOffsets.remove(OFFSETS.capability());
        ScriptedCluster partial = new ScriptedCluster(stateButNoOffsets);

        ScenarioOutcome outcome = new ScenarioExecutionService(partial, StepScenarioRunner.withWorkload(produces(1)))
                .execute(scenario(List.of(new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(highWatermarkIs("end", 0, ConsistencyGuarantee.UNORDERED))));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class, unsupported ->
                assertThat(unsupported.missing()).contains(OFFSETS.capability()));
    }

    @Test
    void aGuaranteeTheBackendDoesNotAdvertiseIsUnsupportedNotSilentlyWeakened() {
        Scenario scenario = scenario(
                List.of(witness("end", Step.WitnessTiming.AFTER_WORKLOAD, ConsistencyGuarantee.ATOMIC_AT_FRONTIER), new Step.StartWorkload(), new Step.AwaitWorkload()),
                List.of(highWatermarkIs("end", 0, ConsistencyGuarantee.ATOMIC_AT_FRONTIER)));

        ScenarioOutcome outcome = run(scenario, StepScenarioRunner.withWorkload(produces(1)));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class, unsupported ->
                assertThat(unsupported.missing()).containsExactly(ConsistencyGuarantee.ATOMIC_AT_FRONTIER.capability()));
    }

    @Test
    void aWitnessRefusedAfterNegotiationIsAnInfrastructureErrorNeverUnsupported() {
        cluster.stateScript = request -> {
            throw new BackendError.CapabilityMissing(Set.of(OFFSETS.capability()), "advertised but refused");
        };

        ScenarioOutcome outcome = run(
                scenario(
                        List.of(witness("end", Step.WitnessTiming.AFTER_WORKLOAD, ConsistencyGuarantee.UNORDERED), new Step.StartWorkload(), new Step.AwaitWorkload()),
                        List.of(highWatermarkIs("end", 0, ConsistencyGuarantee.UNORDERED))),
                StepScenarioRunner.withWorkload(produces(1)));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.InfrastructureError.class, error ->
                assertThat(error.detail()).contains("refused"));
    }

    // --- A witness that is not the evidence the assertion needs never becomes a pass ---

    @Test
    void anUnavailableWitnessAnAssertionNeedsIsAnInfrastructureError() {
        cluster.stateScript = request -> answered(new StateAnswer.Unavailable("the coordinator is moving"));

        ScenarioOutcome outcome = run(
                scenario(
                        List.of(witness("end", Step.WitnessTiming.AFTER_WORKLOAD, ConsistencyGuarantee.UNORDERED), new Step.StartWorkload(), new Step.AwaitWorkload()),
                        List.of(highWatermarkIs("end", 0, ConsistencyGuarantee.UNORDERED))),
                StepScenarioRunner.withWorkload(produces(1)));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.InfrastructureError.class, error ->
                assertThat(error.detail()).contains("unavailable").contains("the coordinator is moving"));
    }

    @Test
    void anUnsupportedAnswerMeansTheScenarioCannotBeVerifiedAsDescribedAndIsInvalid() {
        cluster.stateScript = request -> answered(new StateAnswer.Unsupported("a share group has no commits"));

        ScenarioOutcome outcome = run(
                scenario(
                        List.of(witness("end", Step.WitnessTiming.AFTER_WORKLOAD, ConsistencyGuarantee.UNORDERED), new Step.StartWorkload(), new Step.AwaitWorkload()),
                        List.of(highWatermarkIs("end", 0, ConsistencyGuarantee.UNORDERED))),
                StepScenarioRunner.withWorkload(produces(1)));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Invalid.class, invalid ->
                assertThat(invalid.detail()).contains("unsupported").contains("a share group has no commits"));
    }

    @Test
    void anAssertionOverAWitnessNoStepTookIsInvalid() {
        ScenarioOutcome outcome = run(
                scenario(List.of(new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(highWatermarkIs("end", 0, ConsistencyGuarantee.UNORDERED))),
                StepScenarioRunner.withWorkload(produces(1)));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Invalid.class, invalid ->
                assertThat(invalid.detail()).contains("end").contains("no step took"));
    }

    @Test
    void aWitnessWithoutAFrontierCannotSupportAnAssertionThatNeedsAnOrdering() {
        cluster.stateScript = request -> offsets(2, OptionalLong.empty(), ConsistencyGuarantee.UNORDERED);

        ScenarioOutcome outcome = run(
                scenario(
                        List.of(witness("end", Step.WitnessTiming.AFTER_WORKLOAD, ConsistencyGuarantee.UNORDERED), new Step.StartWorkload(), new Step.AwaitWorkload()),
                        List.of(highWatermarkIs("end", 2, ConsistencyGuarantee.AT_LEAST_FRONTIER))),
                StepScenarioRunner.withWorkload(produces(1)));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Invalid.class, invalid ->
                assertThat(invalid.detail()).contains("ordering").contains("end"));
    }

    @Test
    void aBackendThatAnswersWeakerThanAskedIsAnInfrastructureErrorNotAWeakerWitness() {
        cluster.stateScript = request -> offsets(2, OptionalLong.empty(), ConsistencyGuarantee.UNORDERED);

        ScenarioOutcome outcome = run(
                scenario(
                        List.of(witness("end", Step.WitnessTiming.AFTER_WORKLOAD, ConsistencyGuarantee.AT_LEAST_FRONTIER), new Step.StartWorkload(), new Step.AwaitWorkload()),
                        List.of(highWatermarkIs("end", 2, ConsistencyGuarantee.AT_LEAST_FRONTIER))),
                StepScenarioRunner.withWorkload(produces(1)));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.InfrastructureError.class, error ->
                assertThat(error.detail()).contains("weaker").contains("UNORDERED"));
    }

    @Test
    void aBackendThatAnswersAnotherQuestionIsAnInfrastructureError() {
        cluster.stateScript = request -> new StateSnapshot(
                StateQuery.CommittedOffsets.allOf("g"),
                new StateAnswer.Present(new StateValue.CommittedOffsetsValue(Map.of())),
                OptionalLong.empty(),
                ConsistencyGuarantee.UNORDERED,
                PROVENANCE);

        ScenarioOutcome outcome = run(
                scenario(
                        List.of(witness("end", Step.WitnessTiming.AFTER_WORKLOAD, ConsistencyGuarantee.UNORDERED), new Step.StartWorkload(), new Step.AwaitWorkload()),
                        List.of(highWatermarkIs("end", 0, ConsistencyGuarantee.UNORDERED))),
                StepScenarioRunner.withWorkload(produces(1)));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.InfrastructureError.class, error ->
                assertThat(error.detail()).contains("committed-offsets").contains("partition-offsets"));
    }

    @Test
    void anAssertionThatCannotDecideOnTheEvidenceMakesTheRunInvalidNeverAPass() {
        cluster.stateScript = request -> offsets(2, OptionalLong.empty(), ConsistencyGuarantee.UNORDERED);
        EvidenceAssertion undecidable = new EvidenceAssertion() {
            @Override
            public String name() {
                return "undecidable";
            }

            @Override
            public List<WitnessRequirement> witnesses() {
                return List.of(WitnessRequirement.unordered("end", OFFSETS.kind()));
            }

            @Override
            public AssertionResult evaluate(Evidence evidence) {
                throw new AssertionEvidenceException("the read stopped at its bound");
            }
        };

        ScenarioOutcome outcome = run(
                scenario(
                        List.of(witness("end", Step.WitnessTiming.AFTER_WORKLOAD, ConsistencyGuarantee.UNORDERED), new Step.StartWorkload(), new Step.AwaitWorkload()),
                        List.of(undecidable)),
                StepScenarioRunner.withWorkload(produces(1)));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Invalid.class, invalid ->
                assertThat(invalid.detail()).contains("the read stopped at its bound"));
    }

    // --- Shape of the scenario ---

    @Test
    void twoWitnessStepsWithTheSameNameAreInvalidBecauseOneWouldHideTheOther() {
        cluster.stateScript = request -> offsets(0, OptionalLong.empty(), ConsistencyGuarantee.UNORDERED);

        ScenarioOutcome outcome = run(
                scenario(
                        List.of(
                                witness("end", Step.WitnessTiming.WHEN_REACHED, ConsistencyGuarantee.UNORDERED),
                                witness("end", Step.WitnessTiming.AFTER_WORKLOAD, ConsistencyGuarantee.UNORDERED), new Step.StartWorkload(), new Step.AwaitWorkload()),
                        List.of(highWatermarkIs("end", 0, ConsistencyGuarantee.UNORDERED))),
                StepScenarioRunner.withWorkload(produces(1)));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Invalid.class, invalid ->
                assertThat(invalid.detail()).contains("end").contains("twice"));
    }

    @Test
    void anEvidenceAssertionThatReadsTheWorkloadHasNoEvidenceWithoutOne() {
        EvidenceAssertion needsWorkload = new EvidenceAssertion() {
            @Override
            public String name() {
                return "needs the workload";
            }

            @Override
            public List<WitnessRequirement> witnesses() {
                return List.of();
            }

            @Override
            public boolean requiresWorkload() {
                return true;
            }

            @Override
            public AssertionResult evaluate(Evidence evidence) {
                return AssertionResult.pass(name());
            }
        };

        ScenarioOutcome outcome = run(scenario(List.of(), List.of(needsWorkload)), StepScenarioRunner.withoutWorkload());

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Invalid.class, invalid ->
                assertThat(invalid.detail()).contains("needs the workload").contains("no workload"));
    }

    @Test
    void theOrderOfWitnessesIsPreservedForAssertionsThatReadSeveral() {
        List<String> seen = new ArrayList<>();
        Function<StateRequest, StateSnapshot> script = request -> {
            seen.add(request.query().kind());
            return offsets(seen.size(), OptionalLong.empty(), ConsistencyGuarantee.UNORDERED);
        };
        cluster.stateScript = script;

        ScenarioOutcome outcome = run(
                scenario(
                        List.of(
                                witness("one", Step.WitnessTiming.WHEN_REACHED, ConsistencyGuarantee.UNORDERED),
                                witness("two", Step.WitnessTiming.WHEN_REACHED, ConsistencyGuarantee.UNORDERED), new Step.StartWorkload(), new Step.AwaitWorkload()),
                        List.of(highWatermarkIs("one", 1, ConsistencyGuarantee.UNORDERED), highWatermarkIs("two", 2, ConsistencyGuarantee.UNORDERED))),
                StepScenarioRunner.withWorkload(produces(1)));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Passed.class);
    }
}
