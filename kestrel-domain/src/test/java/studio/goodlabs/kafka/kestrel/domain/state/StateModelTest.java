// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.state;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.Evidence;
import studio.goodlabs.kafka.kestrel.domain.assertion.EvidenceAssertion;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;

class StateModelTest {

    private static final TopicPartition TP = new TopicPartition("t", 0);
    private static final StateQuery OFFSETS = new StateQuery.PartitionOffsets(Set.of(TP));
    private static final StateValue EMPTY_OFFSETS = new StateValue.PartitionOffsetsValue(Map.of());

    @Test
    void aWitnessWithoutAFrontierCannotClaimAnOrderingAgainstTheTrace() {
        assertThatThrownBy(() -> new StateSnapshot(
                        OFFSETS,
                        new StateAnswer.Present(EMPTY_OFFSETS),
                        OptionalLong.empty(),
                        ConsistencyGuarantee.AT_LEAST_FRONTIER,
                        "test"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("without a frontier");
    }

    @Test
    void aWitnessWithAFrontierMayStillOfferNoOrderingAndAbsentStaysAbsent() {
        StateSnapshot snapshot = new StateSnapshot(
                OFFSETS, new StateAnswer.Present(EMPTY_OFFSETS), OptionalLong.of(4), ConsistencyGuarantee.UNORDERED, "test");
        StateSnapshot none = StateSnapshot.unordered(OFFSETS, EMPTY_OFFSETS, "test");

        assertThat(snapshot.frontier()).hasValue(4);
        assertThat(none.frontier()).as("not stated is not defaulted to zero").isEmpty();
    }

    @Test
    void aValueOfAnotherKindDoesNotAnswerTheQuery() {
        assertThatThrownBy(() -> StateSnapshot.unordered(
                        OFFSETS, new StateValue.CommittedOffsetsValue(Map.of()), "test"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not answer");
    }

    @Test
    void unsupportedAndUnavailableAreNotPresentAndCarryNoValue() {
        StateSnapshot unavailable = new StateSnapshot(
                OFFSETS, new StateAnswer.Unavailable("moving"), OptionalLong.empty(), ConsistencyGuarantee.UNORDERED, "test");

        assertThat(unavailable.present()).isFalse();
        assertThat(unavailable.answer()).isNotEqualTo(new StateAnswer.Unsupported("moving"));
    }

    @Test
    void guaranteesAreOrderedAndOnlyTheOrderedOnesNeedACapability() {
        assertThat(ConsistencyGuarantee.ATOMIC_AT_FRONTIER.satisfies(ConsistencyGuarantee.AT_LEAST_FRONTIER)).isTrue();
        assertThat(ConsistencyGuarantee.AT_LEAST_FRONTIER.satisfies(ConsistencyGuarantee.ATOMIC_AT_FRONTIER)).isFalse();
        assertThat(ConsistencyGuarantee.UNORDERED.satisfies(ConsistencyGuarantee.AT_LEAST_FRONTIER)).isFalse();
        assertThat(ConsistencyGuarantee.UNORDERED.capability()).isNull();
        assertThat(ConsistencyGuarantee.AT_LEAST_FRONTIER.capability())
                .isEqualTo(new CapabilityId("state.guarantee.at-least-frontier"));
    }

    @Test
    void aWitnessStepDerivesStateInspectionItsKindAndItsGuaranteeIntoTheScenarioRequirements() {
        Scenario scenario = new Scenario(
                "derives",
                new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7)),
                Set.of(),
                List.of(new Step.Witness(
                        "end",
                        new StateRequest(OFFSETS, ConsistencyGuarantee.AT_LEAST_FRONTIER),
                        Step.WitnessTiming.AFTER_WORKLOAD)),
                List.of(),
                Duration.ofSeconds(5));

        assertThat(scenario.requiredCapabilities())
                .contains(
                        new CapabilityRequirement(CoreCapabilities.STATE_INSPECTION),
                        new CapabilityRequirement(new CapabilityId("state.read.partition-offsets")),
                        new CapabilityRequirement(new CapabilityId("state.guarantee.at-least-frontier")));
    }

    @Test
    void anEvidenceAssertionDerivesWhatItReadsEvenWhenNoStepTakesIt() {
        Assertion reads = new EvidenceAssertion() {
            @Override
            public String name() {
                return "reads a log";
            }

            @Override
            public List<WitnessRequirement> witnesses() {
                return List.of(new WitnessRequirement("log", "log", ConsistencyGuarantee.UNORDERED));
            }

            @Override
            public AssertionResult evaluate(Evidence evidence) {
                return AssertionResult.pass(name());
            }
        };

        assertThat(reads.requires())
                .contains(
                        new CapabilityRequirement(CoreCapabilities.OBSERVATION),
                        new CapabilityRequirement(CoreCapabilities.STATE_INSPECTION),
                        new CapabilityRequirement(new CapabilityId("state.read.log")));
    }

    @Test
    void aLogRecordIsImmutableAndNullIsNotTheEmptyArray() {
        byte[] key = {1, 2};
        StateValue.LogRecord record = new StateValue.LogRecord(0, key, null);
        key[0] = 9;

        assertThat(record.key()).containsExactly(1, 2);
        assertThat(record.value()).isNull();
        assertThat(new StateValue.LogRecord(0, new byte[0], null)).isNotEqualTo(new StateValue.LogRecord(0, null, null));
    }

    @Test
    void aGroupThatDoesNotExistHasNoStateEpochOrMembersAndAnExistingOneHasAState() {
        assertThatThrownBy(() -> new StateValue.GroupStateValue("g", false, "Empty", 0, java.util.List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new StateValue.GroupStateValue("g", false, "", 2, java.util.List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new StateValue.GroupStateValue("g", true, "", 1, java.util.List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(new StateValue.GroupStateValue("g", true, "Empty", 1, java.util.List.of()))
                .as("an empty group is not an absent one")
                .isNotEqualTo(new StateValue.GroupStateValue("g", false, "", 0, java.util.List.of()));
    }

    @Test
    void aGroupValueAnswersOnlyTheQueryForItsOwnGroup() {
        StateValue value = new StateValue.GroupStateValue("g", true, "Stable", 1, java.util.List.of());

        assertThat(value.answers(new StateQuery.GroupState("g"))).isTrue();
        assertThat(value.answers(new StateQuery.GroupState("other"))).isFalse();
        assertThat(value.answers(StateQuery.CommittedOffsets.allOf("g"))).isFalse();
    }
}
