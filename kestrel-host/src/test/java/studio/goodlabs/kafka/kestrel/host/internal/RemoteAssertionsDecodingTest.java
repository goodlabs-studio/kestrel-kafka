// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.CountOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.EvidenceAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.FaultEffectivenessOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.NoLossOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.NoUnjustifiedDuplicatesOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ObservedOrderOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.RecoveryOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariantOracle;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The decoding of the evidence assertions and mutations of a definition (S10a): every assertion of the wire becomes the
 * domain's own oracle, with the witnesses it reads, so what a run judges is exactly what the Java engine judges. The oracles over
 * the workload report and the log (no loss, no unjustified duplicates, fault effectiveness) cannot be driven to a pass against
 * kfake, which does not serve the log, so their mapping is checked here and their refusals in the shared rows.
 */
class RemoteAssertionsDecodingTest {

    private static RemoteProto.TopicPartitionRef tp(String topic, int partition) {
        return RemoteProto.TopicPartitionRef.newBuilder().setTopic(topic).setPartition(partition).build();
    }

    private static RemoteProto.ScenarioDefinition.Builder definition() {
        return RemoteProto.ScenarioDefinition.newBuilder()
                .setSchemaVersion(1).setName("decoding")
                .setCluster(RemoteProto.ClusterSpec.newBuilder().setBrokers(1).setKafkaRelease(RemoteProto.KafkaRelease.newBuilder().setMajor(3).setMinor(7)))
                .setDeadlineMillis(1000).setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setUntyped(com.google.protobuf.Empty.getDefaultInstance()));
    }

    private static List<Assertion> assertionsOf(RemoteProto.ScenarioDefinition definition) {
        return RemoteScenarios.toPlan(definition, true).scenario().assertions();
    }

    @Test
    void everyEvidenceAssertionOfTheWireBecomesTheDomainsOwnOracleWithTheWitnessesItReads() {
        RemoteProto.ScenarioDefinition d = definition()
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setCount(RemoteProto.CountAssertion.newBuilder().setApiKey(0)
                        .setTarget(RemoteProto.CountTarget.COUNT_TARGET_RESPONSES).setComparison(RemoteProto.CountComparison.COUNT_COMPARISON_AT_MOST).setExpected(3)))
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setCount(RemoteProto.CountAssertion.newBuilder().setApiKey(0)
                        .setTarget(RemoteProto.CountTarget.COUNT_TARGET_RESPONSES).setComparison(RemoteProto.CountComparison.COUNT_COMPARISON_EXACTLY).setExpected(0).setErrorCode(10)))
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setObservedOrder(RemoteProto.ObservedOrderAssertion.newBuilder().addApiKeys(3).addApiKeys(0)))
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setRecovery(RemoteProto.RecoveryAssertion.newBuilder().setRuleId("r1").setApiKey(0).setWithinMillis(500)))
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setStateInvariant(RemoteProto.StateInvariantAssertion.newBuilder().setName("inv")
                        .addInvariants(RemoteProto.StateInvariantSpec.newBuilder().setCommittedNotBeyondEnd(RemoteProto.CommittedNotBeyondEndInvariant.newBuilder()
                                .setCommittedWitness("c").setOffsetsWitness("o").setPartition(tp("t", 0))))))
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setNoLoss(RemoteProto.NoLossAssertion.newBuilder().addLogWitnesses("log")))
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setNoUnjustifiedDuplicates(RemoteProto.NoUnjustifiedDuplicatesAssertion.newBuilder().addLogWitnesses("log")))
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setFaultEffectiveness(RemoteProto.FaultEffectivenessAssertion.newBuilder().addRules("r1")))
                .addSteps(RemoteProto.ScenarioStep.newBuilder().setStartWorkload(RemoteProto.StartWorkloadStep.getDefaultInstance()))
                .addSteps(RemoteProto.ScenarioStep.newBuilder().setAwaitWorkload(RemoteProto.AwaitWorkloadStep.getDefaultInstance()))
                .build();

        List<Assertion> assertions = assertionsOf(d);

        assertThat(assertions).extracting(Object::getClass).containsExactly(CountOracle.class, CountOracle.class, ObservedOrderOracle.class,
                RecoveryOracle.class, StateInvariantOracle.class, NoLossOracle.class, NoUnjustifiedDuplicatesOracle.class, FaultEffectivenessOracle.class);
        assertThat(assertions.get(0).name()).as("the comparison and the target are the wire's").contains("response count of API 0").contains("at most 3");
        assertThat(assertions.get(1).name()).as("absence is a count of exactly zero of the responses reporting the error").isEqualTo("response count of API 0 reporting error 10 is exactly 0");
        assertThat(((EvidenceAssertion) assertions.get(4)).witnesses()).extracting(EvidenceAssertion.WitnessRequirement::name).containsExactlyInAnyOrder("c", "o");
        assertThat(((EvidenceAssertion) assertions.get(5)).witnesses()).extracting(EvidenceAssertion.WitnessRequirement::kind).containsOnly("log");
        for (int i : new int[] {5, 6, 7}) {
            assertThat(((EvidenceAssertion) assertions.get(i)).requiresWorkload()).as("the oracles that read the report say so").isTrue();
        }
    }

    @Test
    void everyMutationOfTheWireBecomesTheDomainsOwnMutation() {
        RemoteProto.ScenarioDefinition d = definition()
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setCount(RemoteProto.CountAssertion.newBuilder().setApiKey(0)
                        .setTarget(RemoteProto.CountTarget.COUNT_TARGET_REQUESTS).setComparison(RemoteProto.CountComparison.COUNT_COMPARISON_AT_LEAST).setExpected(0)))
                .addSteps(step(RemoteProto.MutateStep.newBuilder().setAddBroker(RemoteProto.AddBrokerMutation.newBuilder().setBrokerId(5))))
                .addSteps(step(RemoteProto.MutateStep.newBuilder().setAddBroker(RemoteProto.AddBrokerMutation.getDefaultInstance())))
                .addSteps(step(RemoteProto.MutateStep.newBuilder().setRemoveBroker(RemoteProto.RemoveBrokerMutation.newBuilder().setBrokerId(0))))
                .addSteps(step(RemoteProto.MutateStep.newBuilder().setMoveLeader(RemoteProto.MoveLeaderMutation.newBuilder().setPartition(tp("t", 1)).setNewLeader(2))))
                .addSteps(step(RemoteProto.MutateStep.newBuilder().setAdvanceLogStart(RemoteProto.AdvanceLogStartMutation.newBuilder().setPartition(tp("t", 0)).setOffset(0))))
                .addSteps(step(RemoteProto.MutateStep.newBuilder().setDeleteTopic(RemoteProto.DeleteTopicMutation.newBuilder().setTopic("t"))))
                .addSteps(step(RemoteProto.MutateStep.newBuilder().setRehashCoordinators(RemoteProto.RehashCoordinatorsMutation.getDefaultInstance())))
                .addSteps(RemoteProto.ScenarioStep.newBuilder().setStartWorkload(RemoteProto.StartWorkloadStep.getDefaultInstance()))
                .addSteps(RemoteProto.ScenarioStep.newBuilder().setAwaitWorkload(RemoteProto.AwaitWorkloadStep.getDefaultInstance()))
                .build();

        List<ClusterMutation> mutations = RemoteScenarios.toPlan(d, true).scenario().steps().stream()
                .filter(Step.Mutate.class::isInstance).map(s -> ((Step.Mutate) s).mutation()).toList();

        assertThat(mutations).extracting(ClusterMutation::kind).containsExactly("add-broker", "add-broker", "remove-broker", "move-leader",
                "advance-log-start", "delete-topic", "rehash-coordinators");
        assertThat(((ClusterMutation.AddBroker) mutations.get(0)).brokerId()).hasValue(5);
        assertThat(((ClusterMutation.AddBroker) mutations.get(1)).brokerId()).as("not set is the backend's choice, never 0").isEmpty();
        assertThat(((ClusterMutation.AdvanceLogStart) mutations.get(4)).offset()).as("0 is a real offset").isZero();
    }

    private static RemoteProto.ScenarioStep step(RemoteProto.MutateStep.Builder mutation) {
        return RemoteProto.ScenarioStep.newBuilder().setMutate(mutation).build();
    }
}
