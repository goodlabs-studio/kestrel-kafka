// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.KfakeBackendProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.OperationBinding;
import studio.goodlabs.kafka.kestrel.api.RunPolicy;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;

/**
 * The keyed Produce performed by the team's consumer application (#525, S24g): a native producer that leaves the partition to the default key partitioner reports which partition and offset
 * each acknowledgement named, and the engine holds the report to the complete logs of every partition (read from the broker, never from the client). The managed executor performs no
 * keyed Produce, so the verdict is the engine's own, on the independent logs: an honest client passes, a client that reports another partition than the one the broker wrote is
 * failed, a client that reports acknowledgements for records it never sent is failed, and one that reports nothing is invalid.
 */
class KeyedProduceClientTest {
    private static final Duration BOUND = Duration.ofMinutes(3);
    private static final RunPolicy JUDGED = RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);

    private static ExecutionTarget target(SidecarProcess sidecar) { return new ExecutionTarget("kfake", Map.of("address", sidecar.address())); }

    private static String described(ScenarioOutcome outcome) {
        return outcome instanceof ScenarioOutcome.Failed f ? f.assertions().stream().filter(x -> !x.passed()).map(x -> x.assertion() + ": " + x.detail()).toList().toString() : outcome.toString();
    }

    private static ScenarioOutcome bound(Kestrel kestrel, SidecarProcess sidecar, PortableScenario definition, OperationBinding binding) throws Exception {
        return kestrel.scenarios().run(ExecutionRequest.of(definition).on(target(sidecar)).policy(JUDGED).operations(binding), BOUND).scenario().outcome();
    }

    @Test void aNativeProducerThatLeavesThePartitionToTheKeyPartitionerIsJudgedOnTheCompleteLogsOfEveryPartition() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var honest = bound(kestrel, sidecar, KeyedExperiments.keyedProduce(), new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE));
            assertThat(honest).as("the consumer client: %s", described(honest)).isInstanceOf(ScenarioOutcome.Passed.class);
        }
    }

    @Test void aClientThatReportsAnotherPartitionThanTheOneTheBrokerWroteOrRecordsItNeverSentIsFailedOnTheIndependentLogsAndOneThatReportsNothingIsInvalid() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var misplaced = bound(kestrel, sidecar, KeyedExperiments.keyedProduce(), new ConsumerClientBinding(ConsumerClientBinding.Defect.REPORTS_A_WRONG_KEYED_PARTITION));
            assertThat(misplaced).as("acknowledgements that name another partition: %s", described(misplaced)).isInstanceOf(ScenarioOutcome.Failed.class);
            var sendsNothing = bound(kestrel, sidecar, KeyedExperiments.keyedProduce(), new ConsumerClientBinding(ConsumerClientBinding.Defect.SENDS_NO_KEYED_RECORDS));
            assertThat(sendsNothing).as("acknowledgements for records that were never sent: %s", described(sendsNothing)).isInstanceOf(ScenarioOutcome.Failed.class);
            var unreported = bound(kestrel, sidecar, KeyedExperiments.keyedProduce(), new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE)));
            assertThat(unreported).as("no receipt: %s", described(unreported)).isInstanceOf(ScenarioOutcome.Invalid.class);
        }
    }

    @Test void aReaderOfAKeyedBatchIsRefusedByNameBeforeAnythingIsProvisionedAndNothingIsRunAsAnotherOperation() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var request = ExecutionRequest.of(KeyedExperiments.keyedProduceReadBack()).on(target(sidecar)).policy(JUDGED).operations(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE));
            var refusal = kestrel.scenarios().preflight(request).refusalOutcome();
            assertThat(refusal).as("PollProduced is not an operation of this application").isPresent();
            assertThat(refusal.get()).isInstanceOf(ScenarioOutcome.Unsupported.class);
            assertThat(((ScenarioOutcome.Unsupported) refusal.get()).detail()).contains("PollProduced");
        }
    }

    @Test void theRecipeThatReadsKeyedBatchesIsRefusedAtPreflightForWhatTheApplicationCannotDo() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var entry = kestrel.catalogue().instantiate(new studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue.Reference("metadata.partition-growth-live-clients", "3"), studio.goodlabs.kafka.kestrel.domain.scenario.Arguments.of());
            var refusal = kestrel.scenarios().preflight(ExecutionRequest.of(entry).on(target(sidecar)).policy(JUDGED).operations(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE))).refusalOutcome();
            assertThat(refusal).as("the recipe needs a minimum metadata age, a manual group reader and the exact controller route").isPresent();
            assertThat(refusal.get()).isInstanceOf(ScenarioOutcome.Unsupported.class);
        }
    }

    @Test void keyedRecordsSentToASecondTopicAreJudgedOnThatTopicsOwnLogsAndAClientThatSendsToAnotherTopicThanItReportsIsFailed() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var honest = bound(kestrel, sidecar, KeyedExperiments.keyedProduceNamedTopic(), new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE));
            assertThat(honest).as("the consumer client: %s", described(honest)).isInstanceOf(ScenarioOutcome.Passed.class);
            var wrongTopic = bound(kestrel, sidecar, KeyedExperiments.keyedProduceNamedTopic(), new ConsumerClientBinding(ConsumerClientBinding.Defect.PRODUCES_TO_THE_PRIMARY_TOPIC));
            assertThat(wrongTopic).as("records sent to the primary topic and reported for the second: %s", described(wrongTopic)).isInstanceOf(ScenarioOutcome.Failed.class);
        }
    }
}
