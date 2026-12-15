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
import studio.goodlabs.kafka.kestrel.domain.scenario.Arguments;

/**
 * The consumer application that performs the transactional offset recipe on the Java surface (#525, S24c): a classic group member that finds its coordinator, joins and syncs over
 * its own connection, a transaction that stages an offset for the group (AddOffsetsToTxn, then TxnOffsetCommit over the member's connection), and the stable offset fetch that is
 * answered UNSTABLE_OFFSET_COMMIT while the offset is pending and with the committed offset after the transaction ends. The Go reference binding is held to the same judgments over
 * the remote surface by {@code workflow_transactional_offset_test.go} and by the equivalence fixtures ({@link RemoteBindingEquivalenceTest}).
 *
 * <p>The negative controls: an application that reports the pending offset as stable and one that never stages the offset are {@code Failed} or {@code Invalid} on the coordinator's own
 * answers and the committed offset the engine reads; one that reports nothing is {@code Invalid}.
 */
class TransactionalOffsetClientTest {
    private static final Duration BOUND = Duration.ofMinutes(4);
    private static final RunPolicy JUDGED = RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);

    private static ExecutionTarget target(SidecarProcess sidecar) { return new ExecutionTarget("kfake", Map.of("address", sidecar.address())); }

    private static ScenarioOutcome run(Kestrel kestrel, SidecarProcess sidecar, OperationBinding binding) throws Exception {
        var entry = kestrel.catalogue().instantiate(ConsumerBindingWorkflowTest.TRANSACTIONAL_OFFSET, Arguments.of());
        return kestrel.scenarios().run(ExecutionRequest.of(entry).on(target(sidecar)).policy(JUDGED).operations(binding), BOUND).scenario().outcome();
    }

    @Test void theApplicationStagesAnOffsetInATransactionAndTheStableFetchWaitsItOutAndTheRecipePasses() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var entry = kestrel.catalogue().instantiate(ConsumerBindingWorkflowTest.TRANSACTIONAL_OFFSET, Arguments.of());
            var result = kestrel.scenarios().run(ExecutionRequest.of(entry).on(target(sidecar)).policy(JUDGED).operations(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE)), BOUND);
            assertThat(result.scenario().outcome()).as("%s", result.scenario().outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
            assertThat(result.judgedEvidence()).as("a pass rests on independently witnessed evidence").isPresent();
        }
    }

    @Test void anApplicationThatReportsAPendingOffsetAsStableOrNeverStagesItOrReportsNothingIsNeverAPass() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            for (var defect : List.of(ConsumerClientBinding.Defect.REPORTS_A_PENDING_OFFSET_AS_STABLE, ConsumerClientBinding.Defect.STAGES_NOTHING)) {
                var outcome = run(kestrel, sidecar, new ConsumerClientBinding(defect));
                assertThat(outcome).as("%s: %s", defect, outcome).isInstanceOfAny(ScenarioOutcome.Failed.class, ScenarioOutcome.Invalid.class);
            }
            var unreported = run(kestrel, sidecar, new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE)));
            assertThat(unreported).as("%s", unreported).isInstanceOf(ScenarioOutcome.Invalid.class);
        }
    }
}
