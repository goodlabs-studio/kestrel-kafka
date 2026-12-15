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
 * The consumer application that performs the overlapping initialization recipe on the Java surface (#525, S24c): an InitProducerId that it starts and leaves outstanding (its response is
 * held by the broker's fault) while a second connection acquires the same transactional id and commits, the join of the older answer once it is released, and the probe of the
 * identity the older initialization was issued for the writes it must not authorize. The Go reference binding is held to the same judgments over the remote surface by
 * {@code workflow_overlapping_init_test.go} and by the equivalence fixtures ({@link RemoteBindingEquivalenceTest}).
 *
 * <p>The negative controls: an application that sends no initialization and reports plausible answers never passes; one that reports nothing is {@code Invalid}. (An application that
 * "accepts every answer" is no control here: every exchange of this recipe is answered with success except the stale writer's, which the probe reports by the codes it read.)
 */
class OverlappingInitClientTest {
    private static final Duration BOUND = Duration.ofMinutes(4);
    private static final RunPolicy JUDGED = RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);

    private static ExecutionTarget target(SidecarProcess sidecar) { return new ExecutionTarget("kfake", Map.of("address", sidecar.address())); }

    private static ScenarioOutcome run(Kestrel kestrel, SidecarProcess sidecar, OperationBinding binding) throws Exception {
        var entry = kestrel.catalogue().instantiate(ConsumerBindingWorkflowTest.OVERLAPPING_INIT, Arguments.of());
        return kestrel.scenarios().run(ExecutionRequest.of(entry).on(target(sidecar)).policy(JUDGED).operations(binding), BOUND).scenario().outcome();
    }

    @Test void theApplicationLeavesTheOlderInitializationOutstandingJoinsItAndProbesTheIdentityItWasIssuedAndTheRecipePasses() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var entry = kestrel.catalogue().instantiate(ConsumerBindingWorkflowTest.OVERLAPPING_INIT, Arguments.of());
            var result = kestrel.scenarios().run(ExecutionRequest.of(entry).on(target(sidecar)).policy(JUDGED).operations(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE)), BOUND);
            assertThat(result.scenario().outcome()).as("%s", result.scenario().outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
            assertThat(result.judgedEvidence()).as("a pass rests on independently witnessed evidence").isPresent();
        }
    }

    @Test void anApplicationThatSendsNoInitializationOrReportsNothingIsNeverAPass() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var nothing = run(kestrel, sidecar, new ConsumerClientBinding(ConsumerClientBinding.Defect.SKIPS_THE_TRANSACTION_REQUEST));
            assertThat(nothing).as("an initialization that was never sent: %s", nothing).isInstanceOfAny(ScenarioOutcome.Failed.class, ScenarioOutcome.Invalid.class);
            var unreported = run(kestrel, sidecar, new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE)));
            assertThat(unreported).as("%s", unreported).isInstanceOf(ScenarioOutcome.Invalid.class);
        }
    }
}
