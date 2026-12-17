// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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

/**
 * The Fetch addressed by an identity the application finds itself, performed by the team's consumer application (#616): the wire actor asks the cluster for the topic's identity and
 * Fetches by it, and reports the identity it found and the error the broker answered. The verdict is the engine's own, on the broker's request and response and the cluster's topology:
 * an honest application passes; one that reports another identity than the cluster's, one that never sent the Fetch and one that reports a refused read as accepted are failed; one that
 * reports nothing is invalid.
 */
class TopicIdFetchClientTest {
    private static final Duration BOUND = Duration.ofMinutes(3);
    private static final RunPolicy JUDGED = RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);

    private static ExecutionTarget target(SidecarProcess sidecar) { return new ExecutionTarget("kfake", Map.of("address", sidecar.address())); }

    private static String described(ScenarioOutcome outcome) {
        return outcome instanceof ScenarioOutcome.Failed f ? f.assertions().stream().filter(x -> !x.passed()).map(x -> x.assertion() + ": " + x.detail()).toList().toString() : outcome.toString();
    }

    private static ScenarioOutcome run(Kestrel kestrel, SidecarProcess sidecar, OperationBinding binding) throws Exception {
        return kestrel.scenarios().run(ExecutionRequest.of(TopicIdFetchExperiments.applicationResolvedFetch()).on(target(sidecar)).policy(JUDGED).operations(binding), BOUND).scenario().outcome();
    }

    @Test void anApplicationThatFindsTheIdentityItselfAndFetchesByItIsJudgedOnTheBrokersRequestAndAnswerAndTheClustersTopology() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var honest = run(kestrel, sidecar, new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE));
            assertThat(honest).as("the consumer client: %s", described(honest)).isInstanceOf(ScenarioOutcome.Passed.class);
        }
    }

    @Test void aReceiptThatNamesAnotherIdentityThanTheClustersOrReportsARefusedReadAsAcceptedOrAFetchNeverSentIsFailedAndNoReceiptIsInvalid() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var foreign = run(kestrel, sidecar, new ConsumerClientBinding(ConsumerClientBinding.Defect.REPORTS_A_FOREIGN_TOPIC_ID));
            assertThat(foreign).as("an identity that is not the cluster's: %s", described(foreign)).isInstanceOf(ScenarioOutcome.Failed.class);
            var accepted = run(kestrel, sidecar, new ConsumerClientBinding(ConsumerClientBinding.Defect.ACCEPTS_EVERY_READ));
            assertThat(accepted).as("a refused Fetch reported as accepted: %s", described(accepted)).isInstanceOf(ScenarioOutcome.Failed.class);
            var nothing = run(kestrel, sidecar, new ConsumerClientBinding(ConsumerClientBinding.Defect.FETCHES_NOTHING));
            assertThat(nothing).as("a Fetch that was never sent leaves no request in the window: %s", described(nothing)).isInstanceOf(ScenarioOutcome.Failed.class);
            var unreported = run(kestrel, sidecar, new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE)));
            assertThat(unreported).as("no receipt: %s", described(unreported)).isInstanceOf(ScenarioOutcome.Invalid.class);
        }
    }

    @Test void aDefinitionThatStatesAnExtentOfAFetchTheApplicationResolvesIsRefusedWhenItIsBuilt() {
        assertThatThrownBy(() -> TopicIdFetchExperiments.applicationResolvedFetch(java.util.OptionalLong.of(3)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("v16 states no extent");
    }

    @Test void theApplicationNoLongerRefusesTheFetchItFindsTheIdentityForButStillRefusesTheRecipeThatNeedsTheNativePoll() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var request = ExecutionRequest.of(TopicIdFetchExperiments.applicationResolvedFetch()).on(target(sidecar)).policy(JUDGED).operations(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE));
            assertThat(kestrel.scenarios().preflight(request).canProceed()).as("the Fetch v16 is an operation of the application").isTrue();
            var entry = kestrel.catalogue().instantiate(new studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue.Reference("fetch.triggered-leader-move", "4"), studio.goodlabs.kafka.kestrel.domain.scenario.Arguments.of());
            var refusal = kestrel.scenarios().preflight(ExecutionRequest.of(entry).on(target(sidecar)).policy(JUDGED).operations(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE))).refusalOutcome();
            assertThat(refusal).as("the recipe also performs a native poll of an ungrouped subscription (#359)").isPresent();
            assertThat(((ScenarioOutcome.Unsupported) refusal.get()).detail()).contains("ungrouped subscription");
        }
    }
}
