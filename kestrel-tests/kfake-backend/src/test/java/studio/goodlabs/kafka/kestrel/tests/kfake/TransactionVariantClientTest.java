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
 * Operation-family qualification of ProduceAttempt, CommitAttempt and AbandonTransaction through the team's consumer application (#615). ObserveProducerIdentity
 * is refused by name: the public clients expose neither producer id nor epoch. Negative controls remove receipts or report a successful commit where a refusal was
 * required.
 */
class TransactionVariantClientTest {
    private static final Duration BOUND = Duration.ofMinutes(5);
    private static final RunPolicy JUDGED = RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);

    private static ExecutionTarget target(SidecarProcess sidecar) { return new ExecutionTarget("kfake", Map.of("address", sidecar.address())); }

    private static String described(ScenarioOutcome outcome) {
        return outcome instanceof ScenarioOutcome.Failed f ? f.assertions().stream().filter(x -> !x.passed()).map(x -> x.assertion() + ": " + x.detail()).toList().toString()
                : outcome instanceof ScenarioOutcome.Unsupported u ? u.detail() : outcome.toString();
    }

    private static ScenarioOutcome run(Kestrel kestrel, SidecarProcess sidecar, PortableScenario definition, OperationBinding binding) throws Exception {
        return kestrel.scenarios().run(ExecutionRequest.of(definition).on(target(sidecar)).policy(JUDGED).operations(binding), BOUND).scenario().outcome();
    }

    @Test void anApplicationThatPerformsAProduceAttemptIsJudgedOnTheAttemptItReported() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var honest = run(kestrel, sidecar, TransactionVariantExperiments.produceAttempt(), new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE));
            assertThat(honest).as("produce attempt: %s", described(honest)).isInstanceOf(ScenarioOutcome.Passed.class);
            var unreported = run(kestrel, sidecar, TransactionVariantExperiments.produceAttempt(), new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE)));
            assertThat(unreported).as("no receipt: %s", described(unreported)).isInstanceOf(ScenarioOutcome.Invalid.class);
        }
    }

    @Test void anApplicationThatPerformsAProduceAttemptInsideATransactionIsJudgedOnThatAttemptAndTheCommit() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var honest = run(kestrel, sidecar, TransactionVariantExperiments.produceAttemptInTransaction(), new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE));
            assertThat(honest).as("produce attempt in transaction: %s", described(honest)).isInstanceOf(ScenarioOutcome.Passed.class);
        }
    }

    @Test void anApplicationThatCommitsByCommitAttemptAndOneThatSeesARefusedCommitThenAbandonsAreJudgedOnWhatTheyReported() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var succeeded = run(kestrel, sidecar, TransactionVariantExperiments.commitAttemptSucceeded(), new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE));
            assertThat(succeeded).as("commit attempt succeeded: %s", described(succeeded)).isInstanceOf(ScenarioOutcome.Passed.class);
            var refused = run(kestrel, sidecar, TransactionVariantExperiments.commitAttemptRefusedThenAbandoned(), new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE));
            assertThat(refused).as("commit attempt refused then abandoned: %s", described(refused)).isInstanceOf(ScenarioOutcome.Passed.class);
            var unreported = run(kestrel, sidecar, TransactionVariantExperiments.commitAttemptSucceeded(), new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE)));
            assertThat(unreported).as("no receipt of a commit attempt: %s", described(unreported)).isInstanceOf(ScenarioOutcome.Invalid.class);
        }
    }

    @Test void anApplicationThatAbandonsATransactionWithAnAbortAttemptIsJudgedOnTheAbandonmentItReported() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var honest = run(kestrel, sidecar, TransactionVariantExperiments.abandonWithAbort(), new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE));
            assertThat(honest).as("abandon with abort: %s", described(honest)).isInstanceOf(ScenarioOutcome.Passed.class);
            var unreported = run(kestrel, sidecar, TransactionVariantExperiments.abandonWithAbort(), new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE)));
            assertThat(unreported).as("no abandon receipt: %s", described(unreported)).isInstanceOf(ScenarioOutcome.Invalid.class);
        }
    }

    @Test void anApplicationRefusesObserveProducerIdentityByNameBeforeAnyEffect() throws Exception {
        var binding = new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE);
        assertThat(binding.capabilities().operations())
                .as("ObserveProducerIdentity is not declared: the public clients expose neither producer id nor epoch")
                .doesNotContain(studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.ObserveProducerIdentity.class);
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            // any recipe that needs the observation is refused before execution (this catalogue revision also declares maxInflight)
            var entry = kestrel.catalogue().instantiate(new studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue.Reference("transaction.native-produce-identity", "5"),
                    studio.goodlabs.kafka.kestrel.domain.scenario.Arguments.of());
            assertThat(kestrel.scenarios().preflight(ExecutionRequest.of(entry).on(target(sidecar)).policy(JUDGED).operations(binding)).refusalOutcome())
                    .as("a plan that needs ObserveProducerIdentity is refused before execution").isPresent();
        }
    }
}
