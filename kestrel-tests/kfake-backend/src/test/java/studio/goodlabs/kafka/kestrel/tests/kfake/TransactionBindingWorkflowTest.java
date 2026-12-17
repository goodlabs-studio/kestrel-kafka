// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.KfakeBackendProvider;
import studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutorProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.RunPolicy;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Arguments;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;

/**
 * The consumer-bound qualification of the transaction recipe (#525, S7c outstanding item closed by S14): the team's own ledger, on its own client, is handed
 * {@code transaction.commit-abort-record-visibility} through the public API and is judged on the broker's evidence and on the transitions it reports, the same
 * recipe the managed executor performs. A ledger that begins its transaction without saying so, or that commits what it was told to abort, never passes.
 */
class TransactionBindingWorkflowTest {
    private static final Duration BOUND = Duration.ofMinutes(3);
    private static final RunPolicy JUDGED = RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);
    private static final Catalogue.Reference RECIPE = new Catalogue.Reference(Catalogue.TRANSACTION, "8");

    private static ExecutionTarget target(SidecarProcess sidecar) { return new ExecutionTarget("kfake", Map.of("address", sidecar.address())); }

    /** What each transaction operation of the plan came to, by action: a readable form that two executors of the same plan can be compared on. */
    private static Map<ActionId, String> transitions(studio.goodlabs.kafka.kestrel.domain.assertion.Evidence evidence) {
        var report = evidence.workload(ClientOperationReport.class);
        return report.receipts().stream().filter(r -> !(r instanceof ClientOperationReport.Produced) && !(r instanceof ClientOperationReport.Seeded))
                .collect(Collectors.toMap(ClientOperationReport.Receipt::action, r -> r instanceof ClientOperationReport.Began b ? "began:" + b.completed()
                        : r instanceof ClientOperationReport.Ended e ? (e.commit() ? "committed:" : "aborted:") + e.completed() : "abandoned"));
    }

    @Test void theRecipeIsPassedByTheManagedExecutorAndByTheTeamsOwnLedgerWithTheSameTransitionsReported() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).actorExecutor(new KafkaActorExecutorProvider()).build()) {
            var entry = kestrel.catalogue().instantiate(RECIPE, Arguments.of());
            var managed = kestrel.scenarios().run(ExecutionRequest.of(entry).on(target(sidecar)).policy(JUDGED).managed(KafkaActorExecutorProvider.REFERENCE), BOUND);
            assertThat(managed.scenario().outcome()).as("managed: %s", managed.scenario().outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
            var binding = ExecutionRequest.of(entry).on(target(sidecar)).policy(JUDGED).operations(new LedgerWriterBinding(LedgerWriterBinding.Defect.NONE));
            assertThat(kestrel.scenarios().preflight(binding).canProceed()).as("the ledger declares every operation of the recipe").isTrue();
            var bound = kestrel.scenarios().run(binding, BOUND);
            assertThat(bound.scenario().outcome()).as("bound: %s", bound.scenario().outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
            assertThat(bound.judgedEvidence()).as("a pass rests on independently witnessed evidence").isPresent();
            assertThat(transitions(bound.judgedEvidence().orElseThrow())).as("the same transitions, by action, whoever performed them")
                    .isEqualTo(transitions(managed.judgedEvidence().orElseThrow())).hasSize(4).containsValues("began:true", "committed:true", "aborted:true");
        }
    }

    @Test void aLedgerThatBeginsItsTransactionWithoutSayingSoIsInvalidAndNeverAPassHoweverItsRecordsLookInTheLog() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var entry = kestrel.catalogue().instantiate(RECIPE, Arguments.of());
            var outcome = kestrel.scenarios().run(ExecutionRequest.of(entry).on(target(sidecar)).policy(JUDGED)
                    .operations(new LedgerWriterBinding(LedgerWriterBinding.Defect.BEGINS_LAZILY)), BOUND).scenario().outcome();
            assertThat(outcome).as("%s", outcome).isNotInstanceOf(ScenarioOutcome.Passed.class);
            assertThat(outcome).isInstanceOf(ScenarioOutcome.Invalid.class);
        }
    }

    @Test void aLedgerThatCommitsWhatItWasToldToAbortIsInvalidBecauseItsReceiptIsNotTheTransitionOfThePlan() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var entry = kestrel.catalogue().instantiate(RECIPE, Arguments.of());
            var outcome = kestrel.scenarios().run(ExecutionRequest.of(entry).on(target(sidecar)).policy(JUDGED)
                    .operations(new LedgerWriterBinding(LedgerWriterBinding.Defect.COMMITS_WHAT_IT_WAS_TOLD_TO_ABORT)), BOUND).scenario().outcome();
            assertThat(outcome).as("%s", outcome).isNotInstanceOf(ScenarioOutcome.Passed.class);
            assertThat(outcome).isInstanceOf(ScenarioOutcome.Invalid.class);
        }
    }
}
