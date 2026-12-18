// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package example.consumer.workflows;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.Preflight;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.Arguments;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;

/**
 * Workflow W9, a binding that cannot or does not do what the experiment needs, from the published artifacts only. A binding that does not
 * declare an operation is refused at preflight with nothing provisioned; one that omits a required receipt is {@code Invalid}; one whose
 * report contradicts what the broker recorded is {@code Failed} on KESTREL's own witnesses; one that fails is an {@code InfrastructureError}.
 * None of them passes, and none of them is told what the experiment expects.
 */
@Timeout(600)
class MissingObservationsWorkflowTest {
    private static final Catalogue.Reference LOST_RESPONSE = new Catalogue.Reference("produce.before-apply-disconnect-idempotent", "5");
    private static final Catalogue.Reference TRANSACTION = new Catalogue.Reference("transaction.end-commit-response-loss", "6");
    private static final Duration BOUND = Duration.ofMinutes(5);

    private static ExecutionTarget target(Path cache) { return new ExecutionTarget("kfake", Map.of("cache-dir", cache.toString())); }

    @Test
    void aBindingThatDoesNotDeclareAnOperationIsUnsupportedAtPreflightAndNothingIsProvisioned(@TempDir Path cache) throws Exception {
        try (Kestrel kestrel = Kestrel.builder().defaultTarget(target(cache)).build()) {
            var entry = kestrel.catalogue().instantiate(LOST_RESPONSE, Arguments.of("topic", "orders"));
            var binding = Sabotaged.withoutOperation(new OrderPublisherBinding(true), ActorWorkload.Produce.class);
            var preflight = kestrel.scenarios().preflight(ExecutionRequest.of(entry).on(target(cache)).operations(binding));
            assertThat(preflight.refusalOutcome()).containsInstanceOf(ScenarioOutcome.Unsupported.class);
            assertThat(preflight.executor().status()).isEqualTo(Preflight.Status.REFUSED);
            assertThat(preflight.executor().diagnostics()).singleElement().satisfies(diagnostic -> {
                assertThat(diagnostic.code()).isEqualTo("executor.unsupported");
                assertThat(diagnostic.message()).contains("Produce");
            });
            try (var run = kestrel.scenarios().start(ExecutionRequest.of(entry).on(target(cache)).operations(binding))) {
                var outcome = run.await(BOUND).scenario().outcome();
                assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class, unsupported -> assertThat(unsupported.stage()).isEqualTo(UnsupportedStage.PREFLIGHT));
                assertThat(run.provenance().implementationVersion()).as("no backend was ever created").isEmpty();
            }
        }
    }

    @Test
    void anExperimentWithOperationsTheBindingNeverPerformsIsUnsupportedAtPreflight(@TempDir Path cache) throws Exception {
        try (Kestrel kestrel = Kestrel.builder().defaultTarget(target(cache)).build()) {
            var entry = kestrel.catalogue().instantiate(TRANSACTION, Arguments.of("topic", "orders"));
            var preflight = kestrel.scenarios().preflight(ExecutionRequest.of(entry).on(target(cache)).operations(new OrderPublisherBinding(true)));
            assertThat(preflight.refusalOutcome()).containsInstanceOf(ScenarioOutcome.Unsupported.class);
            assertThat(preflight.executor().diagnostics().get(0).message()).contains("BeginTransaction", "EndTransaction");
        }
    }

    @Test
    void aBindingThatReturnsNoReceiptForTheReadbackIsInvalid(@TempDir Path cache) throws Exception {
        try (Kestrel kestrel = Kestrel.builder().defaultTarget(target(cache)).build()) {
            var entry = kestrel.catalogue().instantiate(LOST_RESPONSE, Arguments.of("topic", "orders"));
            var result = kestrel.scenarios().run(ExecutionRequest.of(entry).on(target(cache))
                    .operations(Sabotaged.returningNoReceipt(new OrderPublisherBinding(true))), BOUND);
            assertThat(result.scenario().outcome()).isInstanceOf(ScenarioOutcome.Invalid.class);
        }
    }

    @Test
    void aBindingThatReportsWhatItNeverReadIsFailedOnKestrelsOwnJudgment(@TempDir Path cache) throws Exception {
        try (Kestrel kestrel = Kestrel.builder().defaultTarget(target(cache)).build()) {
            var entry = kestrel.catalogue().instantiate(LOST_RESPONSE, Arguments.of("topic", "orders"));
            var result = kestrel.scenarios().run(ExecutionRequest.of(entry).on(target(cache))
                    .operations(Sabotaged.reportingARecordItNeverRead(new OrderPublisherBinding(true))), BOUND);
            assertThat(result.scenario().outcome()).isInstanceOf(ScenarioOutcome.Failed.class);
        }
    }

    @Test
    void aBindingThatFailsIsAnInfrastructureErrorNamingTheCause(@TempDir Path cache) throws Exception {
        try (Kestrel kestrel = Kestrel.builder().defaultTarget(target(cache)).build()) {
            var entry = kestrel.catalogue().instantiate(LOST_RESPONSE, Arguments.of("topic", "orders"));
            var result = kestrel.scenarios().run(ExecutionRequest.of(entry).on(target(cache))
                    .operations(Sabotaged.failingToSend(new OrderPublisherBinding(true))), BOUND);
            assertThat(result.scenario().outcome()).isInstanceOfSatisfying(ScenarioOutcome.InfrastructureError.class,
                    error -> assertThat(error.toString()).contains("the publisher could not send"));
        }
    }
}
