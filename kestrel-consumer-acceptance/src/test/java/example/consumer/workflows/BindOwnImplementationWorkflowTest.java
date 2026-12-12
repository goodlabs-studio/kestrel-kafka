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
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Arguments;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;

/**
 * Workflow W2 and W2b (a recipe that was once a list of phases, now bound like every other), bind my implementation, from the published artifacts only: the consumer supplies the operations its own publisher
 * performs and KESTREL invokes them in the experiment's sequence and judges the Kafka obligations. The binding below the test names no recipe: the
 * experiment is chosen by the request, and the sequence, the pauses and what to read back are KESTREL's.
 */
@Timeout(600)
class BindOwnImplementationWorkflowTest {
    private static final Catalogue.Reference LOST_RESPONSE = new Catalogue.Reference("produce.before-apply-disconnect-idempotent", "3");
    private static final Catalogue.Reference HELD_HEAD = new Catalogue.Reference("produce.held-head-pipeline", "3");
    private static final Catalogue.Reference LOST_ACKNOWLEDGEMENT = new Catalogue.Reference("produce.after-apply-response-loss-retry", "10");
    private static final Duration BOUND = Duration.ofMinutes(5);

    private static ExecutionTarget target(Path cache) { return new ExecutionTarget("kfake", Map.of("cache-dir", cache.toString())); }

    @Test
    void aConsumerBindingIsInvokedByKestrelAndADefectiveOneFails(@TempDir Path cache) throws Exception {
        try (Kestrel kestrel = Kestrel.builder().defaultTarget(target(cache)).build()) {
            // --8<-- [start:bind-implementation]
            var entry = kestrel.catalogue().instantiate(LOST_RESPONSE, Arguments.of("topic", "orders"));
            var request = ExecutionRequest.of(entry).on(target(cache)).operations(new OrderPublisherBinding(true));
            var result = kestrel.scenarios().run(request, BOUND);
            Kestrel.assertPassed(result.scenario());
            // --8<-- [end:bind-implementation]

            // A publisher that never retries is judged on KESTREL's witnesses, not on what the binding says it did.
            var defective = kestrel.scenarios().run(ExecutionRequest.of(entry).on(target(cache)).operations(new OrderPublisherBinding(false)), BOUND);
            assertThat(defective.scenario().outcome()).isInstanceOfSatisfying(ScenarioOutcome.Failed.class,
                    failed -> assertThat(failed.assertions()).anyMatch(assertion -> !assertion.passed()));
        }
    }

    @Test
    void oneBindingServesAnotherExperimentWithoutChange(@TempDir Path cache) throws Exception {
        try (Kestrel kestrel = Kestrel.builder().defaultTarget(target(cache)).build()) {
            // The same class, a different experiment with other operations, other pauses and a held acknowledgement: only the request changed.
            var entry = kestrel.catalogue().instantiate(HELD_HEAD, Arguments.of("topic", "orders"));
            var result = kestrel.scenarios().run(ExecutionRequest.of(entry).on(target(cache)).operations(new OrderPublisherBinding(true)), BOUND);
            assertThat(result.scenario().outcome()).isInstanceOfSatisfying(ScenarioOutcome.Passed.class,
                    passed -> assertThat(passed.assertions()).allMatch(AssertionResult::passed));
        }
    }

    @Test
    void theLostAcknowledgementRecipeIsBoundLikeEveryOtherExperimentAndADefectivePublisherFailsIt(@TempDir Path cache) throws Exception {
        try (Kestrel kestrel = Kestrel.builder().defaultTarget(target(cache)).build()) {
            // --8<-- [start:bind-recipe]
            var entry = kestrel.catalogue().instantiate(LOST_ACKNOWLEDGEMENT, Arguments.of("topic", "orders", "prefix", "example-"));
            var result = kestrel.scenarios().run(ExecutionRequest.of(entry).on(target(cache)).operations(new OrderPublisherBinding(true)), BOUND);
            Kestrel.assertPassed(result.scenario());
            // --8<-- [end:bind-recipe]
            assertThat(result.report()).as("the reads the binding reported are judged against the readbacks the plan declares").isPresent();

            // The publisher that never retries is judged on KESTREL's witnesses (the retry identity of the lost acknowledgement), not on its own word.
            var defective = kestrel.scenarios().run(ExecutionRequest.of(entry).on(target(cache)).operations(new OrderPublisherBinding(false)), BOUND);
            assertThat(defective.scenario().outcome()).isInstanceOfSatisfying(ScenarioOutcome.Failed.class,
                    failed -> assertThat(failed.assertions()).filteredOn(assertion -> !assertion.passed())
                            .extracting(AssertionResult::assertion).anyMatch(name -> name.contains("retry identity")));
        }
    }
}
