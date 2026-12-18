// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package example.consumer.workflows;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import studio.goodlabs.kafka.kestrel.api.ExternalRun;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;

/**
 * Workflow W2x, the external lane (the advanced escape hatch), from the published artifacts only: the consumer owns the sequence, drives its own
 * client against the endpoint the run opened, pauses and resumes at the checkpoints the definition declares and completes the run, and KESTREL
 * judges the traffic it observed itself. The same lane judges a consumer that stops short: a claim by the consumer never makes a run pass.
 */
@Timeout(600)
class ExternalLaneWorkflowTest {

    @Test
    void aConsumerThatOwnsTheLaneIsJudgedOnWhatKestrelObserved(@TempDir Path cache) throws Exception {
        try (var kestrel = RecipeClient.kestrel(cache)) {
            try (var run = RecipeClient.start(kestrel, cache)) {
                RecipeClient.driveToCompletion(run, run.awaitEndpoints(RecipeClient.BOUND).get(0));
                assertThat(run.await(RecipeClient.BOUND).scenario().outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
            }
        }
    }

    @Test
    void aConsumerThatStopsShortOfTheDeclaredTrafficFailsOnTheObservation(@TempDir Path cache) throws Exception {
        try (var kestrel = RecipeClient.kestrel(cache)) {
            try (var run = RecipeClient.start(kestrel, cache)) {
                // Completes without having sent the three acknowledged records the definition requires KESTREL to observe.
                run.awaitEndpoints(RecipeClient.BOUND);
                run.arriveAndAwaitResume("ready", RecipeClient.BOUND);
                run.arriveAndAwaitResume("baseline", RecipeClient.BOUND);
                run.arriveAndAwaitResume("retried", RecipeClient.BOUND);
                run.complete(new ExternalRun.Bare());
                assertThat(run.await(RecipeClient.BOUND).scenario().outcome()).as("its own completion is a claim, not evidence").isInstanceOf(ScenarioOutcome.Failed.class);
            }
        }
    }
}
