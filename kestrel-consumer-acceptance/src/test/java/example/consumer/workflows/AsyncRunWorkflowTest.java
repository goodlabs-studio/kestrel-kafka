// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package example.consumer.workflows;

import studio.goodlabs.kafka.kestrel.domain.scenario.Arguments;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import studio.goodlabs.kafka.kestrel.api.AwaitResult;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.ExternalRun;
import studio.goodlabs.kafka.kestrel.api.ExternalWorkloadBinding;
import studio.goodlabs.kafka.kestrel.api.RunCondition;
import studio.goodlabs.kafka.kestrel.api.RunEndedException;
import studio.goodlabs.kafka.kestrel.api.RunEvent;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorBinding;

/**
 * Workflow W6, async: a consumer that drives an external run waits for the run's endpoints and for the resume of each checkpoint
 * with the run's own bounded waits, and learns that the run ended first from the same wait. It owns no wait loop, never polls and
 * never sleeps. Runs from the published artifacts only.
 */
@Timeout(300)
class AsyncRunWorkflowTest {

    @Test
    void endpointsAndCheckpointsAreAwaitedWithoutPolling(@TempDir Path cache) throws Exception {
        try (var kestrel = RecipeClient.kestrel(cache); var run = RecipeClient.start(kestrel, cache)) {
            var bootstrap = run.awaitEndpoints(RecipeClient.BOUND).get(0);
            assertThat(run.checkpoints()).containsExactly("ready", "baseline", "retried");

            RecipeClient.driveToCompletion(run, bootstrap);

            assertThat(run.await(RecipeClient.BOUND).scenario().outcome())
                    .isInstanceOfSatisfying(ScenarioOutcome.Passed.class, passed ->
                            assertThat(passed.assertions()).allMatch(AssertionResult::passed));
            // The run recorded what the consumer waited on, in the order it happened, with the terminal event last.
            List<RunEvent> events = run.events().after(0);
            assertThat(events.get(events.size() - 1)).isInstanceOf(RunEvent.Terminal.class);
            var story = events.stream().map(event -> event.getClass().getSimpleName()
                    + (event instanceof RunEvent.CheckpointResumed resumed ? ":" + resumed.checkpoint() : "")).toList();
            assertThat(story).containsSubsequence("EndpointsPublished", "CheckpointResumed:ready", "CheckpointResumed:baseline",
                    "CheckpointResumed:retried", "CompletionAccepted", "Terminal");
            assertThat(run.awaitCondition(new RunCondition.Terminal(), RecipeClient.BOUND).kind()).isEqualTo(AwaitResult.Kind.SATISFIED);
        }
    }

    @Test
    void aRunThatEndsBeforeItsEndpointsReturnsItsResultInsteadOfWaitingOutTheBound(@TempDir Path cache) throws Exception {
        try (var kestrel = RecipeClient.kestrel(cache)) {
            var entry = kestrel.catalogue().instantiate(RecipeClient.RECIPE, Arguments.of("topic", "orders", "prefix", "example-"));
            // A typed binding on a recipe with no typed plan is refused as Invalid before any cluster exists.
            var binding = ExternalWorkloadBinding.actors(ClientProfile.declared("apache-kafka-java:3.9.2", java.util.Set.of()),
                    new ActorBinding("no-such-adapter", List.of()));
            try (ExternalRun run = kestrel.scenarios().startExternal(ExecutionRequest.of(entry).on(RecipeClient.target(cache)).external(binding))) {
                assertThatThrownBy(() -> run.awaitEndpoints(RecipeClient.BOUND)).isInstanceOfSatisfying(RunEndedException.class, ended -> {
                    assertThat(ended.kind()).isEqualTo(AwaitResult.Kind.TERMINAL_FIRST);
                    assertThat(ended.result().orElseThrow().scenario().outcome()).isInstanceOf(ScenarioOutcome.Invalid.class);
                });
                assertThatThrownBy(() -> run.arriveAndAwaitResume("ready", RecipeClient.BOUND)).isInstanceOf(RunEndedException.class);
                assertThat(run.awaitCondition(new RunCondition.CheckpointResumed("ready"), RecipeClient.BOUND).kind())
                        .isEqualTo(AwaitResult.Kind.TERMINAL_FIRST);
            }
        }
    }
}
