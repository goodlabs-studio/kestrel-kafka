// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package example.consumer.workflows;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import studio.goodlabs.kafka.kestrel.api.AwaitResult;
import studio.goodlabs.kafka.kestrel.api.RunCondition;
import studio.goodlabs.kafka.kestrel.api.RunEndedException;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;

/**
 * Workflow W7, cancel: cancelling a run ends every wait on it at once and the run ends {@code Cancelled}; cancelling a run that
 * already has a result never rewrites it; and a cancelled run, once terminal, has released the cluster it opened (nothing
 * answers at its endpoint). Runs from the published artifacts only.
 */
@Timeout(300)
class CancelWorkflowTest {

    private static boolean answers(String address) {
        int colon = address.lastIndexOf(':');
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(address.substring(0, colon), Integer.parseInt(address.substring(colon + 1))), 2_000);
            return true;
        } catch (IOException refused) {
            return false;
        }
    }

    @Test
    void cancelNeverRewritesATerminalResultAndCleansUp(@TempDir Path cache) throws Exception {
        try (var kestrel = RecipeClient.kestrel(cache)) {
            // A running run: every wait ends at once, the run ends Cancelled, and what it opened is gone once it is closed.
            try (var run = RecipeClient.start(kestrel, cache)) {
                String opened = run.awaitEndpoints(RecipeClient.BOUND).get(0);
                assertThat(answers(opened)).as("the cluster the run opened answers while it runs").isTrue();
                run.cancel();
                assertThat(run.awaitCondition(new RunCondition.CheckpointArrived("ready"), RecipeClient.BOUND).kind()).isEqualTo(AwaitResult.Kind.CANCELLED);
                assertThatThrownBy(() -> run.arriveAndAwaitResume("ready", RecipeClient.BOUND)).isInstanceOf(RunEndedException.class);
                assertThat(run.await(RecipeClient.BOUND).scenario().outcome()).isInstanceOf(ScenarioOutcome.Cancelled.class);
                // A run is terminal only after its own cleanup, so no wait follows: the cluster is already released.
                assertThat(answers(opened)).as("a terminal cancelled run has released its cluster: %s", opened).isFalse();
            }
            // A run with a result: cancelling it, even repeatedly, changes nothing.
            try (var run = RecipeClient.start(kestrel, cache)) {
                RecipeClient.driveToCompletion(run, run.awaitEndpoints(RecipeClient.BOUND).get(0));
                var recorded = run.await(RecipeClient.BOUND);
                assertThat(recorded.scenario().outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
                run.cancel();
                run.cancel();
                assertThat(run.await(RecipeClient.BOUND)).isSameAs(recorded);
                assertThat(run.outcome()).containsSame(recorded);
            }
        }
    }
}
