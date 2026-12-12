// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import studio.goodlabs.kafka.kestrel.domain.scenario.Arguments;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import studio.goodlabs.kafka.kestrel.adapters.grpc.KfakeBackendProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.ExternalWorkloadBinding;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;

/**
 * W7, resource cleanup: when a cancelled run is terminal, the cluster it opened is released. A run ends only after its own
 * cleanup, so the assertion is made on the terminal state itself, with no wait after it.
 */
@Timeout(180)
class CancelReleasesClusterTest {
    private static final Duration BOUND = Duration.ofSeconds(60);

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
    void aCancelledRunHasReleasedItsClusterWhenItIsTerminal() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            // The consumer's own untyped definition: the run waits for a workload that never starts, so the cancel comes while the cluster is active.
            var definition = studio.goodlabs.kafka.kestrel.api.ScenarioBuilder.named("cancelled-external")
                    .cluster(new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification(2,
                            List.of(new studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec("orders", 1)), studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget.of(3, 7)))
                    .steps(new studio.goodlabs.kafka.kestrel.domain.scenario.Step.StartWorkload(), new studio.goodlabs.kafka.kestrel.domain.scenario.Step.AwaitWorkload())
                    .assertions(new studio.goodlabs.kafka.kestrel.domain.assertion.RequestObservedAssertion(java.util.Optional.empty(), 1))
                    .deadline(java.time.Duration.ofMinutes(3)).buildExternalPortable();
            var binding = ExternalWorkloadBinding.untyped(ClientProfile.declared("apache-kafka-java", Set.of()));
            var target = new ExecutionTarget("kfake", Map.of("address", sidecar.address()));
            try (var run = kestrel.scenarios().startExternal(ExecutionRequest.of(definition).on(target).external(binding))) {
                String opened = run.awaitEndpoints(BOUND).get(0);
                assertThat(answers(opened)).as("the cluster answers while the run is active").isTrue();
                run.cancel();
                var result = run.await(BOUND);
                assertThat(result.scenario().outcome()).isInstanceOf(ScenarioOutcome.Cancelled.class);
                assertThat(answers(opened)).as("a terminal cancelled run has released its cluster: %s", opened).isFalse();
            }
        }
    }
}
