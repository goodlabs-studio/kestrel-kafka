// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.KfakeBackendProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutationResult;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterRequest;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;

/**
 * The result-bearing direct mutation against the real kfake sidecar through the real gRPC adapter and the real handle guard: the
 * identity the add actually allocated (zero included), an applied effect only for kinds with a result contract, a refusal before
 * any change for the rest, and the same conflict guard as the plain mutation.
 */
class MutationResultTest {
    private static ClusterRequest twoBrokers() {
        return ClusterRequest.of(new ClusterSpecification(2, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(3, 7)));
    }

    @Test void anAddedBrokerReportsTheIdentityItAllocatedAndBrokerZeroIsPreserved() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var target = new ExecutionTarget("kfake", Map.of("address", sidecar.address()));
            var handle = kestrel.clusters().open(twoBrokers(), target);
            var mutations = handle.mutations();
            assertThat(mutations.executeWithResult(new ClusterMutation.AddBroker(OptionalInt.empty(), false)))
                    .isEqualTo(new ClusterMutationResult.BrokerAdded(new BrokerId(2)));
            mutations.execute(new ClusterMutation.RemoveBroker(new BrokerId(0)));
            assertThat(mutations.executeWithResult(new ClusterMutation.AddBroker(OptionalInt.of(0), false)))
                    .as("zero is a real broker identity, not an absent one").isEqualTo(new ClusterMutationResult.BrokerAdded(new BrokerId(0)));
            assertThat(mutations.executeWithResult(new ClusterMutation.CreateTopic(new TopicSpec("extra", 1))))
                    .isEqualTo(new ClusterMutationResult.Applied("create-topic"));
            assertThat(mutations.executeWithResult(new ClusterMutation.DeleteTopic("extra")))
                    .isEqualTo(new ClusterMutationResult.Applied("delete-topic"));
        }
    }

    @Test void aKindWithoutAResultContractIsRefusedBeforeAnyChangeAndTheClusterIsUnaffected() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var handle = kestrel.clusters().open(twoBrokers(), new ExecutionTarget("kfake", Map.of("address", sidecar.address())));
            assertThatThrownBy(() -> handle.mutations().executeWithResult(new ClusterMutation.CompactLogs()))
                    .isInstanceOfSatisfying(BackendError.CapabilityMissing.class, e ->
                            assertThat(e.missing()).extracting(id -> id.value()).containsExactly("cluster.mutation.result.compact-logs"));
            // Nothing was sent, so the same mutation is accepted, and no conflict boundary was recorded.
            handle.mutations().execute(new ClusterMutation.CompactLogs());
            // A result is not a witness: the removal's effect is independently refused when repeated.
            handle.mutations().execute(new ClusterMutation.RemoveBroker(new BrokerId(1)));
            assertThatThrownBy(() -> handle.mutations().executeWithResult(new ClusterMutation.RemoveBroker(new BrokerId(1))))
                    .isInstanceOf(BackendError.class);
        }
    }
}
