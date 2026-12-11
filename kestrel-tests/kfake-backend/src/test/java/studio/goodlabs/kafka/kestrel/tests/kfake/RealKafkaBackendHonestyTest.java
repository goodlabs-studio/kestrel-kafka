// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.backends.kafka.RealKafkaBackendProvider;
import studio.goodlabs.kafka.kestrel.contract.HonestyCheck;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.conformance.RealKafkaFixture;

/**
 * What can be said of the real Kafka backend without a Docker daemon (RK-02): the honesty of its capability set against the
 * contracts its real-Kafka test class implements, and that what it does not support is refused explicitly, and before any
 * socket, container or thread exists. Nothing here starts a cluster, so it is part of the ordinary build.
 */
class RealKafkaBackendHonestyTest {

    private static final Map<String, String> EXTERNAL = Map.of(
            "bootstrap", "127.0.0.1:1", "witness-bootstrap", "127.0.0.1:2", "interposer-port", "9");

    private static ClusterBackend backend() {
        return new RealKafkaBackendProvider().create(EXTERNAL);
    }

    @Test
    void everyAdvertisedCapabilityHasItsContractAppliedByTheRealKafkaTestClass() {
        assertThat(HonestyCheck.violations(backend(), RealKafkaBackendContractTest.class)).isEmpty();
    }

    @Test
    void whatIsNotAdvertisedIsRefusedByPreflightNamingTheMissingCapabilities() {
        CapabilityId afterApply = new CapabilityId("fault.after-apply-before-response.disconnect.api-0");
        CapabilityId synthetic = new CapabilityId("fault.before-apply.error.api-0.code-6");
        ClusterSpecification spec = new ClusterSpecification(1, java.util.List.of(new TopicSpec("t", 1)), KafkaTarget.of(RealKafkaFixture.MAJOR, RealKafkaFixture.MINOR));

        PreflightResult result = backend().preflight(
                spec, Set.of(new CapabilityRequirement(afterApply), new CapabilityRequirement(synthetic),
                        new CapabilityRequirement(CoreCapabilities.CLUSTER_MUTATION)));

        assertThat(result).isInstanceOfSatisfying(PreflightResult.Unsupported.class, unsupported ->
                assertThat(unsupported.missing()).containsExactlyInAnyOrder(afterApply, synthetic, CoreCapabilities.CLUSTER_MUTATION));
    }

    @Test
    void aMultiBrokerClusterIsRefusedNotApproximated() {
        ClusterSpecification three = new ClusterSpecification(3, java.util.List.of(), KafkaTarget.of(RealKafkaFixture.MAJOR, RealKafkaFixture.MINOR));

        assertThat(backend().preflight(three, Set.of())).isInstanceOf(PreflightResult.Unsupported.class);
        assertThatThrownBy(() -> backend().start(three)).isInstanceOf(BackendError.CapabilityMissing.class);
    }

    @Test
    void anUnknownOptionOrAnImpossibleCombinationIsRefusedWhenTheBackendIsCreated() {
        RealKafkaBackendProvider provider = new RealKafkaBackendProvider();

        assertThatThrownBy(() -> provider.create(Map.of("bootstrap", "a:1", "witness-bootstrap", "b:2", "interposer-port", "9", "typo", "x")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("unknown option 'typo'");
        assertThatThrownBy(() -> provider.create(Map.of("bootstrap", "a:1", "witness-bootstrap", "b:2")))
                .as("an external cluster advertises a fixed interposer address").isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("interposer-port");
        assertThatThrownBy(() -> provider.create(Map.of("provisioner", "nowhere")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("available: [external, managed]");
    }

    @Test
    void anExternalClusterWhoseWitnessIsTheInterposerItselfIsRefusedBeforeAnythingStarts() throws Exception {
        int port;
        try (java.net.ServerSocket probe = new java.net.ServerSocket(0)) {
            port = probe.getLocalPort();
        }
        ClusterBackend backend = new RealKafkaBackendProvider().create(Map.of(
                "bootstrap", "127.0.0.1:1", "witness-bootstrap", "127.0.0.1:" + port, "interposer-port", String.valueOf(port)));

        assertThatThrownBy(() -> backend.start(new ClusterSpecification(1, java.util.List.of(), KafkaTarget.of(RealKafkaFixture.MAJOR, RealKafkaFixture.MINOR))))
                .isInstanceOf(RuntimeException.class).hasMessageContaining("witness must never pass through the fault interposer");
    }
}
