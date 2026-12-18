// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import studio.goodlabs.kafka.kestrel.application.port.in.ClusterOpening;
import studio.goodlabs.kafka.kestrel.application.port.in.ExecuteScenario;
import studio.goodlabs.kafka.kestrel.application.port.in.OpenCluster;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendProvider;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterRequest;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.outcome.ReportStatus;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.api.spi.KestrelBootstrap;

class BackendRegistryTest {

    @Test
    void discoversTheStubThroughServiceLoader() {
        assertThat(BackendRegistry.discover().names()).contains("inmemory-stub");
    }

    @Test
    void unknownBackendNameListsWhatIsAvailable() {
        assertThatThrownBy(() -> BackendRegistry.discover().create("nope", Map.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("nope")
                .hasMessageContaining("inmemory-stub");
    }

    @Test
    void duplicateNamesAreRejected() {
        BackendProvider first = provider("same");
        BackendProvider second = provider("same");

        assertThatThrownBy(() -> BackendRegistry.of(List.of(first, second)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("same");
    }

    @Test
    void wiringConnectsTheApplicationToTheChosenBackend() {
        // The stub advertises nothing, so a scenario that requires a capability is unsupported end to end.
        ExecuteScenario execute = KestrelBootstrap.executeScenarioOn(
                BackendRegistry.discover(), "inmemory-stub", Map.of());

        Scenario needsFaults = new Scenario(
                "needs-faults",
                new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7)),
                Set.of(studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement.of("fault.arming")),
                List.of(),
                // A definition with no assertion is Invalid before any backend is asked; this one is well formed.
                List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.FaultAppliedAssertion(
                        new studio.goodlabs.kafka.kestrel.domain.fault.RuleId("unused"), 0)),
                Duration.ofSeconds(5));

        assertThat(execute.execute(needsFaults).status()).isEqualTo(ReportStatus.UNSUPPORTED);
    }

    @Test
    void openingAClusterThroughTheRegistryNegotiatesAgainstTheChosenBackend() {
        // The stub advertises nothing, so a cluster that needs a capability is refused before it is provisioned.
        OpenCluster open = KestrelBootstrap.openCluster(BackendRegistry.discover(), "inmemory-stub", Map.of());

        ClusterOpening opening = open.open(ClusterRequest.of(
                        new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7)))
                .requiring(studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities.FAULT_ARMING));

        assertThat(opening).isInstanceOf(ClusterOpening.Unsupported.class);
        assertThat(opening.opened()).isEmpty();
    }

    @Test
    void openingAClusterOnAnUnknownBackendFailsWhereTheRegistryIsAsked() {
        assertThatThrownBy(() -> KestrelBootstrap.openCluster(BackendRegistry.discover(), "nope", Map.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("nope");
    }

    private static BackendProvider provider(String name) {
        return new BackendProvider() {
            @Override
            public String name() {
                return name;
            }

            @Override
            public ClusterBackend create(Map<String, String> config) {
                throw new UnsupportedOperationException();
            }
        };
    }
}
