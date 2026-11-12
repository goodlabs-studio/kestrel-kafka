package studio.goodlabs.kafka.kestrel.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import studio.goodlabs.kafka.kestrel.application.port.in.ExecuteScenario;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendProvider;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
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
                BackendRegistry.discover(),
                "inmemory-stub",
                Map.of(),
                (scenario, session) -> new ScenarioOutcome.Passed(List.of()));

        Scenario needsFaults = new Scenario(
                "needs-faults",
                new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7)),
                Set.of(studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement.of("fault.arming")),
                List.of(),
                List.of(),
                Duration.ofSeconds(5));

        assertThat(execute.execute(needsFaults).status()).isEqualTo(ReportStatus.UNSUPPORTED);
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
