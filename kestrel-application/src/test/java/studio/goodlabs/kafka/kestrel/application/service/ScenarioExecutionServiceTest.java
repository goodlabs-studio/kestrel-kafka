package studio.goodlabs.kafka.kestrel.application.service;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaVersion;
import studio.goodlabs.kafka.kestrel.domain.outcome.ReportStatus;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class ScenarioExecutionServiceTest {

    private static final CapabilityId AFTER_APPLY = new CapabilityId("produce.after-apply-disconnect");

    private final RecordingBackend backend = new RecordingBackend();
    private final AtomicInteger runnerCalls = new AtomicInteger();
    private final ScenarioRunner runner = (scenario, session) -> {
        runnerCalls.incrementAndGet();
        return new ScenarioOutcome.Passed(List.of());
    };
    private final ScenarioExecutionService service = new ScenarioExecutionService(backend, runner);

    private static Scenario scenarioRequiring(CapabilityId... required) {
        return new Scenario(
                "ack-lost",
                new ClusterSpecification(3, List.of(new TopicSpec("orders", 1)), new KafkaVersion(3, 7)),
                Set.of(java.util.Arrays.stream(required)
                        .map(CapabilityRequirement::new)
                        .toArray(CapabilityRequirement[]::new)),
                List.of(),
                List.of(),
                Duration.ofSeconds(30));
    }

    @Test
    void preflightMissIsUnsupportedAndNothingIsProvisioned() {
        backend.preflightResult = new PreflightResult.Unsupported(Set.of(AFTER_APPLY), "no after-apply faults");

        ScenarioOutcome outcome = service.execute(scenarioRequiring(AFTER_APPLY));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class, unsupported -> {
            assertThat(unsupported.stage()).isEqualTo(UnsupportedStage.PREFLIGHT);
            assertThat(unsupported.missing()).containsExactly(AFTER_APPLY);
        });
        assertThat(backend.startCalls).hasValue(0);
        assertThat(backend.armCalls).hasValue(0);
        assertThat(runnerCalls).hasValue(0);
    }

    @Test
    void runtimeMissIsUnsupportedAndTheSessionIsClosedWithoutArming() {
        // Preflight said yes, but the started session does not actually provide the capability.
        backend.sessionCapabilities = BackendCapabilities.none();

        ScenarioOutcome outcome = service.execute(scenarioRequiring(AFTER_APPLY));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class, unsupported -> {
            assertThat(unsupported.stage()).isEqualTo(UnsupportedStage.RUNTIME);
            assertThat(unsupported.missing()).containsExactly(AFTER_APPLY);
        });
        assertThat(backend.startCalls).hasValue(1);
        assertThat(backend.sessionsClosed).hasValue(1);
        assertThat(backend.armCalls).hasValue(0);
        assertThat(runnerCalls).hasValue(0);
    }

    @Test
    void supportedScenarioReachesTheRunnerAndTheSessionIsClosed() {
        backend.sessionCapabilities = BackendCapabilities.of(AFTER_APPLY);

        ScenarioOutcome outcome = service.execute(scenarioRequiring(AFTER_APPLY));

        assertThat(outcome.status()).isEqualTo(ReportStatus.PASSED);
        assertThat(runnerCalls).hasValue(1);
        assertThat(backend.sessionsClosed).hasValue(1);
    }

    @Test
    void sessionIsClosedWhenTheRunnerFails() {
        ScenarioExecutionService failing = new ScenarioExecutionService(backend, (scenario, session) -> {
            throw new BackendError.TransportFailure("connection lost", null);
        });

        ScenarioOutcome outcome = failing.execute(scenarioRequiring());

        assertThat(outcome).isInstanceOf(ScenarioOutcome.InfrastructureError.class);
        assertThat(backend.sessionsClosed).hasValue(1);
    }

    @Test
    void startFailureIsAnInfrastructureErrorNotAPass() {
        backend.startFailure = new BackendError.Timeout("sidecar did not start");

        ScenarioOutcome outcome = service.execute(scenarioRequiring());

        assertThat(outcome).isInstanceOf(ScenarioOutcome.InfrastructureError.class);
        assertThat(outcome.status()).isEqualTo(ReportStatus.ERROR);
        assertThat(runnerCalls).hasValue(0);
    }

    @Test
    void cancellationIsReportedAsCancelled() {
        backend.startFailure = new BackendError.Cancelled("user cancelled");

        assertThat(service.execute(scenarioRequiring()).status()).isEqualTo(ReportStatus.CANCELLED);
    }

    @Test
    void capabilityMissingRaisedByTheBackendIsUnsupportedAtRuntime() {
        backend.startFailure = new BackendError.CapabilityMissing(Set.of(AFTER_APPLY), "cannot do it");

        ScenarioOutcome outcome = service.execute(scenarioRequiring());

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class, unsupported -> {
            assertThat(unsupported.stage()).isEqualTo(UnsupportedStage.RUNTIME);
            assertThat(unsupported.missing()).containsExactly(AFTER_APPLY);
        });
    }
}
