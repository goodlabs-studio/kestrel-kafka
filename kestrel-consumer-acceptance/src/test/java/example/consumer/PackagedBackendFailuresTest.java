// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package example.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import studio.goodlabs.kafka.kestrel.adapters.junit5.KestrelTest;
import studio.goodlabs.kafka.kestrel.adapters.junit5.ScenarioInfrastructureException;
import studio.goodlabs.kafka.kestrel.adapters.junit5.ScenarioNotVerifiedError;
import studio.goodlabs.kafka.kestrel.adapters.junit5.Scenarios;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterOpening;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterRequest;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.WorkloadContract;

/**
 * What goes wrong with the backend or the scenario, as a consumer of the published artifacts meets it: each is
 * a failure with a reason, found before a scenario could pass, and never a pass (ADR-0008, E; #32).
 */
@Timeout(300)
class PackagedBackendFailuresTest {

    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(3, 7));

    /** A well formed scenario that needs a backend: the failure under test is the backend's, not the definition's. */
    private static Scenario needsABackend() {
        return new Scenario("needs-a-backend", SPEC, Set.of(), List.of(),
                List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.RequestObservedAssertion(java.util.Optional.empty(), 1)),
                Duration.ofSeconds(5));
    }

    /** The request of a definition that needs a backend and declares no workload. */
    private static ExecutionRequest.Hosted<WorkloadObservations> unbound(Scenarios scenarios) {
        return ExecutionRequest.of(new PortableScenario(needsABackend(), new WorkloadContract.None()))
                .on(scenarios.target())
                .unbound();
    }

    /** A definition that declares a workload and a request that binds none: mis-defined, so the engine says it is invalid. */
    private static ExecutionRequest.Hosted<WorkloadObservations> declaresAWorkloadNobodyBinds(Scenarios scenarios) {
        return ExecutionRequest.of(new PortableScenario(needsABackend(), new WorkloadContract.Untyped()))
                .on(scenarios.target())
                .unbound();
    }

    @Test
    @KestrelTest(backend = "kfake", options = {"executable=/no/such/directory/kestrel-kfake"})
    void aMissingExecutableIsAnInfrastructureFailureThatSaysWhichOne(Scenarios scenarios) {
        ScenarioInfrastructureException failure =
                assertThrows(ScenarioInfrastructureException.class, () -> scenarios.run(unbound(scenarios)));

        assertThat(failure.result().outcome()).isInstanceOf(ScenarioOutcome.InfrastructureError.class);
        assertThat(failure).hasMessageContaining("kestrel-kfake");
    }

    @Test
    @KestrelTest(backend = "kfake", options = {"address=127.0.0.1:1"})
    void aSidecarThatIsNotThereIsAnInfrastructureFailureNotASkip(Scenarios scenarios) {
        ScenarioInfrastructureException failure =
                assertThrows(ScenarioInfrastructureException.class, () -> scenarios.run(unbound(scenarios)));

        assertThat(failure.result().outcome()).isInstanceOf(ScenarioOutcome.InfrastructureError.class);
        assertThat(failure).hasMessageContaining("negotiating the control protocol failed");
    }

    @Test
    @KestrelTest(backend = "kfake")
    void aMisDefinedScenarioIsInvalidAndNeverPasses(Scenarios scenarios) {
        ScenarioNotVerifiedError failure = assertThrows(ScenarioNotVerifiedError.class, () -> scenarios.run(declaresAWorkloadNobodyBinds(scenarios)));

        assertThat(failure.result().outcome()).isInstanceOf(ScenarioOutcome.Invalid.class);
        assertThat(failure).hasMessageContaining("is invalid");
    }

    @Test
    void aPackagedExecutableThatWasTamperedWithInTheCacheIsNeverRunAndTheVerifiedOneIsRestored(@TempDir Path cache)
            throws Exception {
        try (BackendRegistry registry = BackendRegistry.discover()) {
            assertThat(open(registry, cache)).isInstanceOf(ClusterOpening.Opened.class);
        }
        Path cached = executableIn(cache);
        String verified = sha256(cached);
        Files.write(cached, new byte[] {0x7f, 0x45, 0x4c, 0x46, 0, 0, 0}); // what a corrupted file looks like
        assertThat(sha256(cached)).isNotEqualTo(verified);

        try (BackendRegistry registry = BackendRegistry.discover()) {
            ClusterOpening opening = open(registry, cache);
            assertThat(opening).as("a tampered copy is replaced by the verified one, not run").isInstanceOf(ClusterOpening.Opened.class);
        }
        assertThat(sha256(executableIn(cache))).as("the cache holds the executable the artifact carries again").isEqualTo(verified);
    }

    /** Opens a cluster through the facade, which owns the handle: it is closed with the facade, on every exit path. */
    private static ClusterOpening open(BackendRegistry registry, Path cache) {
        try (Kestrel kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            return kestrel.clusters().tryOpen(ClusterRequest.of(SPEC), new ExecutionTarget("kfake", Map.of("cache-dir", cache.toString())));
        }
    }

    private static Path executableIn(Path cache) throws IOException {
        try (Stream<Path> files = Files.walk(cache)) {
            return files.filter(Files::isRegularFile).filter(p -> p.getFileName().toString().startsWith("kestrel-kfake")).findFirst()
                    .orElseThrow(() -> new AssertionError("nothing was extracted into " + cache));
        }
    }

    private static String sha256(Path file) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(file)));
    }
}
