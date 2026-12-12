// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;
import studio.goodlabs.kafka.kestrel.adapters.grpc.KfakeBackendProvider;
import studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutorProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.RunPolicy;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;

/**
 * S7c on kfake: the typed successor of every legacy phase recipe is admitted by the managed Java executor and Passed on judged evidence, as the
 * recipe it replaces was on the consumer's own client. The inventory is derived from the registry (the successors of the registered legacy phase
 * recipes), so a recipe added later with a successor is run without editing this class.
 */
class PhaseSuccessorKfakeTest {
    private static SidecarProcess sidecar;
    private static final Duration RUN = Duration.ofMinutes(5);

    @BeforeAll static void startSidecar() { sidecar = new SidecarProcess(0); }
    @AfterAll static void stopSidecar() { if (sidecar != null) sidecar.close(); }

    @TestFactory Stream<DynamicTest> everySuccessorOfALegacyPhaseRecipeIsAdmittedAndPassedOnKfake() {
        var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
        var kestrel = Kestrel.builder().sharedRegistry(registry).actorExecutor(new KafkaActorExecutorProvider()).build();
        var target = new ExecutionTarget("kfake", Map.of("address", sidecar.address()));
        var policy = RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);
        var successors = kestrel.catalogue().listDescriptors().stream().filter(d -> d.workloadForm() == Catalogue.WorkloadForm.LEGACY_PHASES)
                .map(d -> Catalogue.successorOf(d.reference()).orElseThrow()).distinct().toList();
        var tests = successors.stream().map(reference -> DynamicTest.dynamicTest(ManagedQualification.label(reference), () -> {
            var established = ManagedQualification.establish(kestrel, reference, target, policy, KafkaActorExecutorProvider.REFERENCE, RUN);
            assertThat(established.blocker()).as("the managed executor admits the successor").isEmpty();
        }));
        var close = DynamicTest.dynamicTest("close", () -> { kestrel.close(); registry.close(); });
        return Stream.concat(tests, Stream.of(close));
    }
}
