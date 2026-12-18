// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package example.consumer;

import studio.goodlabs.kafka.kestrel.domain.scenario.Arguments;
import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Comparator;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutorProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.RunPolicy;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;

/**
 * A catalogue experiment reused from a project that sees only the published artifacts, with the managed executor
 * (kestrel-kafka-actors) supplying the workload: select the scenario, bind its parameters, name the target and the executor,
 * run it and read the verdict. The consumer writes no workload, no checkpoint protocol, no readback and no oracle.
 *
 * <p>A plan the executor cannot honour is refused before any cluster is provisioned, and a refusal is never a pass.
 */
@Timeout(300)
class PackagedManagedCatalogueTest {

    private static final String LOST_RESPONSE = "produce.before-apply-disconnect-idempotent";

    private static Kestrel kestrel(Path sidecarCache) {
        return Kestrel.builder()
                .defaultTarget(new ExecutionTarget("kfake", Map.of("cache-dir", sidecarCache.toString())))
                // The executor is optional and is never discovered: the consumer registers it.
                .actorExecutor(new KafkaActorExecutorProvider())
                .build();
    }

    private static Catalogue.Reference latest(Kestrel kestrel, String id) {
        return kestrel.catalogue().descriptors().stream()
                .map(Catalogue.Descriptor::reference)
                .filter(reference -> reference.id().equals(id))
                .max(Comparator.comparingInt(reference -> Integer.parseInt(reference.revision())))
                .orElseThrow();
    }

    // --8<-- [start:managed-catalogue-run]
    @Test
    void aCatalogueExperimentRunsWithTheManagedExecutorAndNoWorkloadCodeOfTheConsumer(@TempDir Path cache) throws Exception {
        try (Kestrel kestrel = kestrel(cache)) {
            // Select the scenario and bind its parameters. Nothing is provisioned.
            Catalogue.Entry entry = kestrel.catalogue().instantiate(latest(kestrel, LOST_RESPONSE), Arguments.of("topic", "orders"));

            // Name the target and the executor, and preflight the complete plan: admitted, not yet run.
            var request = ExecutionRequest.of(entry)
                    .on(new ExecutionTarget("kfake", Map.of("cache-dir", cache.toString())))
                    .policy(RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE))
                    .managed(KafkaActorExecutorProvider.REFERENCE);
            assertThat(kestrel.scenarios().executors()).hasSize(1);
            assertThat(kestrel.scenarios().preflight(request).canProceed()).isTrue();

            // Run it and read the verdict. Only Passed is success.
            try (var run = kestrel.scenarios().start(request)) {
                var result = run.await(Duration.ofMinutes(4));
                Kestrel.assertPassed(result.scenario());
                // The verdict rests on evidence the engine witnessed, and the provenance says exactly what ran.
                assertThat(result.judgedEvidence()).isPresent();
                assertThat(run.provenance().definitionName()).isEqualTo(entry.id());
                assertThat(run.provenance().revision()).contains(entry.revision());
                assertThat(run.provenance().managedExecutor().orElseThrow().reference())
                        .isEqualTo(KafkaActorExecutorProvider.REFERENCE);
            }
        }
    }
    // --8<-- [end:managed-catalogue-run]

    @Test
    void aPlanTheExecutorCannotHonourIsRefusedBeforeProvisioningAndIsNeverAPass(@TempDir Path cache) throws Exception {
        try (Kestrel kestrel = kestrel(cache)) {
            // An unreachable address: a refused plan must not try to connect, so nothing is provisioned.
            ExecutionTarget target = new ExecutionTarget("kfake", Map.of("address", "127.0.0.1:1"));
            Catalogue.Entry unsupported =
                    kestrel.catalogue().instantiate(latest(kestrel, "consumer.concurrent-produce-poll"), Arguments.none());

            ScenarioOutcome refusal = kestrel.scenarios()
                    .preflight(ExecutionRequest.of(unsupported).on(target).managed(KafkaActorExecutorProvider.REFERENCE))
                    .refusalOutcome()
                    .orElseThrow();
            assertThat(refusal).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class, unsupportedOutcome ->
                    assertThat(unsupportedOutcome.stage()).isEqualTo(UnsupportedStage.PREFLIGHT));
        }
    }
}
