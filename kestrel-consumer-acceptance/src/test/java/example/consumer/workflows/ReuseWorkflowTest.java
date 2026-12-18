// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package example.consumer.workflows;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutorProvider;
import studio.goodlabs.kafka.kestrel.api.ActorExecutorProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.RunPolicy;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.Arguments;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;

/**
 * Workflow W1, reuse, from the published artifacts only: a consumer resolves the pinned artifacts, registers the managed provider, discovers
 * the catalogue, binds an exact revision, preflights it, runs it against the packaged sidecar and reads the verdict, the independently
 * witnessed evidence and the provenance, with no workload, oracle or Kafka client of its own. A plan the provider cannot execute is refused at
 * preflight before anything is provisioned and is never a pass.
 */
@Timeout(600)
class ReuseWorkflowTest {
    private static final Catalogue.Reference LOST_RESPONSE = new Catalogue.Reference("produce.before-apply-disconnect-idempotent", "5");
    private static final Catalogue.Reference UNSUPPORTED = new Catalogue.Reference("consumer.concurrent-produce-poll", "2");

    private static ExecutionTarget target(Path cache) { return new ExecutionTarget("kfake", Map.of("cache-dir", cache.toString())); }

    @Test
    void aCatalogueScenarioRunsManagedAndIsJudgedOnIndependentEvidence(@TempDir Path cache) throws Exception {
        try (var kestrel = Kestrel.builder().defaultTarget(target(cache)).actorExecutor(new KafkaActorExecutorProvider()).build()) {
            var descriptor = kestrel.catalogue().describe(LOST_RESPONSE);
            assertThat(descriptor.workloadForm()).isEqualTo(Catalogue.WorkloadForm.ACTOR_PLAN);
            assertThat(kestrel.scenarios().executors()).extracting(ActorExecutorProvider.Descriptor::reference)
                    .containsExactly(KafkaActorExecutorProvider.REFERENCE);
            var entry = kestrel.catalogue().instantiate(descriptor.reference(), Arguments.of("topic", "orders"));
            var request = ExecutionRequest.of(entry).on(target(cache))
                    .policy(RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE)).managed(KafkaActorExecutorProvider.REFERENCE);
            assertThat(kestrel.scenarios().preflight(request).canProceed()).isTrue();
            try (var run = kestrel.scenarios().start(request)) {
                var result = run.await(Duration.ofMinutes(5));
                Kestrel.assertPassed(result.scenario());
                assertThat(result.judgedEvidence()).isPresent();
                assertThat(result.report()).isPresent();
                assertThat(result.provenance()).isEqualTo(run.provenance());
                var provenance = result.provenance();
                assertThat(provenance.definitionName()).isEqualTo(LOST_RESPONSE.id());
                assertThat(provenance.revision()).contains(LOST_RESPONSE.revision());
                assertThat(provenance.definitionDigest()).isPresent();
                assertThat(provenance.parameters()).containsEntry("topic", "orders");
                assertThat(provenance.backend()).isEqualTo("kfake");
                assertThat(provenance.managedExecutor().orElseThrow().reference()).isEqualTo(KafkaActorExecutorProvider.REFERENCE);
            }
            var sync = kestrel.scenarios().run(request, Duration.ofMinutes(5));
            Kestrel.assertPassed(sync.scenario());
            assertThat(sync.provenance().definitionName()).isEqualTo(LOST_RESPONSE.id());
            assertThat(sync.provenance().revision()).contains(LOST_RESPONSE.revision());
            assertThat(sync.provenance().definitionDigest()).isPresent();
        }
    }

    @Test
    void aPlanTheProviderCannotExecuteIsRefusedBeforeProvisioningAndNeverPasses(@TempDir Path cache) throws Exception {
        try (var kestrel = Kestrel.builder().defaultTarget(new ExecutionTarget("kfake", Map.of("address", "127.0.0.1:1", "cache-dir", cache.toString())))
                .actorExecutor(new KafkaActorExecutorProvider()).build()) {
            // The address is unreachable: a refused plan must not try to connect.
            var target = new ExecutionTarget("kfake", Map.of("address", "127.0.0.1:1", "cache-dir", cache.toString()));
            var entry = kestrel.catalogue().instantiate(UNSUPPORTED, Arguments.none());
            var request = ExecutionRequest.of(entry).on(target).managed(KafkaActorExecutorProvider.REFERENCE);
            var refusal = kestrel.scenarios().preflight(request).refusalOutcome().orElseThrow();
            assertThat(refusal).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class,
                    unsupported -> assertThat(unsupported.stage()).isEqualTo(UnsupportedStage.PREFLIGHT));
            try (var run = kestrel.scenarios().start(request)) {
                var result = run.await(Duration.ofSeconds(30));
                assertThat(result.scenario().outcome()).isInstanceOf(ScenarioOutcome.Unsupported.class);
                assertThat(result.provenance()).isEqualTo(run.provenance());
                assertThat(result.provenance().definitionName()).isEqualTo(UNSUPPORTED.id());
                assertThat(result.provenance().implementationVersion()).isEmpty();
            }
        }
    }
}
