// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import studio.goodlabs.kafka.kestrel.domain.scenario.Arguments;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.KfakeBackendProvider;
import studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutorProvider;
import studio.goodlabs.kafka.kestrel.api.ActorExecutorProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.RunPolicy;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;

/**
 * Workflow #344 (reuse), end to end through public APIs only: discover a catalogue scenario, bind it, preflight it against
 * the installed managed provider, run it with real Kafka clients against the real kfake sidecar, and read the verdict,
 * the independent evidence and the provenance. No scenario interpreter, oracle or client is written by the consumer.
 */
class ManagedReuseWorkflowTest {
    private static final Catalogue.Reference LOST_RESPONSE = new Catalogue.Reference("produce.before-apply-disconnect-idempotent", "5");

    @Test void reuseACatalogueScenarioThroughTheManagedProvider() throws Exception {
        var provider = new KafkaActorExecutorProvider();
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).actorExecutor(provider).build()) {
            var target = new ExecutionTarget("kfake", Map.of("address", sidecar.address()));
            // --8<-- [start:reuse]
            // Discover, without binding or running anything.
            var descriptor = kestrel.catalogue().describe(LOST_RESPONSE);
            assertThat(descriptor.workloadForm()).isEqualTo(Catalogue.WorkloadForm.ACTOR_PLAN);
            assertThat(kestrel.scenarios().executors()).extracting(ActorExecutorProvider.Descriptor::reference)
                    .containsExactly(KafkaActorExecutorProvider.REFERENCE);
            // Bind, then preflight the complete plan: ready means admitted, not qualified.
            var entry = kestrel.catalogue().instantiate(descriptor.reference(), Arguments.of("topic", "orders"));
            var request = ExecutionRequest.of(entry).on(target)
                    .policy(RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE)).managed(KafkaActorExecutorProvider.REFERENCE);
            assertThat(kestrel.scenarios().preflight(request).canProceed()).isTrue();
            try (var run = kestrel.scenarios().start(request)) {
                var result = run.await(Duration.ofMinutes(5));
                Kestrel.assertPassed(result.scenario());
                // The verdict rests on evidence the engine witnessed independently of the client's own report.
                assertThat(result.judgedEvidence()).isPresent();
                assertThat(result.report()).isPresent();
                var provenance = run.provenance();
                assertThat(provenance.definitionName()).isEqualTo(LOST_RESPONSE.id());
                assertThat(provenance.revision()).contains("5");
                assertThat(provenance.parameters()).containsEntry("topic", "orders");
                assertThat(provenance.backend()).isEqualTo("kfake");
                assertThat(provenance.managedExecutor().orElseThrow().reference()).isEqualTo(KafkaActorExecutorProvider.REFERENCE);
                assertThat(provenance.toString()).doesNotContain(sidecar.address());
                // --8<-- [end:reuse]
            }
        }
    }

    @Test void aPlanTheProviderCannotExecuteIsRefusedBeforeAnyProvisioningAndNeverPasses() throws Exception {
        try (var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).actorExecutor(new KafkaActorExecutorProvider()).build()) {
            // No sidecar is started and the address is unreachable: a refused plan must not try to connect.
            var target = new ExecutionTarget("kfake", Map.of("address", "127.0.0.1:1"));
            var unsupported = kestrel.catalogue().instantiate(new Catalogue.Reference("consumer.concurrent-produce-poll", "2"), Arguments.none());
            var request = ExecutionRequest.of(unsupported).on(target).managed(KafkaActorExecutorProvider.REFERENCE);
            var refusal = kestrel.scenarios().preflight(request).refusalOutcome().orElseThrow();
            assertThat(refusal).isInstanceOf(ScenarioOutcome.Unsupported.class);
            assertThat(((ScenarioOutcome.Unsupported) refusal).stage()).isEqualTo(UnsupportedStage.PREFLIGHT);
            try (var run = kestrel.scenarios().start(request)) {
                assertThat(run.await(Duration.ofSeconds(30)).scenario().outcome()).isInstanceOf(ScenarioOutcome.Unsupported.class);
            }
        }
    }

    @Test void invalidParametersAnUnknownRevisionAndAnUnknownProviderAreRefusedWithoutARun() throws Exception {
        try (var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).actorExecutor(new KafkaActorExecutorProvider()).build()) {
            assertThatThrownBy(() -> kestrel.catalogue().instantiate(LOST_RESPONSE, Arguments.of("no-such-parameter", "x")))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> kestrel.catalogue().describe(new Catalogue.Reference(LOST_RESPONSE.id(), "latest")))
                    .isInstanceOf(NoSuchElementException.class);
            var entry = kestrel.catalogue().instantiate(LOST_RESPONSE, Arguments.none());
            var notInstalled = ExecutionRequest.of(entry).on(ExecutionTarget.of("kfake")).managed(new ActorExecutorProvider.Reference("not-installed", "1"));
            assertThatThrownBy(() -> kestrel.scenarios().start(notInstalled))
                    .isInstanceOf(NoSuchElementException.class);
        }
    }
}
