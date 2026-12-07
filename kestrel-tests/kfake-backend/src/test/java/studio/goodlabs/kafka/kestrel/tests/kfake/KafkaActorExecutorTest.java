// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.KfakeBackendProvider;
import studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutor;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.RunOptions;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import static org.assertj.core.api.Assertions.assertThat;

/** End-to-end BDD acceptance, not a simulated client or report injection. */
class KafkaActorExecutorTest {
    private static void run(String id) throws Exception {
        var definition = Catalogue.list().stream().filter(e -> e.id().equals(id)).findFirst().orElseThrow().definition();
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var target = new ExecutionTarget("kfake",Map.of("address",sidecar.address()));
            var options = new RunOptions(target,RunOptions.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);
            var executor = new KafkaActorExecutor();
            assertThat(kestrel.scenarios().validateActors(definition,options,executor)).isEmpty();
            var result = kestrel.scenarios().runActors(definition,options,executor,Duration.ofMinutes(5));
            assertThat(result.scenario().outcome()).as("actual native workload: %s",id).isInstanceOf(ScenarioOutcome.Passed.class);
            assertThat(result.judgedEvidence()).isPresent();
            assertThat(result.report()).isPresent();
        }
    }
    @Test void heldHeadPipeline() throws Exception { run("produce.held-head-pipeline"); }
    @Test void idempotentBeforeApplyDisconnect() throws Exception { run("produce.before-apply-disconnect-idempotent"); }
    @Test void plainBeforeApplyDisconnect() throws Exception { run("produce.before-apply-disconnect-plain"); }
    @Test void compactedOffsets() throws Exception { run("fetch.compaction-offset-gaps"); }
    @Test void exactWireCoordinatorDirectoryBatches() throws Exception { run("coordinator.ordered-directory-batches"); }
}
