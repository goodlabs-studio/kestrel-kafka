// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutor;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.RunOptions;
import studio.goodlabs.kafka.kestrel.backends.kafka.RealKafkaBackendProvider;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;

/**
 * The native Java executor against the real Apache Kafka backend (a broker in a container behind the interposer), opt-in like every
 * real-Kafka test: it needs a Docker daemon and fails, never skips, without one.
 *
 * <p>Two questions are kept apart. {@link #applicability} asks, without starting a broker, which plans the real backend can validate at
 * all (the capabilities a plan needs are advertised by the backend or they are not), and writes the answer so it is evidence rather
 * than a guess. {@link #aRequestedPlanPassesOnTheRealBackend} runs the plans named by the {@code kestrel.realKafkaPlans} system
 * property (there is no default, and it is not part of the conformance task, which must stay satisfiable: it is the
 * {@code realKafkaActorQualification} task) and requires a Passed verdict with judged evidence: admission on a target is not support, and only a
 * run that passes is a qualification.
 */
class RealKafkaActorExecutorTest {
    private static final ExecutionTarget TARGET = new ExecutionTarget("kafka", Map.of("provisioner", "managed"));

    private static Kestrel kestrel(BackendRegistry registry) {
        return Kestrel.builder().sharedRegistry(registry).build();
    }

    @Tag("real-kafka")
    @Test void applicability() throws Exception {
        var lines = new ArrayList<String>();
        var executor = new KafkaActorExecutor();
        // Preflight only: what the backend advertises against what the plan's scenario requires; no broker is started.
        var backend = new RealKafkaBackendProvider().create(Map.of("provisioner", "managed"));
        for (var entry : Catalogue.list()) {
            if (entry.actorWorkload().isEmpty()) continue;
            var blockers = executor.unsupported(entry.definition(), TARGET);
            if (blockers.isPresent()) { lines.add(entry.id() + "	executor-refused	" + blockers.get()); continue; }
            var scenario = entry.definition().scenario();
            var preflight = backend.preflight(scenario.cluster(), scenario.requiredCapabilities());
            lines.add(entry.id() + "	" + (preflight instanceof PreflightResult.Unsupported ? "backend-lacks" : "capable") + "	"
                    + (preflight instanceof PreflightResult.Unsupported u ? u.missing() + " " + u.reason() : ""));
        }
        var out = Path.of("build", "real-kafka-actor-applicability.tsv");
        Files.createDirectories(out.getParent());
        Files.write(out, lines);
        assertThat(lines).isNotEmpty();
    }

    @Tag("real-kafka-actor-qualification")
    @Test void aRequestedPlanPassesOnTheRealBackend() throws Exception {
        // Explicitly requested, never defaulted: a plan the real backend cannot validate (see the applicability inventory) fails here.
        var requested = System.getProperty("kestrel.realKafkaPlans");
        assertThat(requested).as("name the plans to qualify: -PrealKafkaPlans=<plan-id>[,<plan-id>...]").isNotBlank();
        var ids = List.of(requested.split(","));
        var executor = new KafkaActorExecutor();
        try (var registry = BackendRegistry.of(List.of(new RealKafkaBackendProvider())); var kestrel = kestrel(registry)) {
            for (var id : ids) {
                var definition = Catalogue.list().stream().filter(e -> e.id().equals(id.trim())).findFirst().orElseThrow().definition();
                var options = new RunOptions(TARGET, RunOptions.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);
                assertThat(kestrel.scenarios().validateActors(definition, options, executor)).as("validation of %s", id).isEmpty();
                var result = kestrel.scenarios().runActors(definition, options, executor, Duration.ofMinutes(8));
                assertThat(result.scenario().outcome()).as("real Kafka: %s", id).isInstanceOf(ScenarioOutcome.Passed.class);
                assertThat(result.judgedEvidence()).isPresent();
            }
        }
    }
}
