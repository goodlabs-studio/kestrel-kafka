// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package example.consumer;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.io.TempDir;
import studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutorProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.RunOptions;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;

/**
 * Artifact qualification of the distributed managed provider (#344): the generated inventory of every registered catalogue revision, run
 * from a project that resolves only the staged artifacts, with the distributed {@code kestrel-kafka-actors} provider and the packaged kfake
 * sidecar. A revision the provider admits at preflight is run and must be Passed; one it refuses must be refused at PREFLIGHT as Unsupported
 * with the blocker named, and is reported as not qualified. Nothing is listed here: the inventory is the catalogue and the provider's preflight.
 *
 * <p>The in-repository twin (ManagedQualificationTest) establishes the same inventory against the source modules; this one establishes it
 * against the artifacts a consumer receives.
 */
@Timeout(1800)
class PackagedManagedQualificationTest {
    private static final Duration RUN = Duration.ofMinutes(4);
    private static Kestrel kestrel;

    private record Established(Catalogue.Reference reference, Optional<String> blocker) {}

    @AfterAll
    static void close() {
        if (kestrel != null) kestrel.close();
    }

    private static String label(Catalogue.Reference r) {
        return r.id() + "@" + r.revision();
    }

    private static Established establish(Catalogue.Reference reference, RunOptions options) throws Exception {
        var entry = kestrel.catalogue().instantiate(reference, Map.of());
        var refusal = kestrel.scenarios().validateManaged(entry.definition(), options, KafkaActorExecutorProvider.REFERENCE);
        if (refusal.isPresent()) {
            if (!(refusal.get() instanceof ScenarioOutcome.Unsupported unsupported)
                    || unsupported.stage() != UnsupportedStage.PREFLIGHT
                    || unsupported.detail().isBlank()) {
                throw new AssertionError(label(reference) + " is refused, but not at PREFLIGHT as Unsupported with the blocker named: " + refusal.get());
            }
            return new Established(reference, Optional.of(unsupported.detail()));
        }
        try (var run = kestrel.scenarios().startManaged(entry, options, KafkaActorExecutorProvider.REFERENCE)) {
            var result = run.await(RUN);
            if (!(result.scenario().outcome() instanceof ScenarioOutcome.Passed)) {
                throw new AssertionError(label(reference) + " was admitted by the provider but did not pass: " + result.scenario().outcome());
            }
            assertThat(result.judgedEvidence()).as(label(reference)).isPresent();
            assertThat(run.provenance().definitionName()).isEqualTo(reference.id());
            assertThat(run.provenance().revision()).contains(reference.revision());
        }
        return new Established(reference, Optional.empty());
    }

    /** One Kestrel for the whole inventory; the packaged sidecar is extracted once into the shared cache and started per run. */
    @TestFactory
    Stream<DynamicTest> everyRegisteredRevisionIsPassedOrRefusedAtPreflightWithItsBlocker(@TempDir Path cache) {
        kestrel = Kestrel.builder()
                .defaultTarget(new ExecutionTarget("kfake", Map.of("cache-dir", cache.toString())))
                // The executor is optional and never discovered: the consumer registers it.
                .actorExecutor(new KafkaActorExecutorProvider())
                .build();
        var options = new RunOptions(
                new ExecutionTarget("kfake", Map.of("cache-dir", cache.toString())), RunOptions.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);
        List<Catalogue.Reference> candidates = kestrel.catalogue().listDescriptors().stream()
                .filter(d -> d.workloadForm() == Catalogue.WorkloadForm.ACTOR_PLAN)
                .map(Catalogue.Descriptor::reference)
                .toList();
        var seen = new ConcurrentLinkedQueue<Established>();
        var tests = candidates.stream().map(reference -> DynamicTest.dynamicTest(label(reference), () -> {
            var established = establish(reference, options);
            seen.add(established);
            established.blocker().ifPresent(b -> System.out.println("managed inventory: " + label(reference) + " NOT QUALIFIED, refused at PREFLIGHT: " + b));
        }));
        var accounting = DynamicTest.dynamicTest("the inventory accounts for every candidate", () -> {
            assertThat(seen).extracting(Established::reference).containsExactlyInAnyOrderElementsOf(candidates);
            assertThat(seen.stream().filter(e -> e.blocker().isEmpty())).as("at least one admitted revision was run").isNotEmpty();
        });
        return Stream.concat(tests, Stream.of(accounting));
    }
}
