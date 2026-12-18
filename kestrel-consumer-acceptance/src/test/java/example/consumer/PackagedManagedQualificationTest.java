// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package example.consumer;

import studio.goodlabs.kafka.kestrel.domain.scenario.Arguments;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.stream.Stream;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.TestFactory;
import studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutorProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.RunPolicy;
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
 * against the artifacts a consumer receives. It is tagged {@code packaged-qualification} and excluded from the plain {@code test} run (the
 * exhaustive inventory is run once, from the pin, by :kestrel-dist:acceptPinnedConsumption, which passes
 * {@code -Pkestrel.qualification.packaged=true}); the representative smoke tests of PackagedManagedCatalogueTest stay in every run.
 *
 * <p>When {@code kestrel.qualification.report} names a file, the inventory writes its report there, in the tab-separated format of
 * {@code QualificationReport} (kestrel-tests/simulator-conformance), which this project cannot depend on: it sees only the staged artifacts.
 * The format is: header {@code id revision provider backend admission source result blocker lane}, one row per revision ordered by id then numeric
 * revision, the blocker verbatim with backslash, tab, line feed and carriage return escaped. Here {@code result} is artifact qualification (the
 * revision ran from the distributed artifacts), and {@code source} is always {@code not-assessed}: source verification is the repository's, and
 * the report keeps the three statuses separate rather than deriving one from another.
 */
@Tag("packaged-qualification")
@Timeout(1800)
@Tag("slice:S15")
class PackagedManagedQualificationTest {
    private static final Duration RUN = Duration.ofMinutes(4);

    private record Established(Catalogue.Reference reference, Optional<String> blocker) {}

    private static final String HEADER = "id\trevision\tprovider\tbackend\tadmission\tsource\tresult\tblocker\tlane";

    private static String escape(String s) {
        return s.replace("\\", "\\\\").replace("\t", "\\t").replace("\n", "\\n").replace("\r", "\\r");
    }

    private static int compareRevisions(String a, String b) {
        try { return Long.compare(Long.parseLong(a), Long.parseLong(b)); } catch (NumberFormatException e) { return a.compareTo(b); }
    }

    private static void writeReport(List<Established> established) throws IOException {
        var target = System.getProperty("kestrel.qualification.report");
        if (target == null || target.isBlank()) return;
        var provider = KafkaActorExecutorProvider.REFERENCE.id() + "@" + KafkaActorExecutorProvider.REFERENCE.revision();
        var out = new StringBuilder(HEADER).append('\n');
        established.stream()
                .sorted(Comparator.comparing((Established e) -> e.reference().id()).thenComparing((a, b) -> compareRevisions(a.reference().revision(), b.reference().revision())))
                .forEach(e -> out.append(String.join("\t", e.reference().id(), e.reference().revision(), provider, "kfake",
                        e.blocker().isEmpty() ? "admitted" : "refused-at-preflight",
                        // Source verification is established by the executor's contract tests in the repository, which a project that sees only the staged artifacts cannot consult.
                        "not-assessed", e.blocker().isEmpty() ? "passed" : "not-qualified",
                        escape(e.blocker().orElse("")), "pinned")).append('\n'));
        Files.createDirectories(Path.of(target).toAbsolutePath().getParent());
        Files.writeString(Path.of(target), out.toString(), StandardCharsets.UTF_8);
    }

    private static String label(Catalogue.Reference r) {
        return r.id() + "@" + r.revision();
    }

    private static Established establish(Kestrel kestrel, Catalogue.Reference reference, ExecutionTarget target, RunPolicy policy) throws Exception {
        var entry = kestrel.catalogue().instantiate(reference, Arguments.none());
        var request = ExecutionRequest.of(entry).on(target).policy(policy).managed(KafkaActorExecutorProvider.REFERENCE);
        var preflight = kestrel.scenarios().preflight(request);
        if (preflight.isRefused()) {
            var refusal = preflight.refusalOutcome();
            if (refusal.isEmpty()) {
                throw new AssertionError(label(reference) + " is refused without a terminal outcome (for example an unknown executor)");
            }
            if (!(refusal.get() instanceof ScenarioOutcome.Unsupported unsupported)
                    || unsupported.stage() != UnsupportedStage.PREFLIGHT
                    || unsupported.detail().isBlank()) {
                throw new AssertionError(label(reference) + " is refused, but not at PREFLIGHT as Unsupported with the blocker named: " + refusal.get());
            }
            return new Established(reference, Optional.of(unsupported.detail()));
        }
        try (var run = kestrel.scenarios().start(request)) {
            var result = run.await(RUN);
            if (!(result.scenario().outcome() instanceof ScenarioOutcome.Passed)) {
                throw new AssertionError(label(reference) + " was admitted by the provider but did not pass: " + result.scenario().outcome());
            }
            assertThat(result.judgedEvidence()).as(label(reference)).isPresent();
            assertThat(result.provenance()).isEqualTo(run.provenance());
            assertThat(result.provenance().definitionName()).isEqualTo(reference.id());
            assertThat(result.provenance().revision()).contains(reference.revision());
        }
        return new Established(reference, Optional.empty());
    }

    /**
     * One Kestrel for the whole inventory; the packaged sidecar is extracted once into the cache of this run (the default location, which the
     * build checks) and started per run. The last generated test accounts for the inventory and closes the Kestrel.
     */
    @TestFactory
    Stream<DynamicTest> everyRegisteredRevisionIsPassedOrRefusedAtPreflightWithItsBlocker() {
        var kestrel = Kestrel.builder()
                .defaultTarget(ExecutionTarget.of("kfake"))
                // The executor is optional and never discovered: the consumer registers it.
                .actorExecutor(new KafkaActorExecutorProvider())
                .build();
        var target = ExecutionTarget.of("kfake");
        var policy = RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);
        List<Catalogue.Reference> candidates = kestrel.catalogue().descriptors().stream()
                .filter(d -> d.workloadForm() == Catalogue.WorkloadForm.ACTOR_PLAN)
                .map(Catalogue.Descriptor::reference)
                .toList();
        var seen = new ConcurrentLinkedQueue<Established>();
        var tests = candidates.stream().map(reference -> DynamicTest.dynamicTest(label(reference), () -> {
            var established = establish(kestrel, reference, target, policy);
            seen.add(established);
            established.blocker().ifPresent(b -> System.out.println("managed inventory: " + label(reference) + " NOT QUALIFIED, refused at PREFLIGHT: " + b));
        }));
        var accounting = DynamicTest.dynamicTest("the inventory accounts for every candidate", () -> {
            try {
                assertThat(seen).extracting(Established::reference).containsExactlyInAnyOrderElementsOf(candidates);
                assertThat(seen.stream().filter(e -> e.blocker().isEmpty())).as("at least one admitted revision was run").isNotEmpty();
                writeReport(List.copyOf(seen));
            } finally {
                kestrel.close();
            }
        });
        return Stream.concat(tests, Stream.of(accounting));
    }
}
