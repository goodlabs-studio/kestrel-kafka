// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.conformance;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import studio.goodlabs.kafka.kestrel.conformance.SliceGate.Result;

/**
 * The slice gate of S22 over a fixture plan and over the real one: it enumerates the required slices from the plan table, and it fails by name
 * for a slice whose executable done-criteria are not present and green. The deliberate negative control is a slice removed from the evidence.
 */
class SliceGateTest {
    private static final String PLAN = """
            | Slice | Delivers | Done when | Depends on |
            |---|---|---|---|
            | **S1 Execution request and preflight (Java)** | `ExecutionRequest` | the request is judged as one value | none |
            | **S7b Remote operation binding** | `CreateBoundRun` | the disconnect matrix passes | S7 |
            | **S12 ADR and documentation** (alongside every slice) | the ADR text | each slice | each slice |
            | **S13 Client-operation receipts** | typed receipts | a skipped send is `Invalid` | S5 |
            | **S22 Final integration (gate)** (C6) | the last slice | **all** of S1 to S21 | all |
            """;

    private static final Result GREEN = new Result(3, 0, 0, 0);

    private static Map<String, List<String>> evidenceOfEverySlice() {
        return Map.of("S1", List.of("a.RequestTest"), "S7b", List.of("a.MatrixTest", "a.RaceTest"), "S13", List.of("a.ReceiptTest"));
    }

    private static Map<String, Result> allGreen() {
        return Map.of("a.RequestTest", GREEN, "a.MatrixTest", GREEN, "a.RaceTest", GREEN, "a.ReceiptTest", GREEN);
    }

    @Test void theRequiredSlicesAreTheRowsOfThePlanWithoutTheGateItselfAndInPlanOrder() {
        assertThat(SliceGate.requiredSlices(PLAN)).containsExactly("S1", "S7b", "S13");
    }

    @Test void theDocumentationSliceIsNamedNotRequiredBecauseItHasNoDoneCriteriaOfItsOwn() {
        assertThat(SliceGate.documentationSlices(PLAN)).containsExactly("S12");
        assertThat(SliceGate.requiredSlices(PLAN)).doesNotContain("S12");
    }

    @Test void aSliceAddedToThePlanIsRequiredWithNoEditToTheGate() {
        var grown = PLAN.replace("| **S22 Final", "| **S14 Transaction lifecycle receipts** | receipts | each reports a transition | S5 |\n| **S22 Final");
        assertThat(SliceGate.requiredSlices(grown)).contains("S14");
        assertThat(SliceGate.verify(SliceGate.requiredSlices(grown), evidenceOfEverySlice(), allGreen())).anyMatch(f -> f.startsWith("S14:"));
    }

    @Test void whenEveryRequiredSliceHasGreenEvidenceTheGatePasses() {
        var required = List.of("S1", "S7b", "S13");
        assertThat(SliceGate.verify(required, evidenceOfEverySlice(), allGreen())).isEmpty();
    }

    /** The negative control of S22: a slice whose done-criteria were deliberately removed is named, and nothing else is. */
    @Test void aRequiredSliceWhoseEvidenceWasRemovedFailsByName() {
        var withoutS7b = new LinkedHashMap<>(evidenceOfEverySlice());
        withoutS7b.remove("S7b");
        var failures = SliceGate.verify(List.of("S1", "S7b", "S13"), withoutS7b, allGreen());
        assertThat(failures).singleElement().asString().startsWith("S7b:").contains("no executable evidence").contains("@Tag(\"slice:S7b\")");
    }

    @Test void evidenceThatDidNotRunIsAFailureAndNeverAPass() {
        var results = new LinkedHashMap<>(allGreen());
        results.remove("a.RaceTest");
        assertThat(SliceGate.verify(List.of("S1", "S7b", "S13"), evidenceOfEverySlice(), results))
                .singleElement().asString().startsWith("S7b:").contains("a.RaceTest").contains("did not run");
    }

    @Test void evidenceThatFailedErroredOrWasSkippedIsNotGreen() {
        for (var broken : List.of(new Result(3, 1, 0, 0), new Result(3, 0, 1, 0), new Result(3, 0, 0, 1), new Result(0, 0, 0, 0))) {
            var results = new LinkedHashMap<>(allGreen());
            results.put("a.ReceiptTest", broken);
            assertThat(SliceGate.verify(List.of("S1", "S7b", "S13"), evidenceOfEverySlice(), results))
                    .as("%s", broken).singleElement().asString().startsWith("S13:").contains("a.ReceiptTest").contains("not green");
        }
    }

    @Test void aTagThatNamesNoSliceOfThePlanFailsSoAMarkCannotOutliveItsSliceOrBeMisspelt() {
        var evidence = new LinkedHashMap<>(evidenceOfEverySlice());
        evidence.put("S99", List.of("a.StaleTest"));
        assertThat(SliceGate.verify(List.of("S1", "S7b", "S13"), evidence, allGreen()))
                .singleElement().asString().startsWith("S99:").contains("a.StaleTest").contains("does not hold");
    }

    @Test void evidenceIsReadFromTagsOnTestClassesNotFromCommentsAndASliceMayHaveSeveralClasses() {
        var sources = new LinkedHashMap<String, String>();
        sources.put("p.OneTest", "package p;\n@Tag(\"slice:S13\")\n@Tag(\"slice:S14\")\nclass OneTest {}\n");
        sources.put("p.TwoTest", "package p;\n@org.junit.jupiter.api.Tag( \"slice:S13\" )\nclass TwoTest {}\n");
        sources.put("p.ThreeTest", "package p;\n/**\n * @Tag(\"slice:S1\") is mentioned in a comment only\n */\nclass ThreeTest {}\n");
        assertThat(SliceGate.evidence(sources)).containsExactly(Map.entry("S13", List.of("p.OneTest", "p.TwoTest")), Map.entry("S14", List.of("p.OneTest")));
    }

    @Test void slicesAreOrderedByNumberThenLetter() {
        var sources = new LinkedHashMap<String, String>();
        for (var slice : List.of("S13", "S7c", "S7", "S7b", "S2"))
            sources.put("p." + slice + "Test", "@Tag(\"slice:" + slice + "\")\nclass T {}\n");
        assertThat(SliceGate.evidence(sources).keySet()).containsExactly("S2", "S7", "S7b", "S7c", "S13");
    }

    @Test void resultsAreReadFromTheJunitFilesOfAnyTaskAndAClassRunTwiceIsGreenOnlyIfBothRunsAre(@TempDir Path repository) throws IOException {
        write(repository.resolve("m/build/test-results/test/TEST-p.OneTest.xml"), "p.OneTest", 4, 0, 0, 0);
        write(repository.resolve("m/build/test-results/sourceVerification/TEST-p.TwoTest.xml"), "p.TwoTest", 2, 1, 0, 0);
        write(repository.resolve("n/build/test-results/test/TEST-p.TwoTest.xml"), "p.TwoTest", 2, 0, 0, 0);
        var results = SliceGate.results(repository);
        assertThat(results.get("p.OneTest").green()).isTrue();
        assertThat(results.get("p.TwoTest").green()).isFalse();
        assertThat(results.get("p.TwoTest").tests()).isEqualTo(4);
    }

    @Test void resultsIgnoreNestedToolWorktreesSoStaleSkipsDoNotFailTheCheckout(@TempDir Path repository) throws IOException {
        write(repository.resolve("kestrel-consumer-acceptance/build/test-results/test/TEST-example.Pinned.xml"), "example.Pinned", 15, 0, 0, 0);
        write(repository.resolve(".claude/worktrees/old/kestrel-consumer-acceptance/build/test-results/test/TEST-example.Pinned.xml"), "example.Pinned", 465, 0, 0, 16);
        write(repository.resolve(".claude/worktrees/old/kestrel-adapters/kafka-actors/build/test-results/sourceVerification/TEST-p.Source.xml"), "p.Source", 6, 1, 0, 0);
        var results = SliceGate.results(repository);
        assertThat(results.get("example.Pinned").green()).isTrue();
        assertThat(results.get("example.Pinned").tests()).isEqualTo(15);
        assertThat(results).doesNotContainKey("p.Source");
    }

    private static void write(Path file, String name, int tests, int failures, int errors, int skipped) throws IOException {
        Files.createDirectories(file.getParent());
        Files.writeString(file, "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<testsuite name=\"" + name + "\" tests=\"" + tests + "\" skipped=\"" + skipped
                + "\" failures=\"" + failures + "\" errors=\"" + errors + "\"></testsuite>\n", StandardCharsets.UTF_8);
    }

    /** The real plan and the real tests of this checkout: the static half of the gate, with the removal of any one slice as its negative control. */
    @Test void everySliceOfTheRealPlanDeclaresEvidenceAndNoTagNamesASliceTheRealPlanLacks() throws IOException {
        var repository = Path.of(System.getProperty("kestrel.repository"));
        var required = SliceGate.requiredSlices(Files.readString(repository.resolve("docs/design/consumer-api-consolidation.md"), StandardCharsets.UTF_8));
        assertThat(required).as("the plan table of the design was found").isNotEmpty().doesNotContain("S22");
        var evidence = SliceGate.evidence(SliceGate.testSources(repository));
        var everythingRan = new LinkedHashMap<String, Result>();
        evidence.values().forEach(classes -> classes.forEach(c -> everythingRan.put(c, GREEN)));

        assertThat(SliceGate.verify(required, evidence, everythingRan)).as("the declared evidence, taken as run and green").isEmpty();

        for (var removed : required) {
            var without = new LinkedHashMap<>(evidence);
            without.remove(removed);
            assertThat(SliceGate.verify(required, without, everythingRan)).as("slice %s removed", removed)
                    .singleElement().asString().startsWith(removed + ":").contains("no executable evidence");
        }
    }
}
