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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

/**
 * Scenario identity, variants and verified fidelity (ADR-0007, ADR-0009, #299). A scenario keeps one identity across its
 * variants; each variant is a row of its own; what is verified is the exact Kafka release, client and configuration a
 * retained result ran with, never a range read off a declared target; and a variant that does not apply does not make its
 * scenario inapplicable. Nothing here needs Docker.
 */
class FidelityCatalogueVariantsTest {

    private static Path repositoryRoot() {
        Path here = Path.of("").toAbsolutePath();
        while (here != null && !Files.exists(here.resolve("docs/conformance/fidelity-catalogue.tsv"))) {
            here = here.getParent();
        }
        if (here == null) {
            throw new IllegalStateException("the repository root was not found from " + Path.of("").toAbsolutePath());
        }
        return here;
    }

    private static List<String> catalogue() throws IOException {
        return Files.readAllLines(repositoryRoot().resolve("docs/conformance/fidelity-catalogue.tsv"), StandardCharsets.UTF_8);
    }

    private static Function<String, String> retained() {
        return path -> {
            try {
                Path file = repositoryRoot().resolve(path);
                return Files.exists(file) ? Files.readString(file, StandardCharsets.UTF_8) : null;
            } catch (IOException e) {
                throw new IllegalStateException(e);
            }
        };
    }

    private static String advertised() throws IOException {
        return Files.readString(repositoryRoot().resolve("kestrel-backends/kfake/adapter/capability/capability.go"), StandardCharsets.UTF_8);
    }

    private static String[] row(List<String> lines, String scenario) {
        return lines.stream().skip(1).map(l -> l.split("\t", -1)).filter(c -> c[0].equals(scenario)).findFirst().orElseThrow();
    }

    @Test
    void aVerifiedCellIsTheExactReleaseClientAndConfigurationOfARetainedResultNotItsDeclaredRange() throws IOException {
        List<FidelityCatalogue.Cell> cells = FidelityCatalogue.verifiedCells(catalogue(), retained());
        Map<String, String> config = FidelityCatalogue.clientConfig(row(catalogue(), "produce.lost-ack-retry")[14]);

        assertThat(row(catalogue(), "produce.lost-ack-retry")[5]).as("the claim is declared for the 3.9 series").isEqualTo("3.9");
        assertThat(FidelityCatalogue.isVerified(cells, "produce.lost-ack-retry", "withhold-before-send", "3.9.2", "kafka-clients 3.9.2", config))
                .as("what the result ran with").isTrue();
        assertThat(FidelityCatalogue.isVerified(cells, "produce.lost-ack-retry", "withhold-before-send", "3.9.1", "kafka-clients 3.9.2", config))
                .as("another patch release of the declared series is not verified by a result for 3.9.2").isFalse();
        assertThat(FidelityCatalogue.isVerified(cells, "produce.lost-ack-retry", "withhold-before-send", "3.9.0", "kafka-clients 3.9.0", config))
                .as("the release qualified before 3.9.2 is no longer verified by the retained result").isFalse();
        assertThat(FidelityCatalogue.isVerified(cells, "produce.lost-ack-retry", "withhold-before-send", "3.9", "kafka-clients 3.9.2", config))
                .as("the declared range is not itself a verified cell").isFalse();
        assertThat(FidelityCatalogue.isVerified(cells, "produce.lost-ack-retry", "withhold-before-send", "3.9.2", "kafka-clients 3.8.0", config))
                .as("another client release").isFalse();
        assertThat(FidelityCatalogue.isVerified(cells, "produce.lost-ack-retry", "withhold-before-send", "3.9.2", "kafka-clients 3.9.2",
                Map.of("acks", "all"))).as("another configuration").isFalse();
        assertThat(FidelityCatalogue.isVerified(cells, "produce.lost-ack-retry", "another-variant", "3.9.2", "kafka-clients 3.9.2", config))
                .as("another variant of the same scenario").isFalse();
    }

    @Test
    void anUnverifiedVariantHasNoCellWhateverItDeclaresWhileAVerifiedOneOfTheSameScenarioDoes() throws IOException {
        List<FidelityCatalogue.Cell> cells = FidelityCatalogue.verifiedCells(catalogue(), retained());

        assertThat(cells).extracting(FidelityCatalogue.Cell::scenario).doesNotContain("connection.refuse");
        assertThat(cells).filteredOn(cell -> cell.scenario().equals("produce.lost-ack-retry")).extracting(FidelityCatalogue.Cell::variant)
                .as("the withhold variant is verified, the after-apply variant of the same scenario is not")
                .containsExactly("withhold-before-send");
        assertThat(cells).extracting(FidelityCatalogue.Cell::scenario).contains("produce.before-apply-disconnect");
    }

    @Test
    void twoVariantsOfOneScenarioAreTwoRowsButTheSameVariantTwiceIsRefused() throws IOException {
        List<String> lines = new ArrayList<>(catalogue());

        assertThat(FidelityCatalogue.rollUp(lines)).filteredOn(r -> r.scenario().equals("produce.lost-ack-retry")).singleElement()
                .satisfies(r -> assertThat(r.byVariant()).containsEntry("withhold-before-send", FidelityClass.REPRODUCED)
                        .containsEntry("disconnect-after-apply", FidelityClass.UNVERIFIED));
        assertThat(FidelityCatalogue.problems(lines, advertised(), retained())).as("two variants are not a duplicate").isEmpty();

        String[] lost = row(lines, "produce.lost-ack-retry");
        String[] third = lost.clone();
        third[13] = "a-third-variant";
        third[10] = "Unverified";
        third[11] = "-";
        lines.add(String.join("	", third));
        assertThat(FidelityCatalogue.problems(lines, advertised(), retained())).as("a third variant is a third row").isEmpty();

        lines.add(String.join("	", third));
        assertThat(FidelityCatalogue.problems(lines, advertised(), retained())).anyMatch(p -> p.contains("listed twice for variant"));
    }

    @Test
    void aVariantThatDoesNotApplyDoesNotMakeItsScenarioInapplicableWhileAnotherVariantStands() {
        List<String> lines = new ArrayList<>();
        lines.add(String.join("\t", FidelityCatalogue.HEADER));
        lines.add(syntheticRow("scenario.one", "early", "Inapplicable"));
        lines.add(syntheticRow("scenario.one", "late", "Reproduced"));
        lines.add(syntheticRow("scenario.two", "only", "Inapplicable"));
        lines.add(syntheticRow("scenario.three", "a", "Inapplicable"));
        lines.add(syntheticRow("scenario.three", "b", "Inapplicable"));

        Map<String, FidelityCatalogue.RollUp> byScenario = new java.util.HashMap<>();
        FidelityCatalogue.rollUp(lines).forEach(r -> byScenario.put(r.scenario(), r));

        assertThat(byScenario.get("scenario.one").byVariant()).containsEntry("early", FidelityClass.INAPPLICABLE)
                .containsEntry("late", FidelityClass.REPRODUCED);
        assertThat(byScenario.get("scenario.one").inapplicable()).as("one variant still reproduces the behaviour").isFalse();
        assertThat(byScenario.get("scenario.two").inapplicable()).as("its only variant does not apply").isTrue();
        assertThat(byScenario.get("scenario.three").inapplicable()).as("every variant does not apply").isTrue();
    }

    private static String syntheticRow(String scenario, String variant, String fidelity) {
        List<String> cells = new ArrayList<>(List.of(scenario, "c", "fault", "kfake apache-kafka", "-", "3.9", "kafka-clients-3.9.2", "none",
                "w", "i", fidelity, "-", "l", variant, "-", "-"));
        return String.join("\t", cells);
    }
}
